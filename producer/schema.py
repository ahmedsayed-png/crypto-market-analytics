"""
==============================================================================
producer/schema.py
Unified Event Schema, Normalization, and Validation for Crypto Market Analytics.

Defines the canonical Kline (candlestick) data model across both ingestion paths:
1. Historical REST Ingestion (Binance REST API -> crypto_klines_historical)
2. Real-Time Streaming Ingestion (Binance WebSocket -> crypto_klines_streaming)

Unified Event Schema Fields:
  1.  symbol                  (str, uppercase trading pair e.g. 'BTCUSDT')
  2.  interval                (str, candlestick timeframe e.g. '1m', '5m', '1h')
  3.  open_time               (int, UTC Epoch milliseconds of candle start)
  4.  close_time              (int, UTC Epoch milliseconds of candle end)
  5.  open                    (float, candle opening price)
  6.  high                    (float, candle highest price)
  7.  low                     (float, candle lowest price)
  8.  close                   (float, candle closing price)
  9.  volume                  (float, base asset trading volume)
  10. quote_volume            (float, quote asset trading volume)
  11. number_of_trades        (int, total trades executed in candle window)
  12. taker_buy_volume        (float, taker buy base asset volume)
  13. is_closed               (bool, True if candle is finalized/closed, False if provisional)
  14. event_time              (int, UTC Epoch milliseconds of exchange event generation)
  15. source                  (str, 'historical' or 'realtime')

Backward-Compatibility Lineage Aliases:
  - quote_asset_volume        (float, identical to quote_volume)
  - taker_buy_base_volume     (float, identical to taker_buy_volume)
  - taker_buy_quote_volume    (float, quote taker buy volume)
  - data_source               (str, identical to source)
  - ingested_at               (str, ISO-8601 UTC timestamp of pipeline ingestion)
==============================================================================
"""

from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import json
import logging
from typing import Any, Dict, List, Optional, Tuple

logger = logging.getLogger(__name__)

# Required fields in the Unified Event Schema
CANONICAL_KLINE_FIELDS = (
    "symbol",
    "interval",
    "open_time",
    "close_time",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "quote_volume",
    "number_of_trades",
    "taker_buy_volume",
    "is_closed",
    "event_time",
    "source",
)

# Backward-compatibility alias fields
COMPATIBILITY_FIELDS = (
    "quote_asset_volume",
    "taker_buy_base_volume",
    "taker_buy_quote_volume",
    "data_source",
    "ingested_at",
)


@dataclass(frozen=True)
class CanonicalKlineMessage:
    """Immutable data container representing a standardized Kline event."""
    symbol: str
    interval: str
    open_time: int
    close_time: int
    open: float
    high: float
    low: float
    close: float
    volume: float
    quote_volume: float
    number_of_trades: int
    taker_buy_volume: float
    is_closed: bool
    event_time: int
    source: str
    # Lineage & compatibility fields
    quote_asset_volume: float = 0.0
    taker_buy_base_volume: float = 0.0
    taker_buy_quote_volume: float = 0.0
    data_source: str = ""
    ingested_at: str = ""

    def to_dict(self) -> Dict[str, Any]:
        data = asdict(self)
        # Ensure compatibility fields are populated if empty
        if not data.get("quote_asset_volume"):
            data["quote_asset_volume"] = self.quote_volume
        if not data.get("taker_buy_base_volume"):
            data["taker_buy_base_volume"] = self.taker_buy_volume
        if not data.get("data_source"):
            data["data_source"] = self.source
        if not data.get("ingested_at"):
            data["ingested_at"] = datetime.now(tz=timezone.utc).isoformat()
        return data

    def to_json(self) -> str:
        return json.dumps(self.to_dict())


def generate_kline_key(symbol: str, interval: str, open_time: int) -> str:
    """
    Generate a deterministic, partition-aligned Kafka message key.
    Format: <SYMBOL>_<INTERVAL>_<OPEN_TIME> (e.g. BTCUSDT_1m_1672531140000)
    Guarantees strict per-candle partition routing and deduplication support.
    """
    return f"{symbol.strip().upper()}_{interval.strip()}_{int(open_time)}"


def validate_kline_dict(record: Dict[str, Any]) -> Tuple[bool, Optional[str]]:
    """
    Validate that a dictionary strictly conforms to the Unified Event Schema.
    Returns (is_valid, error_reason).
    """
    if not isinstance(record, dict):
        return False, "Record must be a dictionary"

    # 1. Required fields presence check
    for field_name in CANONICAL_KLINE_FIELDS:
        if field_name not in record:
            return False, f"Missing required canonical field: {field_name}"

    # 2. Symbol check
    symbol = record.get("symbol")
    if not isinstance(symbol, str) or not symbol.strip():
        return False, f"Invalid symbol: {symbol}"

    # 3. Interval check
    interval = record.get("interval")
    if not isinstance(interval, str) or not interval.strip():
        return False, f"Invalid interval: {interval}"

    # 4. Timestamp checks (UTC Epoch ms)
    open_time = record.get("open_time")
    close_time = record.get("close_time")
    event_time = record.get("event_time")
    if not isinstance(open_time, int) or open_time <= 0:
        return False, f"Invalid open_time (must be positive int ms): {open_time}"
    if not isinstance(close_time, int) or close_time <= 0:
        return False, f"Invalid close_time (must be positive int ms): {close_time}"
    if close_time < open_time:
        return False, f"close_time ({close_time}) cannot be earlier than open_time ({open_time})"
    if not isinstance(event_time, int) or event_time <= 0:
        return False, f"Invalid event_time (must be positive int ms): {event_time}"

    # 5. Numeric price checks (must be positive)
    price_fields = ("open", "high", "low", "close")
    for name in price_fields:
        val = record.get(name)
        if not isinstance(val, (int, float)):
            return False, f"Price field '{name}' must be numeric, got {type(val).__name__}"
        if val <= 0:
            return False, f"Price field '{name}' must be positive: {val}"

    # 6. High / Low logical boundary constraints
    o, h, l, c = record["open"], record["high"], record["low"], record["close"]
    if h < l:
        return False, f"High price ({h}) cannot be less than low price ({l})"
    if h < o or h < c:
        return False, f"High price ({h}) must be >= open ({o}) and close ({c})"
    if l > o or l > c:
        return False, f"Low price ({l}) must be <= open ({o}) and close ({c})"

    # 7. Volume checks (must be non-negative)
    volume_fields = ("volume", "quote_volume", "taker_buy_volume")
    for name in volume_fields:
        val = record.get(name)
        if not isinstance(val, (int, float)):
            return False, f"Volume field '{name}' must be numeric, got {type(val).__name__}"
        if val < 0:
            return False, f"Volume field '{name}' cannot be negative: {val}"

    # 8. Trades count check
    trades = record.get("number_of_trades")
    if not isinstance(trades, int) or trades < 0:
        return False, f"number_of_trades must be non-negative integer: {trades}"

    # 9. is_closed check (must be boolean)
    is_closed = record.get("is_closed")
    if not isinstance(is_closed, bool):
        return False, f"is_closed must be boolean, got {type(is_closed).__name__}"

    # 10. Source check
    source = record.get("source")
    if source not in ("historical", "realtime"):
        return False, f"source must be 'historical' or 'realtime', got '{source}'"

    return True, None


def normalise_rest_kline(
    raw: List[Any],
    symbol: str,
    interval: str = "1m",
) -> Dict[str, Any]:
    """
    Convert a raw Binance REST API Kline array (11 or 12 elements) into Unified Event Schema format.
    
    Binance REST Kline array layout:
      0: Open time (ms)
      1: Open price
      2: High price
      3: Low price
      4: Close price
      5: Volume
      6: Close time (ms)
      7: Quote asset volume
      8: Number of trades
      9: Taker buy base asset volume
     10: Taker buy quote asset volume
     11: Ignore (DROPPED)
    """
    if len(raw) < 11:
        raise ValueError(f"Expected at least 11 Kline elements from Binance REST, got {len(raw)}")

    open_time = int(raw[0])
    close_time = int(raw[6])
    quote_volume = float(raw[7])
    taker_buy_volume = float(raw[9])
    taker_buy_quote = float(raw[10])

    now_iso = datetime.now(tz=timezone.utc).isoformat()

    return {
        "symbol": symbol.strip().upper(),
        "interval": interval.strip(),
        "open_time": open_time,
        "close_time": close_time,
        "open": float(raw[1]),
        "high": float(raw[2]),
        "low": float(raw[3]),
        "close": float(raw[4]),
        "volume": float(raw[5]),
        "quote_volume": quote_volume,
        "number_of_trades": int(raw[8]),
        "taker_buy_volume": taker_buy_volume,
        "is_closed": True,  # Historical klines fetched via REST pagination are completed candles
        "event_time": close_time,
        "source": "historical",
        # Backward-compatibility fields
        "quote_asset_volume": quote_volume,
        "taker_buy_base_volume": taker_buy_volume,
        "taker_buy_quote_volume": taker_buy_quote,
        "data_source": "historical",
        "ingested_at": now_iso,
    }


def normalise_ws_kline(
    data: Dict[str, Any],
    symbol_override: Optional[str] = None,
    default_interval: str = "1m",
) -> Dict[str, Any]:
    """
    Convert a Binance WebSocket Kline frame (@kline_<interval>) into Unified Event Schema format.
    
    Extracts both provisional and closed candles, preserving exchange timestamps (E),
    interval (i), and completion state (x).
    """
    k = data.get("k", {})
    raw_symbol = data.get("s") or k.get("s") or symbol_override or ""
    symbol = raw_symbol.strip().upper()
    interval = str(k.get("i", default_interval)).strip()

    open_time = int(k.get("t", 0))
    close_time = int(k.get("T", 0))
    event_time = int(data.get("E", close_time if close_time > 0 else open_time))
    is_closed = bool(k.get("x", False))

    quote_volume = float(k.get("q", 0.0))
    taker_buy_volume = float(k.get("V", 0.0))
    taker_buy_quote = float(k.get("Q", 0.0))

    now_iso = datetime.now(tz=timezone.utc).isoformat()

    return {
        "symbol": symbol,
        "interval": interval,
        "open_time": open_time,
        "close_time": close_time,
        "open": float(k.get("o", 0.0)),
        "high": float(k.get("h", 0.0)),
        "low": float(k.get("l", 0.0)),
        "close": float(k.get("c", 0.0)),
        "volume": float(k.get("v", 0.0)),
        "quote_volume": quote_volume,
        "number_of_trades": int(k.get("n", 0)),
        "taker_buy_volume": taker_buy_volume,
        "is_closed": is_closed,
        "event_time": event_time,
        "source": "realtime",
        # Backward-compatibility fields
        "quote_asset_volume": quote_volume,
        "taker_buy_base_volume": taker_buy_volume,
        "taker_buy_quote_volume": taker_buy_quote,
        "data_source": "realtime",
        "ingested_at": now_iso,
    }


# ---------------------------------------------------------------------------
# Trades Canonical Schema & Normalisation
# ---------------------------------------------------------------------------

CANONICAL_TRADE_FIELDS = (
    "symbol",
    "trade_type",
    "trade_id",
    "price",
    "quantity",
    "quote_quantity",
    "trade_time",
    "is_buyer_maker",
    "source",
)


@dataclass(frozen=True)
class CanonicalTradeMessage:
    """Canonical trade event supporting both REST raw trades and WS aggTrades."""
    symbol: str
    trade_type: str  # 'raw' (REST) or 'agg' (WebSocket @aggTrade)
    trade_id: int
    price: float
    quantity: float
    quote_quantity: float
    trade_time: int
    is_buyer_maker: bool
    source: str
    raw_trade_id: Optional[int] = None
    aggregate_trade_id: Optional[int] = None
    first_trade_id: Optional[int] = None
    last_trade_id: Optional[int] = None
    data_source: str = ""
    ingested_at: str = ""
    received_at: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        data = asdict(self)
        if not data.get("data_source"):
            data["data_source"] = self.source
        if not data.get("ingested_at"):
            data["ingested_at"] = datetime.now(tz=timezone.utc).isoformat()
        return data


def validate_trade_dict(record: Dict[str, Any]) -> Tuple[bool, Optional[str]]:
    """Validate a trade dictionary against the canonical Trade schema."""
    if not isinstance(record, dict):
        return False, "Record must be a dictionary"
    for field_name in CANONICAL_TRADE_FIELDS:
        if field_name not in record:
            return False, f"Missing required trade field: {field_name}"
    if not isinstance(record["symbol"], str) or not record["symbol"].strip():
        return False, f"Invalid symbol: {record.get('symbol')}"
    if record["trade_type"] not in ("raw", "agg"):
        return False, f"Invalid trade_type: {record.get('trade_type')}"
    if not isinstance(record["trade_id"], int) or record["trade_id"] <= 0:
        return False, f"Invalid trade_id: {record.get('trade_id')}"
    for num_field in ("price", "quantity"):
        val = record.get(num_field)
        if not isinstance(val, (int, float)) or val <= 0:
            return False, f"Trade '{num_field}' must be positive: {val}"
    if not isinstance(record.get("quote_quantity"), (int, float)) or record["quote_quantity"] < 0:
        return False, f"Invalid quote_quantity: {record.get('quote_quantity')}"
    if not isinstance(record.get("trade_time"), int) or record["trade_time"] <= 0:
        return False, f"Invalid trade_time: {record.get('trade_time')}"
    if not isinstance(record.get("is_buyer_maker"), bool):
        return False, f"is_buyer_maker must be boolean"
    if record.get("source") not in ("historical", "realtime"):
        return False, f"Invalid source: {record.get('source')}"
    return True, None


def normalise_rest_trade(raw: Dict[str, Any], symbol: str) -> Dict[str, Any]:
    """Convert Binance REST /api/v3/trades record to canonical Trade schema."""
    tid = int(raw["id"])
    now_iso = datetime.now(tz=timezone.utc).isoformat()
    return {
        "symbol": symbol.strip().upper(),
        "trade_type": "raw",
        "trade_id": tid,
        "raw_trade_id": tid,
        "aggregate_trade_id": None,
        "first_trade_id": None,
        "last_trade_id": None,
        "price": float(raw["price"]),
        "quantity": float(raw["qty"]),
        "quote_quantity": float(raw["quoteQty"]),
        "trade_time": int(raw["time"]),
        "is_buyer_maker": bool(raw["isBuyerMaker"]),
        "source": "historical",
        "data_source": "historical",
        "ingested_at": now_iso,
        "received_at": None,
    }


def normalise_ws_agg_trade(data: Dict[str, Any]) -> Dict[str, Any]:
    """Convert Binance WS @aggTrade frame to canonical Trade schema."""
    agg_id = int(data["a"])
    price = float(data.get("p", 0.0))
    qty = float(data.get("q", 0.0))
    now_iso = datetime.now(tz=timezone.utc).isoformat()
    return {
        "symbol": str(data.get("s", "")).strip().upper(),
        "trade_type": "agg",
        "trade_id": agg_id,
        "raw_trade_id": None,
        "aggregate_trade_id": agg_id,
        "first_trade_id": int(data["f"]) if data.get("f") is not None else None,
        "last_trade_id": int(data["l"]) if data.get("l") is not None else None,
        "price": price,
        "quantity": qty,
        "quote_quantity": price * qty,
        "trade_time": int(data.get("T", 0)),
        "is_buyer_maker": bool(data.get("m", False)),
        "source": "realtime",
        "data_source": "realtime",
        "received_at": now_iso,
        "ingested_at": now_iso,
    }


# ---------------------------------------------------------------------------
# Order Book Canonical Schema & Normalisation
# ---------------------------------------------------------------------------

CANONICAL_ORDER_BOOK_FIELDS = (
    "symbol",
    "last_update_id",
    "bids",
    "asks",
    "levels",
    "source",
)


def validate_order_book_dict(record: Dict[str, Any]) -> Tuple[bool, Optional[str]]:
    """Validate an order book snapshot dictionary."""
    if not isinstance(record, dict):
        return False, "Record must be a dictionary"
    for field_name in CANONICAL_ORDER_BOOK_FIELDS:
        if field_name not in record:
            return False, f"Missing required order book field: {field_name}"
    if not isinstance(record["symbol"], str) or not record["symbol"].strip():
        return False, f"Invalid symbol: {record.get('symbol')}"
    if not isinstance(record["last_update_id"], int) or record["last_update_id"] <= 0:
        return False, f"Invalid last_update_id: {record.get('last_update_id')}"
    if not isinstance(record["bids"], list) or not isinstance(record["asks"], list):
        return False, "bids and asks must be lists"
    if record.get("source") not in ("historical", "realtime"):
        return False, f"Invalid source: {record.get('source')}"
    return True, None


def normalise_rest_order_book(raw: Dict[str, Any], symbol: str) -> Dict[str, Any]:
    """Convert Binance REST /api/v3/depth snapshot to canonical Order Book schema."""
    bids = [[float(p), float(q)] for p, q in raw.get("bids", [])]
    asks = [[float(p), float(q)] for p, q in raw.get("asks", [])]
    now_iso = datetime.now(tz=timezone.utc).isoformat()
    return {
        "symbol": symbol.strip().upper(),
        "last_update_id": int(raw["lastUpdateId"]),
        "bids": bids,
        "asks": asks,
        "levels": len(bids),
        "source": "historical",
        "data_source": "historical",
        "ingested_at": now_iso,
        "received_at": None,
    }


def normalise_ws_order_book(data: Dict[str, Any], symbol: str) -> Dict[str, Any]:
    """Convert Binance WS @depth20 frame to canonical Order Book schema."""
    bids = [[float(p), float(q)] for p, q in data.get("bids", [])]
    asks = [[float(p), float(q)] for p, q in data.get("asks", [])]
    now_iso = datetime.now(tz=timezone.utc).isoformat()
    return {
        "symbol": symbol.strip().upper(),
        "last_update_id": int(data.get("lastUpdateId", 0)),
        "bids": bids,
        "asks": asks,
        "levels": len(bids),
        "source": "realtime",
        "data_source": "realtime",
        "received_at": now_iso,
        "ingested_at": now_iso,
    }


# ---------------------------------------------------------------------------
# Ticker Canonical Schema & Normalisation
# ---------------------------------------------------------------------------

CANONICAL_TICKER_FIELDS = (
    "symbol",
    "last_price",
    "open_time",
    "close_time",
    "count",
    "source",
)


def validate_ticker_dict(record: Dict[str, Any]) -> Tuple[bool, Optional[str]]:
    """Validate a 24h ticker dictionary."""
    if not isinstance(record, dict):
        return False, "Record must be a dictionary"
    for field_name in CANONICAL_TICKER_FIELDS:
        if field_name not in record:
            return False, f"Missing required ticker field: {field_name}"
    if not isinstance(record["symbol"], str) or not record["symbol"].strip():
        return False, f"Invalid symbol: {record.get('symbol')}"
    if not isinstance(record.get("last_price"), (int, float)) or record["last_price"] <= 0:
        return False, f"Invalid last_price: {record.get('last_price')}"
    if not isinstance(record.get("close_time"), int) or record["close_time"] <= 0:
        return False, f"Invalid close_time: {record.get('close_time')}"
    if record.get("source") not in ("historical", "realtime"):
        return False, f"Invalid source: {record.get('source')}"
    return True, None


def normalise_rest_ticker(raw: Dict[str, Any], symbol: str) -> Dict[str, Any]:
    """Convert Binance REST /api/v3/ticker/24hr response to canonical Ticker schema."""
    now_iso = datetime.now(tz=timezone.utc).isoformat()
    return {
        "symbol": symbol.strip().upper(),
        "price_change": float(raw["priceChange"]),
        "price_change_pct": float(raw["priceChangePercent"]),
        "weighted_avg_price": float(raw["weightedAvgPrice"]),
        "open_price": float(raw["openPrice"]),
        "high_price": float(raw["highPrice"]),
        "low_price": float(raw["lowPrice"]),
        "last_price": float(raw["lastPrice"]),
        "volume": float(raw["volume"]),
        "quote_volume": float(raw["quoteVolume"]),
        "open_time": int(raw["openTime"]),
        "close_time": int(raw["closeTime"]),
        "count": int(raw["count"]),
        "source": "historical",
        "data_source": "historical",
        "ingested_at": now_iso,
        "received_at": None,
    }


def normalise_ws_ticker(data: Dict[str, Any]) -> Dict[str, Any]:
    """Convert Binance WS @ticker frame to canonical Ticker schema."""
    now_iso = datetime.now(tz=timezone.utc).isoformat()
    return {
        "symbol": str(data.get("s", "")).strip().upper(),
        "price_change": float(data.get("p", 0.0)),
        "price_change_pct": float(data.get("P", 0.0)),
        "weighted_avg_price": float(data.get("w", 0.0)),
        "open_price": float(data.get("o", 0.0)),
        "high_price": float(data.get("h", 0.0)),
        "low_price": float(data.get("l", 0.0)),
        "last_price": float(data.get("c", 0.0)),
        "volume": float(data.get("v", 0.0)),
        "quote_volume": float(data.get("q", 0.0)),
        "open_time": int(data.get("O", 0)),
        "close_time": int(data.get("C", 0)),
        "count": int(data.get("n", 0)),
        "source": "realtime",
        "data_source": "realtime",
        "received_at": now_iso,
        "ingested_at": now_iso,
    }
