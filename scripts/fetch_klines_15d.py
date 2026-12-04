"""Fetch the last 15 days of 1-minute klines from Binance REST API and save to Parquet."""

import time
from pathlib import Path
import requests
import pandas as pd

BINANCE_KLINES_URL = "https://api.binance.com/api/v3/klines"
SYMBOLS = ["BTCUSDT", "ETHUSDT", "BNBUSDT"]
INTERVAL = "1m"
DAYS = 15
LIMIT = 1000
OUTPUT_PATH = Path("data/klines_15d.parquet")

EXPECTED_COLUMNS = [
    "timestamp",
    "symbol",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "quote_volume",
    "number_of_trades",
    "taker_buy_volume",
    "taker_buy_quote_volume",
]


def fetch_symbol_klines(symbol: str, start_ms: int, end_ms: int) -> list[dict]:
    """Fetch 1m klines for a single symbol between start_ms and end_ms with pagination."""
    rows = []
    current_start = start_ms

    while current_start < end_ms:
        params = {
            "symbol": symbol,
            "interval": INTERVAL,
            "startTime": current_start,
            "endTime": end_ms,
            "limit": LIMIT,
        }
        resp = requests.get(BINANCE_KLINES_URL, params=params, timeout=15)
        if resp.status_code in (418, 429):
            retry_after = int(resp.headers.get("Retry-After", 5))
            print(f"[{symbol}] Rate limited ({resp.status_code}), sleeping {retry_after}s...")
            time.sleep(retry_after)
            continue
        resp.raise_for_status()
        data = resp.json()
        if not data:
            break

        for k in data:
            rows.append({
                "timestamp": int(k[0]),
                "symbol": symbol,
                "open": float(k[1]),
                "high": float(k[2]),
                "low": float(k[3]),
                "close": float(k[4]),
                "volume": float(k[5]),
                "quote_volume": float(k[7]),
                "number_of_trades": int(k[8]),
                "taker_buy_volume": float(k[9]),
                "taker_buy_quote_volume": float(k[10]),
            })

        last_open_time = int(data[-1][0])
        if last_open_time >= end_ms or len(data) < LIMIT:
            break
        current_start = last_open_time + 60_000
        time.sleep(0.05)

    return rows


def main() -> None:
    end_ms = int(time.time() * 1000)
    start_ms = end_ms - DAYS * 24 * 60 * 60 * 1000

    all_rows = []
    for symbol in SYMBOLS:
        print(f"Fetching {DAYS}d of {INTERVAL} klines for {symbol}...")
        symbol_rows = fetch_symbol_klines(symbol, start_ms, end_ms)
        print(f"  -> Retrieved {len(symbol_rows)} rows for {symbol}")
        all_rows.extend(symbol_rows)

    df = pd.DataFrame(all_rows, columns=EXPECTED_COLUMNS)
    df = df.drop_duplicates(subset=["symbol", "timestamp"]).sort_values(["symbol", "timestamp"]).reset_index(drop=True)

    # Verify schema consistency with README
    assert list(df.columns) == EXPECTED_COLUMNS, f"Schema mismatch: {list(df.columns)}"
    print("\nColumn types:")
    print(df.dtypes)

    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(OUTPUT_PATH, index=False)
    print(f"\nSaved {len(df)} total rows to {OUTPUT_PATH}")


if __name__ == "__main__":
    main()
