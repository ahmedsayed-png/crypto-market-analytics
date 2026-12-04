# Schema Consolidation & Safe Remediation Report — Crypto Market Analytics

## 1. Original Issues Identified

1. **Duplicated & Fragmented Schema Definitions**:
   - `CANONICAL_KLINE_SPARK_SCHEMA` was independently duplicated in `spark/apps/historical_processing.py` and `spark/apps/streaming_processing.py`.
   - `producer/schema.py` only covered Klines; Trades, Order Book, and Ticker normalizations were defined inline with divergent field names across `binance_rest_producer.py`, `binance_ws_producer.py`, `trades_streaming.py`, `order_book_streaming.py`, and `ticker_streaming.py`.
2. **HDFS Historical Klines Schema Drift (16-col vs 20-col)**:
   - Legacy Parquet partitions in `/data/crypto/historical/klines` contained 16 columns (missing `interval`, `quote_volume`, `taker_buy_volume`, `is_closed`, `event_time`), causing Spark `AnalysisException` when querying canonical columns.
3. **Semantic Primary Key Conflation in `market_trades` / `fact_market_trades`**:
   - Binance REST `/api/v3/trades` `id` (raw trade ID) and WebSocket `@aggTrade` `a` (aggregate trade ID) are distinct sequence spaces, yet both were coalesced into `(symbol, trade_id)`.
4. **Inconsistent Source Lineage Field (`source` vs `data_source`)**:
   - Klines Parquet wrote `data_source` (dropping `source`), Trades and Ticker wrote `source`, and Order Book dropped both.
5. **Inconsistent Klines Validation**:
   - `historical_processing.py` checked `>= 0` on prices without checking `quote_volume` or `number_of_trades`, whereas `streaming_processing.py` enforced strictly positive OHLC prices and non-negative volumes/trade counts.

---

## 2. Files Modified / Created

| File | Change Summary |
|---|---|
| [producer/schema.py](file:///home/ahmed/Projects/crypto-market-analytics/producer/schema.py) | Added canonical fields, dataclasses/validators, and REST/WS normalizers for **Trades**, **Order Book**, and **Ticker** alongside Klines. |
| [producer/historical/binance_rest_producer.py](file:///home/ahmed/Projects/crypto-market-analytics/producer/historical/binance_rest_producer.py) | Replaced inline Trade, Order Book, and Ticker dicts with imports from `producer/schema.py`. |
| [producer/streaming/binance_ws_producer.py](file:///home/ahmed/Projects/crypto-market-analytics/producer/streaming/binance_ws_producer.py) | Replaced inline Trade, Order Book, and Ticker dicts with imports from `producer/schema.py`. |
| [spark/apps/spark_schemas.py](file:///home/ahmed/Projects/crypto-market-analytics/spark/apps/spark_schemas.py) | **New single source of truth** for all 4 Spark `StructType` schemas, unified Klines validation (`get_kline_validity_expr`, `get_kline_rejection_reason_expr`), and backward-compatible Parquet reader (`normalize_klines_parquet_df`, `read_klines_parquet`). |
| [spark/apps/historical_processing.py](file:///home/ahmed/Projects/crypto-market-analytics/spark/apps/historical_processing.py) | Switched to `spark_schemas.py` for schema, unified validation, and preserved `source` in HDFS Parquet. |
| [spark/apps/streaming_processing.py](file:///home/ahmed/Projects/crypto-market-analytics/spark/apps/streaming_processing.py) | Switched to `spark_schemas.py` for schema, unified validation, and preserved `source` in HDFS Parquet. |
| [spark/apps/trades_streaming.py](file:///home/ahmed/Projects/crypto-market-analytics/spark/apps/trades_streaming.py) | Switched to `spark_schemas.py`; preserved `trade_type` (`'raw'` vs `'agg'`), `raw_trade_id`, and `aggregate_trade_id` separately; deduplicated & anti-joined on `(symbol, trade_type, trade_id)`. |
| [spark/apps/order_book_streaming.py](file:///home/ahmed/Projects/crypto-market-analytics/spark/apps/order_book_streaming.py) | Switched to `spark_schemas.py` and preserved `source` in HDFS Parquet. |
| [spark/apps/ticker_streaming.py](file:///home/ahmed/Projects/crypto-market-analytics/spark/apps/ticker_streaming.py) | Switched to `spark_schemas.py`. |
| [spark/apps/feature_engineering.py](file:///home/ahmed/Projects/crypto-market-analytics/spark/apps/feature_engineering.py) | Switched to `read_klines_parquet()` for legacy 16-col / 20-col compatibility. |
| [spark/apps/spark_sql.py](file:///home/ahmed/Projects/crypto-market-analytics/spark/apps/spark_sql.py) | Switched to `read_klines_parquet()` for legacy 16-col / 20-col compatibility. |
| [postgres-dw/init.sql](file:///home/ahmed/Projects/crypto-market-analytics/postgres-dw/init.sql) | Updated `fact_market_trades` DDL with `trade_type`, `raw_trade_id`, `aggregate_trade_id`, and `PRIMARY KEY (symbol, trade_type, trade_id)`. |
| [tests/test_kafka_layer.py](file:///home/ahmed/Projects/crypto-market-analytics/tests/test_kafka_layer.py) | Added tests for Trades REST vs WS ID separation, Order Book, and Ticker normalization/validation. |
| [tests/test_spark_processing.py](file:///home/ahmed/Projects/crypto-market-analytics/tests/test_spark_processing.py) | Updated schema import tests to verify `spark_schemas.py` (`trade_type`, `raw_trade_id`, `aggregate_trade_id`). |

---

## 3. Database Migrations (Non-Destructive)

Executed safely inside a transaction on `postgres-dw` (`crypto_dw`) without dropping or truncating any table:

```sql
BEGIN;
ALTER TABLE fact_market_trades ADD COLUMN IF NOT EXISTS trade_type VARCHAR(10) NOT NULL DEFAULT 'agg';
ALTER TABLE fact_market_trades ADD COLUMN IF NOT EXISTS raw_trade_id BIGINT;
ALTER TABLE fact_market_trades ADD COLUMN IF NOT EXISTS aggregate_trade_id BIGINT;
ALTER TABLE fact_market_trades DROP CONSTRAINT IF EXISTS fact_market_trades_pkey;
ALTER TABLE fact_market_trades ADD PRIMARY KEY (symbol, trade_type, trade_id);
COMMIT;
```

- All **528,189** existing rows in `fact_market_trades` were preserved with `trade_type = 'agg'`.

---

## 4. HDFS Compatibility Results

- Verified `read_klines_parquet(spark, 'hdfs://namenode:9000/data/crypto/historical/klines')` inside `airflow-scheduler`:
  - **8,004** historical rows read cleanly across both legacy 16-column partitions and new 20-column partitions.
  - Missing columns (`interval`, `quote_volume`, `taker_buy_volume`, `is_closed`, `event_time`, `source`) normalized deterministically without rewriting or deleting existing HDFS data.

---

## 5. Unit Test Results

- Command: `python3 -B -m unittest discover -s tests -v`
- Result: **23/23 tests passed** (`OK` in `0.005s`), covering:
  - Klines REST & WS normalization and validation
  - Trades REST (`trade_type='raw'`) vs WS (`trade_type='agg'`) PK collision protection
  - Order Book & Ticker REST/WS normalization and validation
  - Deduplication and finalized vs provisional precedence

---

## 6. Runtime Verification Results

- **Container Status**: `crypto-producer`, `spark-streaming`, `spark-streaming-trades`, `spark-streaming-orderbook`, `spark-streaming-ticker`, `spark-master`, `spark-worker`, `kafka`, `namenode`, `datanode`, `postgres-dw`, `airflow-webserver`, `airflow-scheduler` all running.
- **Post-Remediation Streaming**:
  - `spark-streaming` Batch `#60211` completed cleanly (`Input: 121 | Valid: 121 | Rejected: 0 | Finalized: 19 | HDFS Written: 19 | PostgreSQL Written: 19`).
  - `postgres-dw` live counts:
    - `fact_klines_min`: **8,769 rows** (19 symbols, latest `2026-12-03 15:35:00`)
    - `fact_market_trades`: **528,189 rows** (19 symbols, latest `2026-12-03 15:30:49.631`)
    - `fact_order_book_snapshots`: **65,587 rows** (19 symbols, latest `2026-12-03 15:31:07.726`)
    - `fact_ticker_snapshots`: **62,722 rows** (19 symbols, latest `2026-12-03 15:31:57.361`)

---

## 7. Remaining Warnings

1. **HDFS Small-Files Accumulation**: `/data/crypto/streaming/klines` retains ~996k small Parquet files from prior 10s micro-batch runs; always read targeted `symbol`/`kline_date` partitions unless compaction is run on closed past dates.
2. **Unused DW Tables & Topics**: `fact_klines_daily`, `fact_predictions`, `market_klines`, and `alerts_events` remain unused (out of scope for this phase).
3. **Delisted Symbol**: `MATICUSDT` has `BREAK` status on Binance Spot (19/20 symbols actively trade).

---

## 8. Final Decision

**PASS WITH WARNINGS**

All 4 active market data pipelines (`Klines`, `Trades`, `Order Book`, `Ticker`) now share a single source of truth in `producer/schema.py` and `spark/apps/spark_schemas.py`, `fact_market_trades` safely separates REST raw trades from WS aggregate trades, legacy 16-column HDFS Klines partitions read cleanly under the canonical schema, and all 23 unit tests and live runtime services are verified operational.
