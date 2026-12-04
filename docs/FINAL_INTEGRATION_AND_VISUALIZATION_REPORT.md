# Final Integration & Visualization Readiness Report — Crypto Market Analytics

**Date**: 2026-12-04  
**Branch**: `main` (at merge commit `699e875` + additive Phase 3–11 integration files uncommitted pending approval)  
**Status**: End-to-end streaming, PostgreSQL warehouse, Python 3.10 ML scoring, analytics views, Superset datasets, and 4 published Superset dashboards verified. **Production `fact_predictions` remains at `0` rows pending explicit approval to publish.**

---

## 1. Final Architecture

```text
Binance WS/REST -> crypto-producer -> Kafka ('crypto_klines_streaming', 'market_trades', 'order_book_events', 'ticker_events')
  ├── Production Spark Streaming Jobs -> HDFS + PostgreSQL ('fact_klines_min', 'fact_market_trades', 'fact_order_book_snapshots', 'fact_ticker_snapshots')
  ├── ML Training & Evaluation (Airflow 'crypto_ml_training_pipeline') -> HDFS Staging Models ('rf', 'logreg', 'gbt')
  ├── ML Streaming Scoring ('spark/apps/ml/streaming_scoring.py' in Python 3.10.11)
  │     ├── Consumes 'crypto_klines_streaming' (completed 1m candles only, is_closed=True)
  │     ├── Reads causal 90m context from PostgreSQL 'fact_klines_min' (<= candle open_time)
  │     ├── Computes 25 features ('ml.features.add_features') & scores with 'rf' ('PipelineModel.load')
  │     └── Idempotent transactional sink ('ml.predict_sink.publish_predictions') -> PostgreSQL 'fact_predictions'
  └── PostgreSQL Analytics Views ('vw_analytics_*') -> Apache Superset (http://localhost:8088)
```

---

## 2. Actual PostgreSQL Data Warehouse Schema (`crypto_dw`)

| Table | Grain | Primary / Unique Key | Timestamp (UTC) | Observed Rows |
|---|---|---|---|---|
| `dim_symbol` | 1 row / symbol | `PK (symbol)` | `created_at` | `20` (19 active + legacy `MATICUSDT`) |
| `fact_klines_min` | 1 row / `(symbol, 1m)` | `UQ (symbol, open_time)` | `open_time` | `9,999,284` (`2025-12-03 15:58` → `2026-12-04 04:34`) |
| `fact_klines_daily` | 1 row / `(kline_date, symbol)` | `PK (kline_date, symbol)` | `kline_date` | `0` (derived via `vw_analytics_klines_daily`) |
| `fact_market_trades` | 1 row / `(symbol, trade_type, trade_id)` | `PK (symbol, trade_type, trade_id)` | `trade_time` | `4,324,546` |
| `fact_order_book_snapshots` | 1 row / `(symbol, last_update_id)` | `PK (symbol, last_update_id)` | `event_time` | `807,009` |
| `fact_ticker_snapshots` | 1 row / `(symbol, snapshot_time)` | `PK (symbol, snapshot_time)` | `snapshot_time` | `725,803` |
| `fact_predictions` | 1 row / prediction | `PK (prediction_id)` | `open_time` | `0` (prod untouched; `19` verified in `crypto_dw_test`) |

### Data Quality Validation Results
- `fact_klines_min` duplicates on `(symbol, open_time)`: **`0`**
- Invalid OHLCV rows (`open/high/low/close <= 0`, `volume < 0`, `high < low`, etc.): **`0`**
- Orphan symbols vs `dim_symbol`: **`0`**
- Invalid `fact_market_trades`, `fact_order_book_snapshots`, `fact_ticker_snapshots`: **`0`**

---

## 3. ML-to-Streaming Integration Status

- **Implemented**: [streaming_scoring.py](file:///home/ahmed/Projects/crypto-market-analytics/spark/apps/ml/streaming_scoring.py)
- **Runtime**: Ephemeral `crypto-jupyter:local` (`Python 3.10.11`, `PySpark 3.3.0`, `OpenJDK 11.0.32`, `local[1]`) on `crypto-net` with cached Spark-Kafka JARs.
  - *Why not `spark://spark-master:7077` or `airflow-scheduler`?* `spark-worker` runs `Python 3.7.10` (`RuntimeError` on minor version mismatch) and `airflow-scheduler` runs `Python 3.11.9` (`cloudpickle IndexError` in `PipelineModel.load()`).
- **Live Test Evidence**:
  - Consumed live Kafka `crypto_klines_streaming` messages, filtered `interval == '1m'` & `is_closed == True`, pulled 90-minute causal context from `crypto_dw.fact_klines_min`, computed all 25 features, scored all **19 symbols** (`2026-12-04 04:33:00 UTC`) using `rf` (`horizon_5m/rf/phase3g3_test`), and inserted **`19` rows** into disposable `crypto_dw_test.fact_predictions` (`model_version='rf_5m_phase3g3_test'`, `inserted_rows=19`, `skipped_existing_rows=0`).
  - Separate checkpoint used: `hdfs://namenode:9000/data/crypto/checkpoints/ml_streaming_scoring_test_v3` (production `/data/crypto/checkpoints/streaming_klines` untouched).

---

## 4. Prediction Sink Status

- **Module**: [predict_sink.py](file:///home/ahmed/Projects/crypto-market-analytics/spark/apps/ml/predict_sink.py) (`publish=False` by default).
- **Verified against `crypto_dw_test.fact_predictions`**:
  - Live insert of 19 streaming predictions: `inserted_rows=19`.
  - Duplicate prevention (re-publishing same `(symbol, open_time, model_version)`): `inserted_rows=0, skipped_existing_rows=1`.
  - Transaction rollback on `NotNullViolation`: rolled back cleanly; row count remained `19`.
- **Production `crypto_dw.fact_predictions`**: **`0` rows** (waiting for explicit user authorization before enabling `--publish` against `crypto_dw`).

---

## 5. Analytics Views (`postgres-dw/analytics_views.sql`)

All 9 additive views created in `crypto_dw` via [analytics_views.sql](file:///home/ahmed/Projects/crypto-market-analytics/postgres-dw/analytics_views.sql):
1. `vw_analytics_market_overview` (`19` rows) — latest price, 1h/24h % change, 24h volume/trades.
2. `vw_analytics_klines_hourly` (`13,699` rows) — 30d hourly OHLCV, return %, intra-hour range volatility %.
3. `vw_analytics_klines_daily` (`6,973` rows) — daily OHLCV & return % derived from `fact_klines_min`.
4. `vw_analytics_trades_1m` (`15,351` rows) — 1m bucketed trade count, taker buy/sell volume, avg trade size.
5. `vw_analytics_order_book` (`819,760` rows) — bid/ask spread (bps/%), mid price, depth, imbalance.
6. `vw_analytics_streaming_health` (`76` rows) — per-stream/per-symbol freshness lag (s) & row counts.
7. `vw_analytics_ml_predictions` (`0` prod rows) — live `fact_predictions` parsed by model, horizon, direction, confidence.
8. `vw_analytics_ml_outcomes` (`0` prod rows) — outcome tracking joining `fact_predictions` to future `fact_klines_min` (`outcome_status='PENDING'` when unresolved).
9. `vw_analytics_ml_model_performance` (`15` rows) — offline Phase 3G.3 benchmark metrics (`offline_90d_test_split`), strictly separate from live predictions.

---

## 6. Superset Datasets & Dashboards (`http://localhost:8088`)

Created via [setup_analytics_dashboards.py](file:///home/ahmed/Projects/crypto-market-analytics/superset/setup_analytics_dashboards.py), preserving existing `Dashboard id=1` (`Crypto Market Analytics Dashboard`):

| ID | Dashboard Title | URL | Charts | Status |
|---|---|---|---|---|
| 1 | `Crypto Market Analytics Dashboard` (existing) | `http://localhost:8088/superset/dashboard/crypto-market-analytics/` | 2 | Preserved |
| 2 | `Crypto Market Overview` | `http://localhost:8088/superset/dashboard/crypto-market-overview/` | 4 | Published |
| 3 | `Market Microstructure` | `http://localhost:8088/superset/dashboard/market-microstructure/` | 4 | Published |
| 4 | `ML Predictions & Performance` | `http://localhost:8088/superset/dashboard/ml-predictions-performance/` | 4 | Published |
| 5 | `Pipeline Health` | `http://localhost:8088/superset/dashboard/pipeline-health/` | 3 | Published |

---

## 7. Exact Demo Commands

1. **Open Superset Dashboards**: Navigate to `http://localhost:8088` (admin user from `.env` / `docker-compose.yml`) and open dashboards `2`–`5` above.
2. **Run Live Streaming ML Scoring (Dry-Run or Disposable `crypto_dw_test`)**:
   ```bash
   docker run --rm --network crypto-net \
     -v "$(pwd)/spark/apps:/opt/spark-apps:ro" \
     -v /home/ahmed/.gemini/antigravity/brain/ea34ec43-db4a-42e5-9e13-2420710fd2c5/scratch/spark_kafka_jars:/opt/kafka-jars:ro \
     -e PYTHONPATH=/opt/spark-apps \
     crypto-jupyter:local sh -c '
       pip install --no-cache-dir -q psycopg2-binary && \
       JARS=$(ls /opt/kafka-jars/*.jar | tr "\n" "," | sed "s/,$//") && \
       spark-submit --master "local[1]" --driver-memory 2g --jars "$JARS" \
         /opt/spark-apps/ml/streaming_scoring.py \
         --starting-offsets latest \
         --trigger-interval "15 seconds" \
         --checkpoint-path hdfs://namenode:9000/data/crypto/checkpoints/ml_streaming_scoring_test_v3 \
         --pg-context-db crypto_dw \
         --pg-db crypto_dw_test \
         --publish
     '
   ```
3. **Check `crypto_dw_test.fact_predictions` vs Production `crypto_dw.fact_predictions`**:
   ```bash
   docker exec postgres-dw psql -U crypto_admin -d crypto_dw_test -c "SELECT COUNT(*), MIN(open_time), MAX(open_time) FROM fact_predictions;"
   docker exec postgres-dw psql -U crypto_admin -d crypto_dw -c "SELECT COUNT(*) FROM fact_predictions;"
   ```

---

## 8. Known Limitations & Remaining Work
1. **Production `fact_predictions` Empty Until Approved**: Live ML streaming scoring was verified end-to-end against `crypto_dw_test`; production `crypto_dw.fact_predictions` has `0` rows until explicit authorization is given.
2. **Economic Edge**: Offline Phase 3G.3 `5m` models (`rf` Test AUC `0.5358`) did not achieve positive net returns under `10 bps` round-trip fees (`-10.04 bps/trade`) and remain experimental.
3. **Runtime Split**: `streaming_scoring.py` runs in `Python 3.10.11` (`crypto-jupyter:local`) rather than `spark-worker` (`3.7.10`) or `airflow-scheduler` (`3.11.9`).
4. **Git Push**: Local `main` (`699e875`) and new integration files (`streaming_scoring.py`, `analytics_views.sql`, `setup_analytics_dashboards.py`, this report) are not pushed to GitHub (`origin` requires interactive credentials).
