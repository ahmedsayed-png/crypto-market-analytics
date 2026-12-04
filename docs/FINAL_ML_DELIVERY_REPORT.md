# Final ML Delivery Report — Crypto Market Analytics

**Branch**: `feature/spark-mllib-integration` (base `main` untouched at `ca00d50`)  
**Date**: 2026-12-04  
**Status**: End-to-end ML training, HDFS artifact persistence, Airflow orchestration, Python 3.10 scoring runtime, and PostgreSQL dry-run sink verified; **no model is promoted to production (`publish_predictions=False`)**.

---

## 1. ML Architecture & Data Flow

1. **Historical Input (`HDFS`)**: Closed 1-minute OHLCV klines stored as Hive-partitioned Parquet (`symbol=.../kline_date=...`) at `hdfs://namenode:9000/data/crypto/historical/klines`.
2. **Hardened Loader (`spark/apps/ml/loader.py`)**: Reads Parquet with optional `mergeSchema`, automatic `basePath` inference for single-symbol/date partition reads, `interval == '1m'` & `is_closed == true` filtering, required-column validation, and `(symbol, open_time)` deduplication.
3. **Causal Feature Engineering (`spark/apps/ml/features.py`)**: Computes 25 scale-free, gap-safe technical features (`BASE_FEATURE_COLUMNS`) using strictly past/current observations (`rowsBetween(-N, 0)` and `lag`), dropping the 60-minute warm-up window via `drop_null_features`.
4. **Gap-Safe Labels & Chronological Splits (`spark/apps/ml/labels.py`, `spark/apps/ml/splits.py`)**: Computes forward `5m` direction (`target_direction_5m`) with `lead(open_time, 5) - open_time == 300000` ms continuity checks and chronological 70% / 15% / 15% train/val/test splits with a `5m` purge embargo.
5. **Leak-Free Pipeline (`spark/apps/ml/pipeline.py`, `spark/apps/ml/train.py`)**: Fits `VectorAssembler -> StandardScaler -> Classifier` and balanced class weights strictly on `train_df`, selects hyperparameters on `val_df`, and scores `test_df` once.
6. **Persistent HDFS Artifacts (`spark/apps/ml/artifacts.py`)**: Uses Hadoop `FileSystem` APIs with atomic staging (`_SUCCESS`, `metadata.json`, `feature_importance.json`, `pipeline_model/`, `test_predictions.parquet`).
7. **Evaluation & Gated Sink (`spark/apps/ml/evaluate.py`, `spark/apps/ml/predict_sink.py`)**: Generates Markdown evaluation reports on HDFS and maps prediction `1 -> UP`, `0 -> DOWN` to `fact_predictions` with `publish=False` by default and transactional idempotency when enabled.
8. **Airflow Orchestration (`airflow/dags/dag_crypto_ml_training.py`)**: `crypto_ml_training_pipeline` (`schedule_interval=None`, `max_active_runs=1`, `catchup=False`) with 6 `all_success`-gated tasks:
   `check_ml_prerequisites >> train_ml_models >> verify_model_artifacts >> evaluate_ml_models >> prepare_predictions >> publish_predictions_to_postgres`.

---

## 2. Evaluated Symbols, Models & Phase 3G.3 Results (Horizon: 5m)

### Scope
- **Four Evaluated Symbols**: `BTCUSDT` (`128,558` rows), `ETHUSDT` (`128,558` rows), `SOLUSDT` (`129,558` rows), `BNBUSDT` (`130,558` rows) over the continuous 90-day window `2026-09-04` to `2026-12-03` (`517,232` closed 1m rows).
- **Splits (`5m` purge embargo)**: `train = 361,631`, `val = 77,476` (`val_start = 2026-11-06 18:04 UTC`), `test = 77,500` (`test_start = 2026-11-20 04:58 UTC`).
- **Three Compared Models (`quick=True` baseline config)**:
  - `logreg` (`regParam=0.0001, elasticNetParam=0.0`)
  - `rf` (`numTrees=20, maxDepth=5`)
  - `gbt` (`maxIter=20, maxDepth=4, stepSize=0.1`)

### Aggregated Out-of-Sample Test Results (`N = 77,500`)

| Model | Val AUC | Test AUC | Accuracy | Maj Baseline | Precision | Recall | F1 | Brier | Pred UP % | TP / FP / TN / FN |
|---|---|---|---|---|---|---|---|---|---|---|
| `logreg` | 0.5283 | 0.5321 | 0.5256 | 0.5140 | 0.5114 | 0.5352 | 0.5230 | 0.2496 | 50.86% | 20157 / 19259 / 20575 / 17509 |
| `rf` | 0.5329 | 0.5358 | 0.5254 | 0.5140 | 0.5120 | 0.5016 | 0.5067 | 0.2491 | 47.61% | 18892 / 18007 / 21827 / 18774 |
| `gbt` | 0.5217 | 0.5291 | 0.5205 | 0.5140 | 0.5070 | 0.4812 | 0.4937 | 0.2496 | 46.12% | 18123 / 17621 / 22213 / 19543 |

### Per-Symbol & Per-Period Observations
- **Per-Symbol**: `ETHUSDT` (`rf` AUC `0.5458`) and `BTCUSDT` (`rf` AUC `0.5368`) were strongest; `SOLUSDT` underperformed the `0.5286` majority baseline on all three models (`logreg` `0.5173`, `rf` `0.5208`, `gbt` `0.5141`).
- **Temporal Decay (`Q1`–`Q4` Test Quartiles)**: In `Q4` (most recent quartile), accuracy dropped below the `0.5235` majority baseline for all three models (`logreg` `0.5163`, `rf` `0.5144`, `gbt` `0.5116`).

### Diagnostic Cost-Aware Backtest & Model Selection Decision
- **Methodology**: Non-overlapping 5-minute intervals (`15,500` intervals), long-only on `prediction == 1`, `5.0 bps` per side (`10.0 bps` round-trip fee).
  - `logreg`: `7,789` trades | Net Win Rate `23.15%` | Mean Net Return `-10.15 bps/trade`
  - `rf`: `7,343` trades | Net Win Rate `24.62%` | Mean Net Return `-10.04 bps/trade`
  - `gbt`: `7,073` trades | Net Win Rate `24.28%` | Mean Net Return `-10.12 bps/trade`
- **Provisional Demonstration Candidate**: `rf` (`horizon_5m/rf/phase3g3_test`, highest Val/Test AUC `0.5329`/`0.5358` and lowest Brier `0.2491`) is selected **provisionally for integration demonstration only** and is **explicitly labeled experimental, NOT production-approved**, because none of the tested `5m` models produced positive net returns after transaction costs.

---

## 3. Runtime Compatibility, Airflow DAG & PostgreSQL Integration Status

- **Airflow DAG (`crypto_ml_training_pipeline`)**:
  - Verified clean import (`airflow dags list-import-errors` → `No data found`).
  - Controlled run `phase3f_validation_003` completed with **`success`** across all 6 tasks (`BTCUSDT, ETHUSDT`, `horizon=5m`, `logreg`, `quick=True`, `publish_predictions=False`).
  - Failure propagation verified in `phase3f_validation_001` (`train_ml_models` failure blocked all 4 downstream tasks as `upstream_failed`).
- **Python 3.10 Scoring Runtime**:
  - `airflow-scheduler` (`Python 3.11.9` + `PySpark 3.3.0`) fails on `PipelineModel.load()` due to a `cloudpickle` `IndexError: tuple index out of range`.
  - Connecting a `Python 3.10.11` driver to `spark://spark-master:7077` fails during `PipelineModel.load()` (`DefaultParamsReader.loadMetadata` → `PythonRDD.runJob`) because `spark-worker` runs `Python 3.7.10`.
  - **Validated Solution**: Ephemeral `crypto-jupyter:local` (`Python 3.10.11` + `PySpark 3.3.0` + `OpenJDK 11.0.32`) running in `local[1]`/`local[2]` on `crypto-net` with direct `hdfs://namenode:9000` access. Verified `PipelineModel.load()`, `model.transform()`, and schema validation on `BTCUSDT` (`2026-12-03`, `898` rows, `0` nulls, `prediction in {0, 1}`).
- **PostgreSQL `fact_predictions` Integration**:
  - Schema verified (`prediction_id`, `open_time`, `symbol`, `current_close`, `predicted_direction`, `prediction_probability`, `model_version`, `created_at`).
  - `publish_predictions(..., version_tag="phase3g3_test", publish=False)` validated `898` rows in dry-run mode (`inserted_rows=0`).
  - Production `fact_predictions` row count remains **`0`**. Live PostgreSQL writes were tested in unit tests (`tests/ml/test_predict_sink.py`) and dry-run only; production publishing remains disabled.

---

## 4. Tests & Validations Executed

- **ML Unit Test Suite (`tests/ml/`)**: Executed in isolated Python 3.10 + PySpark 3.3.0 environments across Phases 2C–3D (49 PR #1 tests + Phase 3B/3C/3D tests for `loader`, `artifacts`, and `predict_sink` idempotency).
- **Airflow DAG Validation (`phase3f_validation_003`)**: All 6 tasks `success`; `publish_predictions_to_postgres` executed dry-run only.
- **Python 3.10 Scoring & Sink Dry-Run Check**: Loaded `horizon_5m/rf/phase3g3_test/pipeline_model`, scored `898` `BTCUSDT` rows (`p_up` in `[0.4635, 0.5573]`, `0` nulls), and validated `898` PostgreSQL records (`published=False`, `inserted_rows=0`).
- **Phase 3G.2 Audit (`phase3g1_scoring`)**: Report written to `hdfs://namenode:9000/data/crypto/models_staging/phase3g2_validation/validation_report.md`.
- **Phase 3G.3 Multi-Model Evaluation**: Report written to `hdfs://namenode:9000/data/crypto/models_staging/phase3g3_evaluation/multi_model_evaluation_report.md`.

---

## 5. Exact Demo Commands

1. **Check Airflow DAG & Latest Run Status**:
   ```bash
   docker exec airflow-scheduler airflow dags list-import-errors
   docker exec airflow-scheduler airflow tasks states-for-dag-run crypto_ml_training_pipeline phase3f_validation_003
   ```
2. **Load Experimental `rf` Model & Run Bounded Dry-Run Scoring (`Python 3.10.11`)**:
   ```bash
   docker run --rm --network crypto-net \
     -v "$(pwd)/spark/apps:/opt/spark-apps:ro" \
     -e PYTHONPATH=/opt/spark-apps \
     crypto-jupyter:local python3 -c '
   from pyspark.ml import PipelineModel
   from pyspark.ml.functions import vector_to_array
   from pyspark.sql import SparkSession, functions as F
   from ml.loader import load_klines
   from ml.features import add_features
   from ml.predict_sink import publish_predictions

   spark = SparkSession.builder.appName("MLDemo").master("local[1]").config("spark.driver.memory", "2g").config("spark.sql.session.timeZone", "UTC").getOrCreate()
   model = PipelineModel.load("hdfs://namenode:9000/data/crypto/models_staging/phase3g3_evaluation/models/horizon_5m/rf/phase3g3_test/pipeline_model")
   raw_df = load_klines(spark, "hdfs://namenode:9000/data/crypto/historical/klines/symbol=BTCUSDT/kline_date=2026-12-03")
   feat_df = add_features(raw_df, drop_nulls=True)
   scored = (
       model.transform(feat_df)
       .withColumn("p_up", vector_to_array(F.col("probability")).getItem(1).cast("double"))
       .withColumn("horizon_min", F.lit(5).cast("int"))
       .withColumn("model_name", F.lit("rf"))
       .withColumn("current_close", F.col("close").cast("double"))
       .select("symbol", "open_time", "horizon_min", "model_name", F.col("prediction").cast("int").alias("prediction"), "p_up", "current_close")
   )
   pdf = scored.toPandas()
   print("DRY_RUN:", publish_predictions(pdf, version_tag="phase3g3_test", publish=False))
   spark.stop()
   '
   ```
3. **Verify Production `fact_predictions` Remains Untouched**:
   ```bash
   docker exec postgres-dw sh -c 'psql -U "${POSTGRES_USER:-airflow}" -d "${POSTGRES_DB:-crypto_dw}" -c "SELECT COUNT(*) FROM fact_predictions;"'
   ```

---

## 6. Known Limitations & Future Work

1. **No Economic Edge at 5m**: Under `10 bps` round-trip fees, `logreg`, `rf`, and `gbt` all average ~`-10 bps/trade` net. Future work should test `15m`/`60m` horizons, higher-confidence thresholds, and richer microstructure/cross-asset features.
2. **Cluster Python Version Mismatch**: Aligning `spark-worker` and `airflow-scheduler` to `Python 3.10` would allow distributed `PipelineModel.load()` without the ephemeral `crypto-jupyter:local` `local[1]`/`local[2]` scoring runtime.
3. **Memory Bounds**: Full 366-day multi-symbol training requires either partition-pruned symbol loading in `train.py` or larger executor memory than the `3072 MB` remaining alongside streaming on `spark-worker`.
