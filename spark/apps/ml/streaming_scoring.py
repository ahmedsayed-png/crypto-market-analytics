"""
==============================================================================
spark/apps/ml/streaming_scoring.py
Real-Time / Micro-Batch ML Scoring Job for Completed 1m Streaming Klines.

Architecture:
  Kafka ('crypto_klines_streaming')
    -> Spark Structured Streaming (separate checkpoint)
    -> Completed Candle Validation (interval='1m', is_closed=True, valid OHLCV)
    -> Causal 90m Historical Context Lookback from HDFS (no future leakage)
    -> Existing 25-Feature Engineering (ml.features.add_features)
    -> Existing Random Forest PipelineModel (ml/models_staging/...)
    -> Idempotent PostgreSQL Sink (ml.predict_sink.publish_predictions)

Runtime Note:
  Must run in Python 3.10.11 + PySpark 3.3.0 (e.g., crypto-jupyter:local) because
  PipelineModel.load() fails under Python 3.11.9 (cloudpickle IndexError) and
  spark-worker uses Python 3.7.10.
==============================================================================
"""

import argparse
import logging
import os
import sys
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

APPS_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
REPO_ROOT = os.path.abspath(os.path.join(APPS_DIR, "..", ".."))
for _p in (REPO_ROOT, APPS_DIR):
    if _p not in sys.path:
        sys.path.insert(0, _p)

try:
    from spark.apps.ml.features import FEATURE_COLUMNS, add_features
    from spark.apps.ml.loader import load_klines
    from spark.apps.ml.predict_sink import publish_predictions
    from spark.apps.spark_schemas import CANONICAL_KLINE_SPARK_SCHEMA
except ImportError:
    from ml.features import FEATURE_COLUMNS, add_features
    from ml.loader import load_klines
    from ml.predict_sink import publish_predictions
    from spark_schemas import CANONICAL_KLINE_SPARK_SCHEMA

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [%(name)s]: %(message)s",
)
logger = logging.getLogger("crypto_ml_streaming_scoring")

DEFAULT_MODEL_PATH = (
    "hdfs://namenode:9000/data/crypto/models_staging/phase3g3_evaluation/"
    "models/horizon_5m/rf/phase3g3_test/pipeline_model"
)
DEFAULT_HDFS_KLINES = "hdfs://namenode:9000/data/crypto/historical/klines"
DEFAULT_CHECKPOINT = "hdfs://namenode:9000/data/crypto/checkpoints/ml_streaming_scoring_rf_5m"


def _load_recent_context_from_pg(
    spark: SparkSession,
    pg_config: Dict[str, Any],
    symbols: List[str],
    min_open_time_ms: int,
    max_open_time_ms: int,
    lookback_minutes: int = 90,
) -> Optional[DataFrame]:
    """Load strictly past/current (<= max_open_time_ms) closed 1m context from PostgreSQL fact_klines_min."""
    import psycopg2
    from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

    ctx_start_dt = datetime.fromtimestamp((min_open_time_ms - lookback_minutes * 60_000) / 1000.0, tz=timezone.utc).replace(tzinfo=None)
    ctx_end_dt = datetime.fromtimestamp(max_open_time_ms / 1000.0, tz=timezone.utc).replace(tzinfo=None)

    conn = psycopg2.connect(**pg_config)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    symbol,
                    (EXTRACT(EPOCH FROM (open_time AT TIME ZONE 'UTC')) * 1000)::bigint AS open_time,
                    open::double precision,
                    high::double precision,
                    low::double precision,
                    close::double precision,
                    volume::double precision,
                    number_of_trades::bigint,
                    taker_buy_volume::double precision AS taker_buy_base_volume
                FROM fact_klines_min
                WHERE symbol = ANY(%s)
                  AND open_time >= %s
                  AND open_time <= %s
                """,
                (symbols, ctx_start_dt, ctx_end_dt),
            )
            rows = cur.fetchall()
    finally:
        conn.close()

    if not rows:
        return None

    schema = StructType([
        StructField("symbol", StringType(), False),
        StructField("open_time", LongType(), False),
        StructField("open", DoubleType(), False),
        StructField("high", DoubleType(), False),
        StructField("low", DoubleType(), False),
        StructField("close", DoubleType(), False),
        StructField("volume", DoubleType(), False),
        StructField("number_of_trades", LongType(), False),
        StructField("taker_buy_base_volume", DoubleType(), False),
    ])
    return spark.createDataFrame(rows, schema=schema)


def _load_recent_context(
    spark: SparkSession,
    hdfs_klines_base: str,
    symbols: List[str],
    min_open_time_ms: int,
    max_open_time_ms: int,
    lookback_minutes: int = 90,
) -> Optional[DataFrame]:
    """Load strictly past/current (<= max_open_time_ms) closed 1m context from HDFS."""
    ctx_start_ms = min_open_time_ms - lookback_minutes * 60_000
    d_start = datetime.fromtimestamp(ctx_start_ms / 1000.0, tz=timezone.utc).date()
    d_end = datetime.fromtimestamp(max_open_time_ms / 1000.0, tz=timezone.utc).date()

    date_strs: List[str] = []
    cur = d_start
    while cur <= d_end:
        date_strs.append(cur.strftime("%Y-%m-%d"))
        cur += timedelta(days=1)

    dfs: List[DataFrame] = []
    for sym in symbols:
        for d_str in date_strs:
            part_path = f"{hdfs_klines_base.rstrip('/')}/symbol={sym}/kline_date={d_str}"
            try:
                part_df = load_klines(spark, part_path, skip_dedup=True)
                dfs.append(part_df)
            except Exception as exc:
                logger.debug("Context partition not found or unreadable (%s): %s", part_path, exc)

    if not dfs:
        return None

    ctx_df = dfs[0]
    for extra in dfs[1:]:
        ctx_df = ctx_df.unionByName(extra, allowMissingColumns=True)

    return ctx_df.filter(
        (F.col("open_time") >= F.lit(ctx_start_ms)) & (F.col("open_time") <= F.lit(max_open_time_ms))
    )


def score_completed_batch(
    batch_df: DataFrame,
    batch_id: int,
    model: PipelineModel,
    hdfs_klines_base: str = DEFAULT_HDFS_KLINES,
    model_name: str = "rf",
    horizon_min: int = 5,
    version_tag: str = "phase3g3_test",
    pg_context_config: Optional[Dict[str, Any]] = None,
    pg_config: Optional[Dict[str, Any]] = None,
    publish: bool = False,
) -> Dict[str, Any]:
    """Score completed 1m candles in a micro-batch with causal 90m context and sink idempotently."""
    if batch_df.rdd.isEmpty():
        logger.info("Batch %d: empty completed-candle batch, skipping.", batch_id)
        return {"batch_id": batch_id, "scored_rows": 0, "published": False}

    # Deduplicate duplicate Kafka messages on (symbol, open_time), keeping latest event_time
    dedup_win = Window.partitionBy("symbol", "open_time").orderBy(F.col("event_time").desc_nulls_last())
    batch_dedup = (
        batch_df.withColumn("_rn", F.row_number().over(dedup_win))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .cache()
    )

    try:
        stats = batch_dedup.agg(
            F.min("open_time").alias("min_ts"),
            F.max("open_time").alias("max_ts"),
            F.count("*").alias("cnt"),
        ).collect()[0]
        batch_cnt = int(stats["cnt"])
        min_ts = int(stats["min_ts"])
        max_ts = int(stats["max_ts"])
        symbols = [r[0] for r in batch_dedup.select("symbol").distinct().collect()]
        logger.info(
            "Batch %d: scoring %d completed candles across %d symbols [%d..%d]",
            batch_id, batch_cnt, len(symbols), min_ts, max_ts,
        )

        # Build causal context (<= max_ts) from PostgreSQL fact_klines_min (or HDFS fallback) + current batch
        batch_keys = batch_dedup.select("symbol", "open_time").distinct()
        ctx_hist = None
        ctx_pg = pg_context_config or pg_config
        if ctx_pg is not None:
            try:
                ctx_hist = _load_recent_context_from_pg(
                    batch_dedup.sparkSession, ctx_pg, symbols, min_ts, max_ts, lookback_minutes=90
                )
            except Exception as exc:
                logger.warning("PostgreSQL context lookup failed, falling back to HDFS: %s", exc)
        if ctx_hist is None:
            ctx_hist = _load_recent_context(
                batch_dedup.sparkSession, hdfs_klines_base, symbols, min_ts, max_ts, lookback_minutes=90
            )

        needed_cols = [
            "symbol", "open_time", "open", "high", "low", "close",
            "volume", "number_of_trades", "taker_buy_base_volume", "event_time",
        ]
        batch_aligned = batch_dedup.select(
            *[F.col(c) if c in batch_dedup.columns else F.lit(None).alias(c) for c in needed_cols]
        ).withColumn("_priority", F.lit(1))

        if ctx_hist is not None:
            ctx_aligned = ctx_hist.select(
                *[F.col(c) if c in ctx_hist.columns else F.lit(None).alias(c) for c in needed_cols]
            ).withColumn("_priority", F.lit(0))
            combined = ctx_aligned.unionByName(batch_aligned)
        else:
            combined = batch_aligned

        ctx_win = Window.partitionBy("symbol", "open_time").orderBy(
            F.col("_priority").desc(), F.col("event_time").desc_nulls_last()
        )
        dedup_ctx = (
            combined.withColumn("_rn", F.row_number().over(ctx_win))
            .filter(F.col("_rn") == 1)
            .drop("_rn", "_priority")
        )

        # Compute exact 25 causal features, then restrict strictly to newly completed batch keys
        feat_df = add_features(dedup_ctx, drop_nulls=True)
        batch_feats = feat_df.join(batch_keys, on=["symbol", "open_time"], how="inner")
        scorable_cnt = batch_feats.count()
        if scorable_cnt == 0:
            logger.warning(
                "Batch %d: 0 scorable rows after 60m warm-up filter (insufficient continuous history).",
                batch_id,
            )
            return {"batch_id": batch_id, "scored_rows": 0, "published": False}

        scored = (
            model.transform(batch_feats)
            .withColumn("p_up", vector_to_array(F.col("probability")).getItem(1).cast("double"))
            .withColumn("horizon_min", F.lit(int(horizon_min)).cast("int"))
            .withColumn("model_name", F.lit(model_name))
            .withColumn("current_close", F.col("close").cast("double"))
            .select(
                "symbol",
                "open_time",
                "horizon_min",
                "model_name",
                F.col("prediction").cast("int").alias("prediction"),
                "p_up",
                "current_close",
            )
        )
        pdf = scored.toPandas()
        sink_res = publish_predictions(
            pdf,
            pg_config=pg_config,
            version_tag=version_tag,
            publish=publish,
        )
        logger.info("Batch %d completed: scored=%d, sink=%s", batch_id, len(pdf), sink_res)
        return {"batch_id": batch_id, "scored_rows": len(pdf), **sink_res}
    finally:
        batch_dedup.unpersist()


def run_streaming_scoring(args: argparse.Namespace) -> None:
    spark = (
        SparkSession.builder
        .appName("CryptoMLStreamingScoring")
        .master(args.spark_master)
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    logger.info("Loading PipelineModel from: %s", args.model_path)
    model = PipelineModel.load(args.model_path)
    assembler_cols = list(model.stages[0].getInputCols())
    if assembler_cols != list(FEATURE_COLUMNS):
        raise ValueError(f"Model feature mismatch: {assembler_cols} != {list(FEATURE_COLUMNS)}")

    pg_context_config = {
        "host": args.pg_host,
        "port": args.pg_port,
        "dbname": args.pg_context_db,
        "user": args.pg_user,
        "password": args.pg_password,
    }
    pg_config = {
        "host": args.pg_host,
        "port": args.pg_port,
        "dbname": args.pg_db,
        "user": args.pg_user,
        "password": args.pg_password,
    }

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.kafka_bootstrap)
        .option("subscribe", args.kafka_topic)
        .option("startingOffsets", args.starting_offsets)
        .option("maxOffsetsPerTrigger", args.max_offsets_per_trigger)
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed = (
        raw_stream.selectExpr("CAST(value AS STRING) AS json_str")
        .select(F.from_json(F.col("json_str"), CANONICAL_KLINE_SPARK_SCHEMA).alias("data"))
        .select("data.*")
        .filter(
            (F.col("interval") == "1m")
            & (F.col("is_closed") == True)  # noqa: E712
            & F.col("symbol").isNotNull()
            & F.col("open_time").isNotNull()
            & (F.col("open") > 0)
            & (F.col("high") >= F.col("low"))
            & (F.col("close") > 0)
            & (F.col("volume") >= 0)
        )
    )

    def _process_batch(batch_df: DataFrame, batch_id: int) -> None:
        try:
            score_completed_batch(
                batch_df=batch_df,
                batch_id=batch_id,
                model=model,
                hdfs_klines_base=args.hdfs_klines,
                model_name=args.model_name,
                horizon_min=args.horizon,
                version_tag=args.version_tag,
                pg_context_config=pg_context_config,
                pg_config=pg_config,
                publish=args.publish,
            )
        except Exception:
            logger.exception("Scoring failed on micro-batch %d", batch_id)
            raise

    writer = (
        parsed.writeStream
        .foreachBatch(_process_batch)
        .option("checkpointLocation", args.checkpoint_path)
    )
    if args.available_now:
        query = writer.trigger(availableNow=True).start()
    else:
        query = writer.trigger(processingTime=args.trigger_interval).start()

    query.awaitTermination()


def main() -> None:
    parser = argparse.ArgumentParser(description="Spark Structured Streaming ML Scoring")
    parser.add_argument("--spark-master", default="local[1]")
    parser.add_argument("--kafka-bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    parser.add_argument("--kafka-topic", default="crypto_klines_streaming")
    parser.add_argument("--starting-offsets", default="latest")
    parser.add_argument("--max-offsets-per-trigger", type=int, default=500)
    parser.add_argument("--hdfs-klines", default=DEFAULT_HDFS_KLINES)
    parser.add_argument("--model-path", default=DEFAULT_MODEL_PATH)
    parser.add_argument("--model-name", default="rf")
    parser.add_argument("--horizon", type=int, default=5)
    parser.add_argument("--version-tag", default="phase3g3_test")
    parser.add_argument("--checkpoint-path", default=DEFAULT_CHECKPOINT)
    parser.add_argument("--trigger-interval", default="30 seconds")
    parser.add_argument("--available-now", action="store_true")
    parser.add_argument("--pg-host", default=os.environ.get("POSTGRES_DW_HOST", "postgres-dw"))
    parser.add_argument("--pg-port", type=int, default=int(os.environ.get("POSTGRES_DW_PORT", "5432")))
    parser.add_argument("--pg-db", default=os.environ.get("POSTGRES_DW_DB", "crypto_dw"))
    parser.add_argument("--pg-context-db", default=os.environ.get("POSTGRES_DW_DB", "crypto_dw"))
    parser.add_argument("--pg-user", default=os.environ.get("POSTGRES_DW_USER", "crypto_admin"))
    parser.add_argument("--pg-password", default=os.environ.get("POSTGRES_DW_PASSWORD", "crypto_secure_password_123"))
    parser.add_argument("--publish", action="store_true", help="Explicitly enable PostgreSQL writes (default: dry-run)")
    args = parser.parse_args()
    run_streaming_scoring(args)


if __name__ == "__main__":
    main()
