"""
==============================================================================
spark/apps/streaming_processing.py
Apache Spark Structured Streaming Pipeline for Crypto Market Analytics.

Responsibilities:
1. Consume live streaming Kline events from Kafka topic 'crypto_klines_streaming'.
2. Watermarking and event-time parsing using canonical Kline schema.
3. Validate and filter corrupt / non-compliant records, with quarantine routing.
4. Deterministic window-based deduplication ensuring finalized candles (is_closed=True)
   are never dropped or overwritten by provisional updates.
5. Structured Parquet sink to separate HDFS streaming path with Snappy compression.
6. Persistent checkpointing in HDFS for fault tolerance and recovery.
7. Micro-batch sink to PostgreSQL Data Warehouse ('fact_klines_min') for finalized candles.
8. Comprehensive operational metrics logging per micro-batch.
==============================================================================
"""

import argparse
import logging
import os
import sys
import time
from typing import Optional

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery
from pyspark.sql.types import TimestampType

from spark_schemas import (
    CANONICAL_KLINE_SPARK_SCHEMA,
    KLINE_PARQUET_COLUMNS,
    get_kline_rejection_reason_expr,
    get_kline_validity_expr,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
logger = logging.getLogger("spark_streaming_processing")


def build_spark_session(app_name: str, master: Optional[str] = None) -> SparkSession:
    """Build SparkSession configured for streaming operations."""
    builder = SparkSession.builder.appName(app_name)
    if master:
        builder = builder.master(master)

    builder = (
        builder
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.streaming.checkpointLocation.checkpointDir", "/tmp/checkpoints")
    )
    return builder.getOrCreate()


def run_streaming_pipeline(args: argparse.Namespace) -> None:
    """Initialize and run Spark Structured Streaming job."""
    logger.info("Initializing Spark Streaming Session: %s", args.app_name)
    spark = build_spark_session(args.app_name, args.spark_master)
    spark.sparkContext.setLogLevel("WARN")

    try:
        logger.info(
            "Subscribing to streaming topic '%s' on broker '%s'",
            args.kafka_topic,
            args.kafka_bootstrap,
        )

        # 1. Structured Streaming Read from Kafka
        df_stream_raw = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", args.kafka_bootstrap)
            .option("subscribe", args.kafka_topic)
            .option("startingOffsets", args.starting_offsets)
            .option("failOnDataLoss", "false")
            .load()
        )

        # 2. Extract metadata and parse JSON value
        df_parsed = df_stream_raw.select(
            F.col("key").cast("string").alias("kafka_key"),
            F.col("topic"),
            F.col("partition"),
            F.col("offset"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.col("value").cast("string").alias("raw_value"),
            F.from_json(F.col("value").cast("string"), CANONICAL_KLINE_SPARK_SCHEMA).alias("kline"),
        )

        # 3. Unified Data Quality and Validation Rules (shared with historical_processing.py)
        is_valid = get_kline_validity_expr("kline")
        rejection_reason = get_kline_rejection_reason_expr("kline")

        df_validated = df_parsed.select(
            F.col("kafka_key"),
            F.col("topic"),
            F.col("partition"),
            F.col("offset"),
            F.col("kafka_timestamp"),
            F.col("raw_value"),
            is_valid.alias("is_valid"),
            F.when(~is_valid, rejection_reason).otherwise(F.lit(None)).alias("rejection_reason"),
            F.upper(F.trim(F.col("kline.symbol"))).alias("symbol"),
            F.coalesce(F.col("kline.interval"), F.lit("1m")).alias("interval"),
            F.col("kline.open_time"),
            (F.col("kline.open_time") / 1000.0).cast(TimestampType()).alias("open_time_dt"),
            F.col("kline.open"),
            F.col("kline.high"),
            F.col("kline.low"),
            F.col("kline.close"),
            F.col("kline.volume"),
            F.col("kline.close_time"),
            (F.col("kline.close_time") / 1000.0).cast(TimestampType()).alias("close_time_dt"),
            F.coalesce(F.col("kline.quote_volume"), F.col("kline.quote_asset_volume")).alias("quote_volume"),
            F.coalesce(F.col("kline.quote_asset_volume"), F.col("kline.quote_volume")).alias("quote_asset_volume"),
            F.col("kline.number_of_trades"),
            F.coalesce(F.col("kline.taker_buy_volume"), F.col("kline.taker_buy_base_volume")).alias("taker_buy_volume"),
            F.coalesce(F.col("kline.taker_buy_base_volume"), F.col("kline.taker_buy_volume")).alias("taker_buy_base_volume"),
            F.col("kline.taker_buy_quote_volume"),
            F.coalesce(F.col("kline.is_closed"), F.lit(False)).alias("is_closed"),
            F.coalesce(F.col("kline.event_time"), F.col("kline.close_time")).alias("event_time"),
            F.coalesce(F.col("kline.source"), F.col("kline.data_source"), F.lit("realtime")).alias("source"),
            F.coalesce(F.col("kline.data_source"), F.col("kline.source"), F.lit("realtime")).alias("data_source"),
            F.current_timestamp().alias("processed_at"),
            F.to_date((F.col("kline.open_time") / 1000.0).cast(TimestampType())).alias("kline_date"),
        )

        # 4. Watermarking on open_time_dt (10-minute late arrival tolerance)
        df_watermarked = df_validated.withWatermark("open_time_dt", "10 minutes")

        hdfs_sink_path = f"{args.hdfs_namenode.rstrip('/')}/{args.hdfs_output_path.lstrip('/')}"
        hdfs_rejected_path = f"{args.hdfs_namenode.rstrip('/')}/{args.hdfs_rejected_path.lstrip('/')}"
        hdfs_provisional_path = f"{args.hdfs_namenode.rstrip('/')}/{args.hdfs_provisional_path.lstrip('/')}"
        checkpoint_path = f"{args.hdfs_namenode.rstrip('/')}/{args.hdfs_checkpoint_path.lstrip('/')}"

        logger.info("Configuring streaming sink to HDFS: %s (checkpoint: %s)", hdfs_sink_path, checkpoint_path)

        def write_micro_batch(batch_df, batch_id):
            """
            Micro-batch handler executing:
            1. Quarantine of malformed/invalid records to HDFS rejected path.
            2. Deterministic deduplication ensuring finalized candles take precedence over provisional.
            3. Writing clean finalized candles to HDFS Parquet lake.
            4. Writing to PostgreSQL DW fact_klines_min (if enabled).
            """
            batch_start_time = time.time()
            total_records = batch_df.count()

            if total_records == 0:
                logger.info("[Batch #%d] 0 records received.", batch_id)
                return

            # Separate valid from rejected
            df_rejected = batch_df.filter(F.col("is_valid") == False)
            df_valid = batch_df.filter(F.col("is_valid") == True)

            rejected_count = df_rejected.count()
            valid_count = df_valid.count()

            # 1. Quarantine Rejected Records
            if rejected_count > 0:
                logger.warning("[Batch #%d] Quarantining %d malformed records to: %s", batch_id, rejected_count, hdfs_rejected_path)
                (
                    df_rejected.select(
                        "kafka_key", "topic", "partition", "offset", "kafka_timestamp", "raw_value", "rejection_reason", "processed_at"
                    )
                    .write
                    .mode("append")
                    .format("json")
                    .save(hdfs_rejected_path)
                )

            if valid_count == 0:
                logger.info("[Batch #%d] 0 valid records remaining after validation.", batch_id)
                return

            # 2. Deterministic Deduplication:
            # Rank within (symbol, open_time) by is_closed DESC, event_time DESC.
            # Finalized candles (is_closed=True) ALWAYS take precedence over provisional (is_closed=False).
            window_spec = Window.partitionBy("symbol", "open_time").orderBy(
                F.col("is_closed").desc(),
                F.col("event_time").desc(),
            )
            df_deduped = (
                df_valid
                .withColumn("_row_num", F.row_number().over(window_spec))
                .filter(F.col("_row_num") == 1)
                .drop("_row_num")
            ).cache()

            try:
                df_finalized = df_deduped.filter(F.col("is_closed") == True)
                df_provisional = df_deduped.filter(F.col("is_closed") == False)

                finalized_count = df_finalized.count()
                provisional_count = df_provisional.count()

                # 3. Write Finalized Candles to HDFS Parquet Lake
                # Output fields matching analytical schema
                kline_columns = KLINE_PARQUET_COLUMNS

                hdfs_written = 0
                if finalized_count > 0:
                    (
                        df_finalized.select(*kline_columns)
                        .write
                        .mode("append")
                        .format("parquet")
                        .partitionBy("symbol", "kline_date")
                        .save(hdfs_sink_path)
                    )
                    hdfs_written = finalized_count

                # 4. Optional: Save provisional updates if requested
                if args.save_provisional and provisional_count > 0:
                    (
                        df_provisional.select(*kline_columns)
                        .write
                        .mode("append")
                        .format("parquet")
                        .partitionBy("symbol", "kline_date")
                        .save(hdfs_provisional_path)
                    )

                # 5. Write to PostgreSQL DW if enabled (ONLY finalized candles)
                postgres_written = 0
                if args.enable_postgres and finalized_count > 0:
                    pg_url = f"jdbc:postgresql://{args.postgres_host}:{args.postgres_port}/{args.postgres_db}"
                    pg_table = "fact_klines_min"

                    pg_batch = df_finalized.select(
                        F.col("open_time_dt").alias("open_time"),
                        "symbol",
                        "open",
                        "high",
                        "low",
                        "close",
                        "volume",
                        F.coalesce(F.col("quote_volume"), F.lit(0.0)).alias("quote_volume"),
                        F.coalesce(F.col("number_of_trades"), F.lit(0)).alias("number_of_trades"),
                        F.coalesce(F.col("taker_buy_volume"), F.lit(0.0)).alias("taker_buy_volume"),
                        F.coalesce(F.col("taker_buy_quote_volume"), F.lit(0.0)).alias("taker_buy_quote_volume"),
                        "processed_at",
                    )

                    try:
                        # Bounded idempotent anti-join against existing keys in the batch time window
                        time_bounds = pg_batch.agg(
                            F.min("open_time").alias("min_t"),
                            F.max("open_time").alias("max_t"),
                        ).first()
                        min_t_str = time_bounds["min_t"].strftime("%Y-%m-%d %H:%M:%S.%f")
                        max_t_str = time_bounds["max_t"].strftime("%Y-%m-%d %H:%M:%S.%f")
                        bounded_query = (
                            f"(SELECT open_time, symbol FROM {pg_table} "
                            f"WHERE open_time >= TIMESTAMP '{min_t_str}' "
                            f"AND open_time <= TIMESTAMP '{max_t_str}') AS existing_keys"
                        )
                        existing_keys_df = (
                            batch_df.sparkSession.read.format("jdbc")
                            .option("url", pg_url)
                            .option("dbtable", bounded_query)
                            .option("user", args.postgres_user)
                            .option("password", args.postgres_password)
                            .option("driver", "org.postgresql.Driver")
                            .load()
                        )
                        df_to_insert = pg_batch.join(existing_keys_df, on=["open_time", "symbol"], how="left_anti")
                        to_insert_count = df_to_insert.count()

                        if to_insert_count > 0:
                            (
                                df_to_insert.write
                                .format("jdbc")
                                .option("url", pg_url)
                                .option("dbtable", pg_table)
                                .option("user", args.postgres_user)
                                .option("password", args.postgres_password)
                                .option("driver", "org.postgresql.Driver")
                                .mode("append")
                                .save()
                            )
                            postgres_written = to_insert_count
                            logger.info("[Batch #%d] Successfully inserted %d finalized records into PostgreSQL '%s'", batch_id, to_insert_count, pg_table)
                        else:
                            logger.info("[Batch #%d] All %d finalized records already exist in PostgreSQL '%s' (idempotent skip)", batch_id, finalized_count, pg_table)
                    except Exception as exc:
                        logger.error("[Batch #%d] PostgreSQL sink error: %s", batch_id, exc)
                        raise RuntimeError(f"PostgreSQL streaming sink failure in micro-batch #{batch_id}: {exc}") from exc

            finally:
                df_deduped.unpersist()

            duration_s = time.time() - batch_start_time
            logger.info(
                "[Batch #%d COMPLETED in %.2fs] Input: %d | Valid: %d | Rejected: %d | "
                "Finalized: %d | Provisional: %d | HDFS Written: %d | PostgreSQL Written: %d",
                batch_id, duration_s, total_records, valid_count, rejected_count,
                finalized_count, provisional_count, hdfs_written, postgres_written,
            )

        # 5. Start Streaming Query
        writer = (
            df_watermarked.writeStream
            .foreachBatch(write_micro_batch)
            .option("checkpointLocation", checkpoint_path)
        )

        if args.smoke_test:
            logger.info("Executing streaming pipeline in bounded SMOKE TEST mode (Trigger.AvailableNow)...")
            query = writer.trigger(availableNow=True).start()
            query.awaitTermination()
            logger.info("Bounded smoke test completed successfully.")
        else:
            logger.info("Starting continuous streaming query (trigger: %s)...", args.trigger_interval)
            query = writer.trigger(processingTime=args.trigger_interval).start()
            if args.timeout_seconds:
                logger.info("Streaming query will terminate automatically after %d seconds.", args.timeout_seconds)
                query.awaitTermination(timeout=args.timeout_seconds)
                query.stop()
            else:
                query.awaitTermination()

    finally:
        spark.stop()
        logger.info("Streaming Spark session cleanly closed.")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Spark Structured Streaming Real-Time Kline Job")

    parser.add_argument("--app-name", default="CryptoStreamingJob", help="Application name")
    parser.add_argument("--spark-master", default=None, help="Spark Master URL")

    # Kafka
    parser.add_argument(
        "--kafka-bootstrap",
        default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        help="Kafka bootstrap server",
    )
    parser.add_argument(
        "--kafka-topic",
        default=os.environ.get("KAFKA_TOPIC_STREAMING_KLINES", "crypto_klines_streaming"),
        help="Kafka real-time streaming topic",
    )
    parser.add_argument(
        "--starting-offsets",
        default=os.environ.get("STREAMING_STARTING_OFFSETS", "latest"),
        help="Kafka starting offsets (latest or earliest)",
    )

    # HDFS
    parser.add_argument(
        "--hdfs-namenode",
        default=os.environ.get("HDFS_NAMENODE", "hdfs://namenode:9000"),
        help="HDFS NameNode URL",
    )
    parser.add_argument(
        "--hdfs-output-path",
        default=os.environ.get("HDFS_STREAMING_OUTPUT", "/data/crypto/streaming/klines"),
        help="HDFS directory for real-time Parquet stream (finalized candles)",
    )
    parser.add_argument(
        "--hdfs-rejected-path",
        default=os.environ.get("HDFS_STREAMING_REJECTED", "/data/crypto/streaming/rejected"),
        help="HDFS directory for quarantined malformed records",
    )
    parser.add_argument(
        "--hdfs-provisional-path",
        default=os.environ.get("HDFS_STREAMING_PROVISIONAL", "/data/crypto/streaming/provisional"),
        help="HDFS directory for optional provisional candle updates",
    )
    parser.add_argument(
        "--save-provisional",
        action="store_true",
        default=os.environ.get("SAVE_PROVISIONAL_UPDATES", "false").lower() in ("true", "1", "yes"),
        help="Whether to persist in-progress provisional candles to HDFS provisional path",
    )
    parser.add_argument(
        "--hdfs-checkpoint-path",
        default=os.environ.get("HDFS_STREAMING_CHECKPOINT", "/data/crypto/checkpoints/streaming_klines"),
        help="HDFS checkpoint directory",
    )

    # Trigger & Execution Mode
    parser.add_argument(
        "--trigger-interval",
        default=os.environ.get("STREAMING_TRIGGER_INTERVAL", "10 seconds"),
        help="Micro-batch processing interval",
    )
    parser.add_argument(
        "--smoke-test",
        action="store_true",
        default=False,
        help="Run in bounded mode (AvailableNow) to test without keeping query open indefinitely",
    )
    parser.add_argument(
        "--timeout-seconds",
        type=int,
        default=None,
        help="Optional timeout in seconds to gracefully terminate streaming query",
    )

    # PostgreSQL DW
    parser.add_argument("--postgres-host", default=os.environ.get("POSTGRES_DW_HOST", "postgres-dw"))
    parser.add_argument("--postgres-port", default=os.environ.get("POSTGRES_DW_PORT", "5432"))
    parser.add_argument("--postgres-db", default=os.environ.get("POSTGRES_DW_DB", "crypto_dw"))
    parser.add_argument("--postgres-user", default=os.environ.get("POSTGRES_DW_USER", "crypto_admin"))
    parser.add_argument("--postgres-password", default=os.environ.get("POSTGRES_DW_PASSWORD", "crypto_secure_password_123"))
    parser.add_argument(
        "--enable-postgres",
        action="store_true",
        default=os.environ.get("ENABLE_POSTGRES_STREAMING_SINK", "false").lower() in ("true", "1", "yes"),
        help="Whether to write streaming micro-batches to PostgreSQL DW",
    )

    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run_streaming_pipeline(args)
