"""
==============================================================================
spark/apps/ticker_streaming.py
Apache Spark Structured Streaming Pipeline for Binance 24h Ticker Statistics.

Responsibilities:
1. Consume real-time 24h rolling ticker statistics from Kafka topic 'ticker_events'.
2. Explicit schema parsing, validation, and event-time extraction.
3. Deduplicate within micro-batch using (symbol, close_time).
4. Append structured Snappy Parquet partitions to HDFS: /data/crypto/streaming/ticker.
5. Maintain independent fault-tolerant checkpoints.
==============================================================================
"""

import argparse
import logging
import os
import sys
import time
from typing import Optional

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType

from spark_schemas import TICKER_SPARK_SCHEMA

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
logger = logging.getLogger("spark_ticker_streaming")


def build_spark_session(app_name: str, master: Optional[str] = None) -> SparkSession:
    builder = SparkSession.builder.appName(app_name)
    if master:
        builder = builder.master(master)
    return (
        builder
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def run_ticker_pipeline(args: argparse.Namespace) -> None:
    logger.info("Initializing Spark Ticker Streaming: %s", args.app_name)
    spark = build_spark_session(args.app_name, args.spark_master)
    spark.sparkContext.setLogLevel("WARN")

    try:
        hdfs_sink = f"{args.hdfs_namenode.rstrip('/')}/{args.hdfs_output_path.lstrip('/')}"
        checkpoint_dir = f"{args.hdfs_namenode.rstrip('/')}/{args.hdfs_checkpoint_path.lstrip('/')}"

        df_raw = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", args.kafka_bootstrap)
            .option("subscribe", args.kafka_topic)
            .option("startingOffsets", args.starting_offsets)
            .option("failOnDataLoss", "false")
            .load()
        )

        df_parsed = df_raw.select(
            F.from_json(F.col("value").cast("string"), TICKER_SPARK_SCHEMA).alias("ticker")
        )

        is_valid = (
            F.col("ticker.symbol").isNotNull()
            & (F.length(F.trim(F.col("ticker.symbol"))) > 0)
            & F.col("ticker.last_price").isNotNull()
            & (F.col("ticker.last_price") > 0)
            & F.col("ticker.close_time").isNotNull()
            & (F.col("ticker.close_time") > 0)
        )

        df_valid = df_parsed.filter(is_valid).select(
            F.upper(F.trim(F.col("ticker.symbol"))).alias("symbol"),
            F.col("ticker.price_change"),
            F.col("ticker.price_change_pct"),
            F.col("ticker.weighted_avg_price"),
            F.col("ticker.open_price"),
            F.col("ticker.high_price"),
            F.col("ticker.low_price"),
            F.col("ticker.last_price"),
            F.col("ticker.volume"),
            F.col("ticker.quote_volume"),
            F.col("ticker.open_time"),
            F.col("ticker.close_time"),
            (F.col("ticker.close_time") / 1000.0).cast(TimestampType()).alias("close_time_dt"),
            F.col("ticker.count").alias("total_trades_24h"),
            F.coalesce(F.col("ticker.source"), F.lit("realtime")).alias("source"),
            F.current_timestamp().alias("processed_at"),
            F.to_date((F.col("ticker.close_time") / 1000.0).cast(TimestampType())).alias("ticker_date"),
        )

        df_watermarked = df_valid.withWatermark("close_time_dt", "10 minutes")

        def write_ticker_micro_batch(batch_df, batch_id):
            count = batch_df.count()
            if count == 0:
                return
            t0 = time.time()
            deduped = batch_df.dropDuplicates(["symbol", "close_time_dt"])
            deduped_count = deduped.count()

            (
                deduped.write
                .mode("append")
                .format("parquet")
                .partitionBy("symbol", "ticker_date")
                .save(hdfs_sink)
            )

            pg_written = 0
            if args.enable_postgres and deduped_count > 0:
                pg_url = f"jdbc:postgresql://{args.postgres_host}:{args.postgres_port}/{args.postgres_db}"
                pg_table = "fact_ticker_snapshots"
                pg_batch = deduped.select(
                    F.col("close_time_dt").alias("snapshot_time"),
                    "symbol",
                    "price_change",
                    "price_change_pct",
                    "weighted_avg_price",
                    "open_price",
                    "high_price",
                    "low_price",
                    "last_price",
                    "volume",
                    "quote_volume",
                    "total_trades_24h",
                    "processed_at",
                )
                time_bounds = pg_batch.agg(
                    F.min("snapshot_time").alias("min_t"),
                    F.max("snapshot_time").alias("max_t"),
                ).first()
                min_t_str = time_bounds["min_t"].strftime("%Y-%m-%d %H:%M:%S.%f")
                max_t_str = time_bounds["max_t"].strftime("%Y-%m-%d %H:%M:%S.%f")
                bounded_query = (
                    f"(SELECT symbol, snapshot_time FROM {pg_table} "
                    f"WHERE snapshot_time >= TIMESTAMP '{min_t_str}' "
                    f"AND snapshot_time <= TIMESTAMP '{max_t_str}') AS existing_keys"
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
                df_to_insert = pg_batch.join(existing_keys_df, on=["symbol", "snapshot_time"], how="left_anti")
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
                    pg_written = to_insert_count

            elapsed = time.time() - t0
            logger.info("[Ticker Batch #%d in %.2fs] Input: %d | Deduped & HDFS: %d | PostgreSQL: %d",
                        batch_id, elapsed, count, deduped_count, pg_written)

        writer = (
            df_watermarked.writeStream
            .foreachBatch(write_ticker_micro_batch)
            .option("checkpointLocation", checkpoint_dir)
        )

        if args.smoke_test:
            logger.info("Executing Ticker Stream in bounded SMOKE TEST mode...")
            q = writer.trigger(availableNow=True).start()
            q.awaitTermination()
        else:
            logger.info("Starting continuous Ticker Stream (trigger: %s)...", args.trigger_interval)
            q = writer.trigger(processingTime=args.trigger_interval).start()
            if args.timeout_seconds:
                q.awaitTermination(timeout=args.timeout_seconds)
                q.stop()
            else:
                q.awaitTermination()

    finally:
        spark.stop()
        logger.info("Spark Ticker streaming session closed.")


def parse_args():
    parser = argparse.ArgumentParser(description="Spark Structured Streaming 24h Ticker Statistics")
    parser.add_argument("--app-name", default="CryptoTickerStreamingJob")
    parser.add_argument("--spark-master", default=None)
    parser.add_argument("--kafka-bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    parser.add_argument("--kafka-topic", default=os.environ.get("KAFKA_TOPIC_TICKER", "ticker_events"))
    parser.add_argument("--starting-offsets", default=os.environ.get("STREAMING_STARTING_OFFSETS", "latest"))
    parser.add_argument("--hdfs-namenode", default=os.environ.get("HDFS_NAMENODE", "hdfs://namenode:9000"))
    parser.add_argument("--hdfs-output-path", default="/data/crypto/streaming/ticker")
    parser.add_argument("--hdfs-checkpoint-path", default="/data/crypto/checkpoints/streaming_ticker")
    parser.add_argument("--trigger-interval", default="10 seconds")
    parser.add_argument("--smoke-test", action="store_true", default=False)
    parser.add_argument("--timeout-seconds", type=int, default=None)
    parser.add_argument("--postgres-host", default=os.environ.get("POSTGRES_DW_HOST", "postgres-dw"))
    parser.add_argument("--postgres-port", default=os.environ.get("POSTGRES_DW_PORT", "5432"))
    parser.add_argument("--postgres-db", default=os.environ.get("POSTGRES_DW_DB", "crypto_dw"))
    parser.add_argument("--postgres-user", default=os.environ.get("POSTGRES_DW_USER", "crypto_admin"))
    parser.add_argument("--postgres-password", default=os.environ.get("POSTGRES_DW_PASSWORD", "crypto_secure_password_123"))
    parser.add_argument(
        "--enable-postgres",
        action="store_true",
        default=os.environ.get("ENABLE_POSTGRES_STREAMING_SINK", "false").lower() in ("true", "1", "yes"),
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run_ticker_pipeline(args)
