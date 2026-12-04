"""
==============================================================================
spark/apps/trades_streaming.py
Apache Spark Structured Streaming Pipeline for Binance Market Trades.

Responsibilities:
1. Consume real-time aggregated trades from Kafka topic 'market_trades'.
2. Explicit schema parsing, event-time extraction, and watermarking.
3. Validate trade records (positive prices, positive quantities, trade IDs).
4. Deduplicate within micro-batch using (symbol, aggregate_trade_id).
5. Append structured Snappy Parquet partitions to HDFS: /data/crypto/streaming/trades.
6. Maintain independent fault-tolerant checkpoints.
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

from spark_schemas import TRADE_SPARK_SCHEMA

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
logger = logging.getLogger("spark_trades_streaming")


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


def run_trades_pipeline(args: argparse.Namespace) -> None:
    logger.info("Initializing Spark Trades Streaming: %s", args.app_name)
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
            F.from_json(F.col("value").cast("string"), TRADE_SPARK_SCHEMA).alias("trade")
        )

        resolved_trade_type = (
            F.when(F.col("trade.trade_type").isNotNull(), F.col("trade.trade_type"))
            .when(F.col("trade.aggregate_trade_id").isNotNull(), F.lit("agg"))
            .otherwise(F.lit("raw"))
        )
        resolved_raw_id = F.coalesce(
            F.col("trade.raw_trade_id"),
            F.when(resolved_trade_type == F.lit("raw"), F.col("trade.trade_id")),
        )
        resolved_agg_id = F.col("trade.aggregate_trade_id")
        resolved_trade_id = F.coalesce(resolved_agg_id, resolved_raw_id, F.col("trade.trade_id"))

        is_valid = (
            F.col("trade.symbol").isNotNull()
            & (F.length(F.trim(F.col("trade.symbol"))) > 0)
            & resolved_trade_id.isNotNull()
            & F.col("trade.price").isNotNull()
            & (F.col("trade.price") > 0)
            & F.col("trade.quantity").isNotNull()
            & (F.col("trade.quantity") > 0)
            & F.col("trade.trade_time").isNotNull()
            & (F.col("trade.trade_time") > 0)
        )

        df_valid = df_parsed.filter(is_valid).select(
            F.upper(F.trim(F.col("trade.symbol"))).alias("symbol"),
            resolved_trade_type.alias("trade_type"),
            resolved_trade_id.alias("trade_id"),
            resolved_raw_id.alias("raw_trade_id"),
            resolved_agg_id.alias("aggregate_trade_id"),
            F.col("trade.price"),
            F.col("trade.quantity"),
            F.coalesce(F.col("trade.quote_quantity"), F.col("trade.price") * F.col("trade.quantity")).alias("quote_quantity"),
            F.col("trade.first_trade_id"),
            F.col("trade.last_trade_id"),
            F.col("trade.trade_time"),
            (F.col("trade.trade_time") / 1000.0).cast(TimestampType()).alias("trade_time_dt"),
            F.coalesce(F.col("trade.is_buyer_maker"), F.lit(False)).alias("is_buyer_maker"),
            F.coalesce(F.col("trade.source"), F.col("trade.data_source"), F.lit("realtime")).alias("source"),
            F.current_timestamp().alias("processed_at"),
            F.to_date((F.col("trade.trade_time") / 1000.0).cast(TimestampType())).alias("trade_date"),
        )

        df_watermarked = df_valid.withWatermark("trade_time_dt", "10 minutes")

        def write_trades_micro_batch(batch_df, batch_id):
            count = batch_df.count()
            if count == 0:
                return
            t0 = time.time()
            deduped = batch_df.dropDuplicates(["symbol", "trade_type", "trade_id"])
            deduped_count = deduped.count()

            (
                deduped.write
                .mode("append")
                .format("parquet")
                .partitionBy("symbol", "trade_date")
                .save(hdfs_sink)
            )

            pg_written = 0
            if args.enable_postgres and deduped_count > 0:
                pg_url = f"jdbc:postgresql://{args.postgres_host}:{args.postgres_port}/{args.postgres_db}"
                pg_table = "fact_market_trades"
                pg_batch = deduped.select(
                    "trade_type",
                    "trade_id",
                    "raw_trade_id",
                    "aggregate_trade_id",
                    "symbol",
                    "price",
                    "quantity",
                    "quote_quantity",
                    F.col("trade_time_dt").alias("trade_time"),
                    "is_buyer_maker",
                    "processed_at",
                )
                time_bounds = pg_batch.agg(
                    F.min("trade_time").alias("min_t"),
                    F.max("trade_time").alias("max_t"),
                ).first()
                min_t_str = time_bounds["min_t"].strftime("%Y-%m-%d %H:%M:%S.%f")
                max_t_str = time_bounds["max_t"].strftime("%Y-%m-%d %H:%M:%S.%f")
                bounded_query = (
                    f"(SELECT symbol, trade_type, trade_id FROM {pg_table} "
                    f"WHERE trade_time >= TIMESTAMP '{min_t_str}' "
                    f"AND trade_time <= TIMESTAMP '{max_t_str}') AS existing_keys"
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
                df_to_insert = pg_batch.join(existing_keys_df, on=["symbol", "trade_type", "trade_id"], how="left_anti")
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
            logger.info("[Trades Batch #%d in %.2fs] Input: %d | Deduped & HDFS: %d | PostgreSQL: %d",
                        batch_id, elapsed, count, deduped_count, pg_written)

        writer = (
            df_watermarked.writeStream
            .foreachBatch(write_trades_micro_batch)
            .option("checkpointLocation", checkpoint_dir)
        )

        if args.smoke_test:
            logger.info("Executing Trades Stream in bounded SMOKE TEST mode...")
            q = writer.trigger(availableNow=True).start()
            q.awaitTermination()
        else:
            logger.info("Starting continuous Trades Stream (trigger: %s)...", args.trigger_interval)
            q = writer.trigger(processingTime=args.trigger_interval).start()
            if args.timeout_seconds:
                q.awaitTermination(timeout=args.timeout_seconds)
                q.stop()
            else:
                q.awaitTermination()

    finally:
        spark.stop()
        logger.info("Spark Trades streaming session closed.")


def parse_args():
    parser = argparse.ArgumentParser(description="Spark Structured Streaming Market Trades")
    parser.add_argument("--app-name", default="CryptoTradesStreamingJob")
    parser.add_argument("--spark-master", default=None)
    parser.add_argument("--kafka-bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    parser.add_argument("--kafka-topic", default=os.environ.get("KAFKA_TOPIC_TRADES", "market_trades"))
    parser.add_argument("--starting-offsets", default=os.environ.get("STREAMING_STARTING_OFFSETS", "latest"))
    parser.add_argument("--hdfs-namenode", default=os.environ.get("HDFS_NAMENODE", "hdfs://namenode:9000"))
    parser.add_argument("--hdfs-output-path", default="/data/crypto/streaming/trades")
    parser.add_argument("--hdfs-checkpoint-path", default="/data/crypto/checkpoints/streaming_trades")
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
    run_trades_pipeline(args)
