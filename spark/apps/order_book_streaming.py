"""
==============================================================================
spark/apps/order_book_streaming.py
Apache Spark Structured Streaming Pipeline for Binance Order Book Depth Events.

Responsibilities:
1. Consume real-time depth events from Kafka topic 'order_book_events'.
2. Handle 2-dimensional nested arrays for bids and asks.
3. Validate and derive top-of-book market metrics (best bid/ask, spread, mid price).
4. Append structured Snappy Parquet partitions to HDFS: /data/crypto/streaming/order_book.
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

from spark_schemas import ORDER_BOOK_SPARK_SCHEMA

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
logger = logging.getLogger("spark_order_book_streaming")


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


def run_order_book_pipeline(args: argparse.Namespace) -> None:
    logger.info("Initializing Spark Order Book Streaming: %s", args.app_name)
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
            F.from_json(F.col("value").cast("string"), ORDER_BOOK_SPARK_SCHEMA).alias("book"),
            F.col("timestamp").alias("kafka_timestamp"),
        )

        is_valid = (
            F.col("book.symbol").isNotNull()
            & (F.length(F.trim(F.col("book.symbol"))) > 0)
            & F.col("book.last_update_id").isNotNull()
            & (F.col("book.last_update_id") > 0)
            & (F.size(F.col("book.bids")) > 0)
            & (F.size(F.col("book.asks")) > 0)
        )

        df_valid = df_parsed.filter(is_valid).select(
            F.upper(F.trim(F.col("book.symbol"))).alias("symbol"),
            F.col("book.last_update_id"),
            F.col("book.levels"),
            # Top-of-book extraction: [0][0] = price, [0][1] = qty
            F.col("book.bids")[0][0].alias("best_bid_price"),
            F.col("book.bids")[0][1].alias("best_bid_qty"),
            F.col("book.asks")[0][0].alias("best_ask_price"),
            F.col("book.asks")[0][1].alias("best_ask_qty"),
            (F.col("book.asks")[0][0] - F.col("book.bids")[0][0]).alias("bid_ask_spread"),
            ((F.col("book.asks")[0][0] + F.col("book.bids")[0][0]) / 2.0).alias("mid_price"),
            F.col("book.bids"),
            F.col("book.asks"),
            F.coalesce(F.col("book.source"), F.col("book.data_source"), F.lit("realtime")).alias("source"),
            F.coalesce(F.col("kafka_timestamp"), F.current_timestamp()).alias("event_time_dt"),
            F.current_timestamp().alias("processed_at"),
            F.to_date(F.coalesce(F.col("kafka_timestamp"), F.current_timestamp())).alias("event_date"),
        )

        df_watermarked = df_valid.withWatermark("event_time_dt", "10 minutes")

        def write_order_book_micro_batch(batch_df, batch_id):
            count = batch_df.count()
            if count == 0:
                return
            t0 = time.time()
            deduped = batch_df.dropDuplicates(["symbol", "last_update_id"])
            deduped_count = deduped.count()

            (
                deduped.write
                .mode("append")
                .format("parquet")
                .partitionBy("symbol", "event_date")
                .save(hdfs_sink)
            )

            pg_written = 0
            if args.enable_postgres and deduped_count > 0:
                pg_url = f"jdbc:postgresql://{args.postgres_host}:{args.postgres_port}/{args.postgres_db}"
                pg_table = "fact_order_book_snapshots"
                pg_batch = deduped.select(
                    "symbol",
                    "last_update_id",
                    "levels",
                    "best_bid_price",
                    "best_bid_qty",
                    "best_ask_price",
                    "best_ask_qty",
                    "bid_ask_spread",
                    "mid_price",
                    F.col("event_time_dt").alias("event_time"),
                    "processed_at",
                )
                time_bounds = pg_batch.agg(
                    F.min("event_time").alias("min_t"),
                    F.max("event_time").alias("max_t"),
                ).first()
                min_t_str = time_bounds["min_t"].strftime("%Y-%m-%d %H:%M:%S.%f")
                max_t_str = time_bounds["max_t"].strftime("%Y-%m-%d %H:%M:%S.%f")
                bounded_query = (
                    f"(SELECT symbol, last_update_id FROM {pg_table} "
                    f"WHERE event_time >= TIMESTAMP '{min_t_str}' "
                    f"AND event_time <= TIMESTAMP '{max_t_str}') AS existing_keys"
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
                df_to_insert = pg_batch.join(existing_keys_df, on=["symbol", "last_update_id"], how="left_anti")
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
            logger.info("[OrderBook Batch #%d in %.2fs] Input: %d | Deduped & HDFS: %d | PostgreSQL: %d",
                        batch_id, elapsed, count, deduped_count, pg_written)

        writer = (
            df_watermarked.writeStream
            .foreachBatch(write_order_book_micro_batch)
            .option("checkpointLocation", checkpoint_dir)
        )

        if args.smoke_test:
            logger.info("Executing Order Book Stream in bounded SMOKE TEST mode...")
            q = writer.trigger(availableNow=True).start()
            q.awaitTermination()
        else:
            logger.info("Starting continuous Order Book Stream (trigger: %s)...", args.trigger_interval)
            q = writer.trigger(processingTime=args.trigger_interval).start()
            if args.timeout_seconds:
                q.awaitTermination(timeout=args.timeout_seconds)
                q.stop()
            else:
                q.awaitTermination()

    finally:
        spark.stop()
        logger.info("Spark Order Book streaming session closed.")


def parse_args():
    parser = argparse.ArgumentParser(description="Spark Structured Streaming Order Book Depth")
    parser.add_argument("--app-name", default="CryptoOrderBookStreamingJob")
    parser.add_argument("--spark-master", default=None)
    parser.add_argument("--kafka-bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    parser.add_argument("--kafka-topic", default=os.environ.get("KAFKA_TOPIC_ORDER_BOOK", "order_book_events"))
    parser.add_argument("--starting-offsets", default=os.environ.get("STREAMING_STARTING_OFFSETS", "latest"))
    parser.add_argument("--hdfs-namenode", default=os.environ.get("HDFS_NAMENODE", "hdfs://namenode:9000"))
    parser.add_argument("--hdfs-output-path", default="/data/crypto/streaming/order_book")
    parser.add_argument("--hdfs-checkpoint-path", default="/data/crypto/checkpoints/streaming_order_book")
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
    run_order_book_pipeline(args)
