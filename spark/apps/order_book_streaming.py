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
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
logger = logging.getLogger("spark_order_book_streaming")

ORDER_BOOK_SPARK_SCHEMA = StructType([
    StructField("symbol", StringType(), True),
    StructField("source", StringType(), True),
    StructField("data_source", StringType(), True),
    StructField("received_at", StringType(), True),
    StructField("ingested_at", StringType(), True),
    StructField("last_update_id", LongType(), True),
    StructField("levels", IntegerType(), True),
    StructField("bids", ArrayType(ArrayType(DoubleType())), True),
    StructField("asks", ArrayType(ArrayType(DoubleType())), True),
])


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
            elapsed = time.time() - t0
            logger.info("[OrderBook Batch #%d in %.2fs] Input: %d | Deduped & Written: %d to %s",
                        batch_id, elapsed, count, deduped_count, hdfs_sink)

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
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run_order_book_pipeline(args)
