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
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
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
logger = logging.getLogger("spark_trades_streaming")

TRADE_SPARK_SCHEMA = StructType([
    StructField("symbol", StringType(), True),
    StructField("source", StringType(), True),
    StructField("data_source", StringType(), True),
    StructField("received_at", StringType(), True),
    StructField("ingested_at", StringType(), True),
    StructField("aggregate_trade_id", LongType(), True),
    StructField("price", DoubleType(), True),
    StructField("quantity", DoubleType(), True),
    StructField("first_trade_id", LongType(), True),
    StructField("last_trade_id", LongType(), True),
    StructField("trade_time", LongType(), True),
    StructField("is_buyer_maker", BooleanType(), True),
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

        is_valid = (
            F.col("trade.symbol").isNotNull()
            & (F.length(F.trim(F.col("trade.symbol"))) > 0)
            & F.col("trade.aggregate_trade_id").isNotNull()
            & F.col("trade.price").isNotNull()
            & (F.col("trade.price") > 0)
            & F.col("trade.quantity").isNotNull()
            & (F.col("trade.quantity") > 0)
            & F.col("trade.trade_time").isNotNull()
            & (F.col("trade.trade_time") > 0)
        )

        df_valid = df_parsed.filter(is_valid).select(
            F.upper(F.trim(F.col("trade.symbol"))).alias("symbol"),
            F.col("trade.aggregate_trade_id"),
            F.col("trade.price"),
            F.col("trade.quantity"),
            (F.col("trade.price") * F.col("trade.quantity")).alias("quote_quantity"),
            F.col("trade.first_trade_id"),
            F.col("trade.last_trade_id"),
            F.col("trade.trade_time"),
            (F.col("trade.trade_time") / 1000.0).cast(TimestampType()).alias("trade_time_dt"),
            F.col("trade.is_buyer_maker"),
            F.coalesce(F.col("trade.source"), F.lit("realtime")).alias("source"),
            F.current_timestamp().alias("processed_at"),
            F.to_date((F.col("trade.trade_time") / 1000.0).cast(TimestampType())).alias("trade_date"),
        )

        df_watermarked = df_valid.withWatermark("trade_time_dt", "10 minutes")

        def write_trades_micro_batch(batch_df, batch_id):
            count = batch_df.count()
            if count == 0:
                return
            t0 = time.time()
            deduped = batch_df.dropDuplicates(["symbol", "aggregate_trade_id"])
            deduped_count = deduped.count()

            (
                deduped.write
                .mode("append")
                .format("parquet")
                .partitionBy("symbol", "trade_date")
                .save(hdfs_sink)
            )
            elapsed = time.time() - t0
            logger.info("[Trades Batch #%d in %.2fs] Input: %d | Deduped & Written: %d to %s",
                        batch_id, elapsed, count, deduped_count, hdfs_sink)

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
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run_trades_pipeline(args)
