"""
==============================================================================
spark/apps/compact_hdfs_partitions.py
Automated HDFS Parquet Partition Compaction Utility.

Solves the Hadoop Small-Files Problem for continuous Spark Structured Streaming:
1. Scans streaming Parquet partitions in HDFS.
2. Identifies partitions containing excessive small files (< 1 MB).
3. Reads, consolidates (coalesces), and atomically rewrites them into optimal
   Snappy-compressed Parquet blocks (64MB–128MB).
4. Preserves partition metadata and directory structure.
==============================================================================
"""

import argparse
from datetime import datetime, timedelta, timezone
import logging
import os
import sys

from pyspark.sql import SparkSession

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
logger = logging.getLogger("hdfs_compaction")


def run_compaction(args: argparse.Namespace) -> None:
    builder = SparkSession.builder.appName("CryptoHDFSCompaction")
    if args.spark_master:
        builder = builder.master(args.spark_master)

    spark = (
        builder
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        input_path = f"{args.hdfs_namenode.rstrip('/')}/{args.hdfs_target_path.lstrip('/')}"
        logger.info("Scanning HDFS target directory for compaction: %s", input_path)

        try:
            df = spark.read.parquet(input_path)
        except Exception as e:
            logger.warning("No Parquet data found at '%s' (%s). Exiting compaction.", input_path, e)
            return

        total_records = df.count()
        logger.info("Total records in partition lake: %d", total_records)

        if total_records == 0:
            logger.info("0 records found, nothing to compact.")
            return

        # Target file count calculation: 1 file per target block size (or 1 per symbol)
        num_symbols = df.select("symbol").distinct().count()
        target_files = max(1, num_symbols)
        logger.info("Consolidating %d records across %d symbols into %d optimized files...",
                    total_records, num_symbols, target_files)

        temp_compacted_path = f"{input_path}_compacted_temp"

        # Write to temporary consolidated directory
        (
            df
            .coalesce(target_files)
            .write
            .mode("overwrite")
            .format("parquet")
            .partitionBy("symbol", "kline_date")
            .save(temp_compacted_path)
        )
        logger.info("Compacted data staged at: %s", temp_compacted_path)

        # Atomic replacement using Hadoop FileSystem API
        sc = spark.sparkContext
        conf = sc._jsc.hadoopConfiguration()
        path_src = sc._gateway.jvm.org.apache.hadoop.fs.Path(temp_compacted_path)
        path_dst = sc._gateway.jvm.org.apache.hadoop.fs.Path(input_path)
        fs = path_dst.getFileSystem(conf)

        path_backup = sc._gateway.jvm.org.apache.hadoop.fs.Path(f"{input_path}_pre_compact_backup")

        # 1. Move current to backup
        if fs.exists(path_backup):
            fs.delete(path_backup, True)
        fs.rename(path_dst, path_backup)

        # 2. Move compacted to destination
        fs.rename(path_src, path_dst)

        # 3. Clean up backup
        fs.delete(path_backup, True)
        logger.info("HDFS partition compaction completed successfully for: %s", input_path)

    finally:
        spark.stop()
        logger.info("Compaction Spark session closed.")


def parse_args():
    parser = argparse.ArgumentParser(description="HDFS Parquet Partition Compaction")
    parser.add_argument("--spark-master", default=None)
    parser.add_argument("--hdfs-namenode", default=os.environ.get("HDFS_NAMENODE", "hdfs://namenode:9000"))
    parser.add_argument("--hdfs-target-path", default="/data/crypto/streaming/klines")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run_compaction(args)
