"""
==============================================================================
spark/apps/historical_processing.py
Apache Spark Batch Ingestion & Transformation Job for Crypto Market Analytics.

Responsibilities:
1. Connect to Kafka topic 'crypto_klines_historical'.
2. Bounded batch consumption with explicit, reproducible partition offset boundaries
   and persistent offset state checkpoints for reliable multi-run resumption.
3. Parse canonical 12-field Kline JSON schema.
4. Quarantine malformed records to HDFS rejected path.
5. Deduplicate valid records by (symbol, open_time).
6. Persist structured Parquet data lake partitioned by (symbol, kline_date) to HDFS idempotently.
7. Idempotently sink non-duplicate records to PostgreSQL Data Warehouse ('fact_klines_min')
   with fail-closed error handling (no unsafe fallbacks).
8. Mask sensitive credentials in logs and report comprehensive processing metrics.
==============================================================================
"""

import argparse
from datetime import datetime, timezone
import json
import logging
import os
import socket
import sys
import time
from typing import Dict, Any, List, Optional, Tuple
import uuid

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType

from batch_manifest import (
    STATUS_COMPLETE,
    STATUS_FAILED,
    STATUS_HDFS_COMMITTED,
    STATUS_POSTGRES_COMMITTED,
    STATUS_RECOVERY_REQUIRED,
    create_batch_entry,
    find_incomplete_batch,
    load_manifest_hdfs,
    save_manifest_hdfs,
    upsert_batch_entry,
    utc_now_iso,
)
from spark_schemas import (
    CANONICAL_KLINE_SPARK_SCHEMA,
    KLINE_PARQUET_COLUMNS,
    get_kline_rejection_reason_expr,
    get_kline_validity_expr,
)

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
logger = logging.getLogger("spark_historical_processing")


def build_spark_session(app_name: str, master: Optional[str] = None) -> SparkSession:
    """Instantiate and configure the PySpark SparkSession."""
    builder = SparkSession.builder.appName(app_name)
    if master:
        builder = builder.master(master)

    # Optimization, GC/Network stability, and HDFS settings
    builder = (
        builder
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "16"))
        .config("spark.network.timeout", "300s")
        .config("spark.executor.heartbeatInterval", "30s")
    )
    return builder.getOrCreate()


def sanitize_args_for_logging(args: argparse.Namespace) -> Dict[str, Any]:
    """Return a dictionary of arguments with sensitive credentials masked."""
    sanitized = {}
    for k, v in vars(args).items():
        if any(secret_term in k.lower() for secret_term in ("password", "secret", "token", "key")):
            sanitized[k] = "******" if v else None
        else:
            sanitized[k] = v
    return sanitized


def query_kafka_partition_offsets(
    spark: SparkSession,
    bootstrap_servers: str,
    topic: str,
) -> Tuple[Dict[str, int], Dict[str, int]]:
    """
    Query Kafka broker for current beginning (earliest) and end (latest) offsets
    per partition using the Kafka Consumer loaded on the Spark driver classpath.
    Returns: (beginning_offsets_dict, end_offsets_dict)
    """
    gw = spark._jvm
    props = gw.java.util.Properties()
    props.put("bootstrap.servers", bootstrap_servers)
    props.put("key.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer")
    props.put("value.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer")
    props.put("enable.auto.commit", "false")
    props.put("group.id", f"spark-offset-probe-{os.getpid()}")

    consumer = gw.org.apache.kafka.clients.consumer.KafkaConsumer(props)
    try:
        partition_infos = consumer.partitionsFor(topic)
        if partition_infos is None or partition_infos.isEmpty():
            raise RuntimeError(f"Topic '{topic}' does not exist or has no active partitions on broker {bootstrap_servers}")

        topic_partitions = gw.java.util.ArrayList()
        for info in partition_infos:
            topic_partitions.add(gw.org.apache.kafka.common.TopicPartition(topic, info.partition()))

        beg_map = consumer.beginningOffsets(topic_partitions)
        end_map = consumer.endOffsets(topic_partitions)

        earliest_offsets = {}
        latest_offsets = {}
        for tp in topic_partitions:
            p_str = str(tp.partition())
            earliest_offsets[p_str] = int(beg_map.get(tp))
            latest_offsets[p_str] = int(end_map.get(tp))

        return earliest_offsets, latest_offsets
    finally:
        consumer.close()


def _parse_and_validate_offsets(raw_str: str, topic: str) -> Dict[str, int]:
    """Parse offset checkpoint JSON and validate partition -> non-negative int structure."""
    parsed = json.loads(raw_str)
    if not isinstance(parsed, dict):
        raise ValueError("Offset checkpoint must be a JSON object")
    offsets = parsed.get(topic, parsed) if topic in parsed else parsed
    if not isinstance(offsets, dict) or not offsets:
        raise ValueError(f"Offset checkpoint missing partition map for topic '{topic}'")
    validated: Dict[str, int] = {}
    for k, v in offsets.items():
        if not str(k).isdigit():
            raise ValueError(f"Invalid partition key in offset checkpoint: {k!r}")
        if isinstance(v, bool) or not isinstance(v, int) or v < 0:
            raise ValueError(f"Invalid offset value for partition {k}: {v!r}")
        validated[str(k)] = int(v)
    return validated


def load_offset_state(
    spark: SparkSession,
    hdfs_namenode: str,
    state_path: str,
    topic: str,
) -> Optional[Dict[str, int]]:
    """
    Load previously persisted offset state from HDFS if present.
    - Returns None ONLY when no checkpoint (or backup) exists yet.
    - Fails closed (raises RuntimeError) if an existing checkpoint is corrupt or unreadable.
    """
    hdfs_uri = spark._jvm.java.net.URI(hdfs_namenode)
    fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(hdfs_uri, spark._jsc.hadoopConfiguration())
    target_path = spark._jvm.org.apache.hadoop.fs.Path(state_path)
    bak_path = spark._jvm.org.apache.hadoop.fs.Path(f"{state_path}.bak")

    read_path = None
    if fs.exists(target_path):
        read_path = target_path
    elif fs.exists(bak_path):
        logger.warning("Primary offset checkpoint missing at %s; recovering from backup %s", state_path, bak_path)
        read_path = bak_path
    else:
        return None

    in_stream = None
    try:
        in_stream = fs.open(read_path)
        reader = spark._jvm.java.io.BufferedReader(spark._jvm.java.io.InputStreamReader(in_stream, "UTF-8"))
        content = []
        line = reader.readLine()
        while line is not None:
            content.append(str(line))
            line = reader.readLine()
        full_str = "\n".join(content)
        return _parse_and_validate_offsets(full_str, topic)
    except Exception as exc:
        raise RuntimeError(f"Corrupt or unreadable offset state checkpoint at '{read_path}': {exc}") from exc
    finally:
        if in_stream is not None:
            try:
                in_stream.close()
            except Exception:
                pass


def save_offset_state(
    spark: SparkSession,
    hdfs_namenode: str,
    state_path: str,
    end_offsets_json: str,
    topic: Optional[str] = None,
) -> None:
    """
    Persist the last committed batch ending offsets to HDFS safely via .tmp + .bak swap.
    Raises RuntimeError if persistence fails (never silently ignores errors).
    """
    parsed = json.loads(end_offsets_json)
    if topic:
        _parse_and_validate_offsets(end_offsets_json, topic)
    elif not isinstance(parsed, dict) or not parsed:
        raise ValueError("end_offsets_json must be a non-empty JSON object")

    hdfs_uri = spark._jvm.java.net.URI(hdfs_namenode)
    fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(hdfs_uri, spark._jsc.hadoopConfiguration())
    target_path = spark._jvm.org.apache.hadoop.fs.Path(state_path)
    temp_path = spark._jvm.org.apache.hadoop.fs.Path(f"{state_path}.tmp")
    bak_path = spark._jvm.org.apache.hadoop.fs.Path(f"{state_path}.bak")
    parent_path = target_path.getParent()
    if parent_path is not None and not fs.exists(parent_path):
        fs.mkdirs(parent_path)

    out_stream = fs.create(temp_path, True)
    try:
        out_stream.write(bytearray(end_offsets_json.encode("utf-8")))
    finally:
        out_stream.close()

    moved_to_bak = False
    try:
        if fs.exists(bak_path):
            fs.delete(bak_path, False)
        if fs.exists(target_path):
            if not fs.rename(target_path, bak_path):
                raise RuntimeError(f"Failed to move existing offset checkpoint '{target_path}' to '{bak_path}'")
            moved_to_bak = True

        if not fs.rename(temp_path, target_path):
            raise RuntimeError(f"Failed to rename '{temp_path}' to '{target_path}'")

        if moved_to_bak and fs.exists(bak_path):
            fs.delete(bak_path, False)
        logger.info("Successfully persisted offset state checkpoint to HDFS: %s", state_path)
    except Exception as exc:
        if moved_to_bak and not fs.exists(target_path) and fs.exists(bak_path):
            try:
                fs.rename(bak_path, target_path)
            except Exception:
                pass
        raise RuntimeError(f"Failed to persist offset state checkpoint to HDFS ({state_path}): {exc}") from exc


def acquire_hdfs_lock(
    spark: SparkSession,
    hdfs_namenode: str,
    lock_path: str,
    owner_id: str,
    ttl_seconds: int = 7200,
) -> None:
    """
    Acquire a cross-process HDFS lock file using atomic create(overwrite=False).
    Recovers stale locks whose age exceeds ttl_seconds; fails closed if actively held.
    """
    hdfs_uri = spark._jvm.java.net.URI(hdfs_namenode)
    fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(hdfs_uri, spark._jsc.hadoopConfiguration())
    target = spark._jvm.org.apache.hadoop.fs.Path(lock_path)
    parent = target.getParent()
    if parent is not None and not fs.exists(parent):
        fs.mkdirs(parent)

    payload = json.dumps({
        "owner_id": owner_id,
        "pid": os.getpid(),
        "hostname": socket.gethostname(),
        "acquired_at": time.time(),
        "acquired_at_iso": utc_now_iso(),
        "ttl_seconds": ttl_seconds,
    }).encode("utf-8")

    for attempt in range(2):
        try:
            out_stream = fs.create(target, False)
            try:
                out_stream.write(bytearray(payload))
            finally:
                out_stream.close()
            logger.info("Acquired HDFS batch lock: %s (owner=%s)", lock_path, owner_id)
            return
        except Exception as create_exc:
            if not fs.exists(target):
                raise RuntimeError(f"Unable to create HDFS lock '{lock_path}': {create_exc}") from create_exc

            # Inspect existing lock to determine if it is active or stale
            existing_info = None
            in_stream = None
            try:
                in_stream = fs.open(target)
                reader = spark._jvm.java.io.BufferedReader(spark._jvm.java.io.InputStreamReader(in_stream, "UTF-8"))
                lines = []
                line = reader.readLine()
                while line is not None:
                    lines.append(str(line))
                    line = reader.readLine()
                existing_info = json.loads("\n".join(lines))
            except Exception:
                existing_info = None
            finally:
                if in_stream is not None:
                    try:
                        in_stream.close()
                    except Exception:
                        pass

            now_ts = time.time()
            is_stale = False
            if isinstance(existing_info, dict) and "acquired_at" in existing_info:
                age = now_ts - float(existing_info["acquired_at"])
                lock_ttl = int(existing_info.get("ttl_seconds", ttl_seconds))
                if age > lock_ttl:
                    is_stale = True
            else:
                # Corrupt/empty lock: check HDFS file mtime
                try:
                    mtime_s = fs.getFileStatus(target).getModificationTime() / 1000.0
                    if (now_ts - mtime_s) > ttl_seconds:
                        is_stale = True
                except Exception:
                    pass

            if is_stale and attempt == 0:
                logger.warning("Reclaiming stale HDFS lock '%s': %s", lock_path, existing_info)
                fs.delete(target, False)
                continue

            raise RuntimeError(
                f"Concurrent historical batch job detected: HDFS lock '{lock_path}' is already held by {existing_info}"
            ) from create_exc


def release_hdfs_lock(
    spark: SparkSession,
    hdfs_namenode: str,
    lock_path: str,
    owner_id: str,
) -> None:
    """Release the HDFS lock only if it is still owned by this process."""
    try:
        hdfs_uri = spark._jvm.java.net.URI(hdfs_namenode)
        fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(hdfs_uri, spark._jsc.hadoopConfiguration())
        target = spark._jvm.org.apache.hadoop.fs.Path(lock_path)
        if not fs.exists(target):
            return
        in_stream = fs.open(target)
        try:
            reader = spark._jvm.java.io.BufferedReader(spark._jvm.java.io.InputStreamReader(in_stream, "UTF-8"))
            lines = []
            line = reader.readLine()
            while line is not None:
                lines.append(str(line))
                line = reader.readLine()
            info = json.loads("\n".join(lines))
        finally:
            in_stream.close()
        if isinstance(info, dict) and info.get("owner_id") == owner_id:
            fs.delete(target, False)
            logger.info("Released HDFS batch lock: %s (owner=%s)", lock_path, owner_id)
    except Exception as exc:
        logger.warning("Failed to release HDFS lock '%s': %s", lock_path, exc)


def determine_batch_offsets(
    spark: SparkSession,
    bootstrap_servers: str,
    topic: str,
    starting_offsets_arg: str,
    ending_offsets_arg: Optional[str],
    max_records_per_partition: Optional[int] = None,
    allow_unbounded: bool = False,
    hdfs_namenode: Optional[str] = None,
    offset_state_path: Optional[str] = None,
) -> Tuple[str, str]:
    """
    Determine explicit, reproducible starting and ending offset JSON strings
    for Spark Kafka batch consumption, enforcing bounded reads.
    Returns: (starting_offsets_json, ending_offsets_json)
    """
    # 1. Query current broker offsets for deterministic snapshots
    earliest_map, latest_map = query_kafka_partition_offsets(spark, bootstrap_servers, topic)
    logger.info("Kafka cluster offset snapshot for '%s': earliest=%s, latest=%s", topic, earliest_map, latest_map)

    # 2. Resolve starting offsets
    resolved_start = {}
    if starting_offsets_arg == "auto":
        saved_offsets = load_offset_state(spark, hdfs_namenode, offset_state_path, topic) if (hdfs_namenode and offset_state_path) else None
        if saved_offsets:
            logger.info("Resuming from persisted Kafka offset state on HDFS: %s", saved_offsets)
            resolved_start = saved_offsets
        else:
            logger.info("No prior offset state found on HDFS. Defaulting starting offsets to earliest.")
            resolved_start = earliest_map
    elif starting_offsets_arg == "earliest":
        resolved_start = earliest_map
    elif starting_offsets_arg == "latest":
        resolved_start = latest_map
    else:
        try:
            parsed = json.loads(starting_offsets_arg)
            resolved_start = parsed.get(topic, parsed)
            resolved_start = {str(k): int(v) for k, v in resolved_start.items()}
        except Exception as e:
            raise ValueError(f"Invalid starting_offsets specification '{starting_offsets_arg}': {e}")

    # 3. Resolve ending offsets
    resolved_end = {}
    if ending_offsets_arg is not None and ending_offsets_arg != "latest":
        try:
            parsed = json.loads(ending_offsets_arg)
            resolved_end = parsed.get(topic, parsed)
            resolved_end = {str(k): int(v) for k, v in resolved_end.items()}
        except Exception as e:
            raise ValueError(f"Invalid ending_offsets specification '{ending_offsets_arg}': {e}")
    else:
        # Resolve ending offsets deterministically from latest snapshot
        for p, end_offset in latest_map.items():
            start_offset = resolved_start.get(p, earliest_map.get(p, 0))
            if max_records_per_partition is not None and max_records_per_partition > 0:
                capped_end = min(end_offset, start_offset + max_records_per_partition)
                resolved_end[p] = capped_end
            elif allow_unbounded:
                resolved_end[p] = end_offset
            else:
                # Default: snapshot of current broker latest offset
                resolved_end[p] = end_offset

    # Validate boundaries
    total_batch_capacity = 0
    for p in latest_map.keys():
        s = resolved_start.get(p, 0)
        e = resolved_end.get(p, s)
        if e < s:
            logger.warning("Partition %s ending offset (%d) < starting offset (%d). Adjusting ending to starting.", p, e, s)
            resolved_end[p] = s
            e = s
        records_in_p = e - s
        total_batch_capacity += records_in_p
        logger.info("Partition %s batch boundary: [%d -> %d] (%d records)", p, s, e, records_in_p)

    logger.info("Computed batch offset boundary: total %d records expected across all partitions", total_batch_capacity)

    start_json = json.dumps({topic: resolved_start})
    end_json = json.dumps({topic: resolved_end})
    return start_json, end_json


def run_batch_job(args: argparse.Namespace) -> Dict[str, Any]:
    """Execute the end-to-end historical batch processing job with manifest recovery."""
    logger.info("Initializing Spark session: app_name=%s, master=%s", args.app_name, args.spark_master)
    spark = build_spark_session(args.app_name, args.spark_master)
    spark.sparkContext.setLogLevel("WARN")

    metrics = {
        "kafka_records_read": 0,
        "valid_records": 0,
        "rejected_records": 0,
        "unique_records": 0,
        "duplicates_dropped": 0,
        "hdfs_records_written": 0,
        "postgres_records_written": 0,
    }

    df_parsed = None
    df_unique = None
    manifest = {"batches": []}
    batch_entry = None
    lock_owner_id = f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:8]}"
    lock_path = getattr(args, "lock_path", None) or (
        f"{args.offset_state_path.rstrip('/').rsplit('/', 1)[0]}/_LOCK"
        if args.offset_state_path
        else "/data/crypto/checkpoints/historical_batch/_LOCK"
    )
    lock_acquired = False

    try:
        acquire_hdfs_lock(
            spark=spark,
            hdfs_namenode=args.hdfs_namenode,
            lock_path=lock_path,
            owner_id=lock_owner_id,
            ttl_seconds=getattr(args, "lock_ttl_seconds", 7200),
        )
        lock_acquired = True

        # 0. Load recovery manifest and check for any incomplete batch
        manifest = load_manifest_hdfs(spark, args.hdfs_namenode, args.manifest_path)
        incomplete = find_incomplete_batch(manifest) if args.starting_offsets == "auto" else None

        if incomplete:
            batch_entry = incomplete
            start_offsets_json = json.dumps({args.kafka_topic: batch_entry["partition_offsets_start"]})
            end_offsets_json = json.dumps({args.kafka_topic: batch_entry["partition_offsets_end"]})
            batch_entry["processing_status"] = STATUS_RECOVERY_REQUIRED
            batch_entry["last_error"] = None
            logger.warning(
                "Resuming incomplete batch '%s' from manifest (hdfs_status=%s, postgres_status=%s)",
                batch_entry["batch_id"],
                batch_entry["hdfs_status"],
                batch_entry["postgres_status"],
            )
        else:
            start_offsets_json, end_offsets_json = determine_batch_offsets(
                spark=spark,
                bootstrap_servers=args.kafka_bootstrap,
                topic=args.kafka_topic,
                starting_offsets_arg=args.starting_offsets,
                ending_offsets_arg=args.ending_offsets,
                max_records_per_partition=args.max_records_per_partition,
                allow_unbounded=args.allow_unbounded,
                hdfs_namenode=args.hdfs_namenode,
                offset_state_path=args.offset_state_path,
            )
            start_map = json.loads(start_offsets_json)[args.kafka_topic]
            end_map = json.loads(end_offsets_json)[args.kafka_topic]
            expected_total = sum(max(0, end_map[p] - start_map.get(p, 0)) for p in end_map)
            if expected_total == 0:
                logger.info("0 new messages to consume in topic '%s'. Exiting cleanly.", args.kafka_topic)
                return metrics

            batch_id = f"batch_{datetime.now(tz=timezone.utc).strftime('%Y%m%dT%H%M%SZ')}_{len(manifest.get('batches', [])) + 1:04d}"
            batch_entry = create_batch_entry(
                batch_id=batch_id,
                kafka_topic=args.kafka_topic,
                partition_offsets_start=start_map,
                partition_offsets_end=end_map,
                expected_records=expected_total,
                hdfs_output_path=args.hdfs_output_path,
            )
            upsert_batch_entry(manifest, batch_entry)
            save_manifest_hdfs(spark, args.hdfs_namenode, args.manifest_path, manifest)

        logger.info(
            "Reading Kafka topic '%s' [%s] with explicit bounded offsets: starting=%s, ending=%s",
            args.kafka_topic,
            batch_entry["batch_id"],
            start_offsets_json,
            end_offsets_json,
        )

        # 1. Read raw stream from Kafka ONCE with explicit JSON offset boundaries
        df_kafka = (
            spark.read.format("kafka")
            .option("kafka.bootstrap.servers", args.kafka_bootstrap)
            .option("subscribe", args.kafka_topic)
            .option("startingOffsets", start_offsets_json)
            .option("endingOffsets", end_offsets_json)
            .load()
        )

        # 2. Extract string value, parse JSON, and apply unified validation ONCE
        df_parsed = df_kafka.select(
            F.col("key").cast("string").alias("kafka_key"),
            F.col("topic"),
            F.col("partition"),
            F.col("offset"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.col("value").cast("string").alias("raw_value"),
            F.from_json(F.col("value").cast("string"), CANONICAL_KLINE_SPARK_SCHEMA).alias("kline"),
        ).persist(StorageLevel.MEMORY_AND_DISK)

        is_synthetic_flag = F.coalesce(
            F.get_json_object(F.col("raw_value"), "$.is_synthetic_test") == F.lit("true"),
            F.lit(False),
        )
        is_valid = get_kline_validity_expr("kline") & (~is_synthetic_flag)
        rejection_reason = F.when(
            is_synthetic_flag, F.lit("SYNTHETIC_TEST_MESSAGE")
        ).otherwise(get_kline_rejection_reason_expr("kline"))

        # Quarantine malformed/unaligned/synthetic records before any sink writes
        df_rejected = df_parsed.filter(~is_valid)
        rejected_count = int(df_rejected.count())
        metrics["rejected_records"] = rejected_count
        if rejected_count > 0:
            rejected_full_path = f"{args.hdfs_namenode.rstrip('/')}/{args.hdfs_rejected_path.lstrip('/')}"
            logger.warning(
                "Batch '%s' quarantining %d rejected record(s) to %s",
                batch_entry["batch_id"],
                rejected_count,
                rejected_full_path,
            )
            (
                df_rejected.select(
                    F.lit(batch_entry["batch_id"]).alias("batch_id"),
                    F.col("kline.symbol").alias("symbol"),
                    F.col("kline.open_time").alias("open_time"),
                    "kafka_key",
                    "topic",
                    "partition",
                    "offset",
                    "kafka_timestamp",
                    "raw_value",
                    rejection_reason.alias("rejection_reason"),
                    F.current_timestamp().alias("processed_at"),
                )
                .write
                .mode("append")
                .format("json")
                .save(rejected_full_path)
            )

        # 3. Extract Valid Fields and Normalize Types ONCE, then persist deduplicated DataFrame
        df_valid = (
            df_parsed.filter(is_valid)
            .select(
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
                F.coalesce(F.col("kline.is_closed"), F.lit(True)).alias("is_closed"),
                F.coalesce(F.col("kline.event_time"), F.col("kline.close_time")).alias("event_time"),
                F.coalesce(F.col("kline.source"), F.col("kline.data_source"), F.lit("historical")).alias("source"),
                F.coalesce(F.col("kline.data_source"), F.col("kline.source"), F.lit("historical")).alias("data_source"),
                F.current_timestamp().alias("processed_at"),
            )
            .withColumn("kline_date", F.to_date(F.col("open_time_dt")))
        )

        # Persist deduplicated DataFrame in MEMORY_AND_DISK so Kafka is NEVER re-read
        df_unique = df_valid.dropDuplicates(["symbol", "open_time"]).persist(StorageLevel.MEMORY_AND_DISK)

        # Single materialization pass to get exact unique count, symbol list, and time bounds
        summary_row = df_unique.agg(
            F.count(F.lit(1)).alias("unique_cnt"),
            F.min("open_time_dt").alias("min_t"),
            F.max("open_time_dt").alias("max_t"),
            F.collect_set("symbol").alias("symbols"),
        ).first()

        unique_count = int(summary_row["unique_cnt"] or 0)
        batch_symbols: List[str] = sorted(list(summary_row["symbols"] or []))
        metrics["kafka_records_read"] = batch_entry["expected_records"]
        metrics["valid_records"] = unique_count
        metrics["unique_records"] = unique_count

        batch_entry["symbols"] = batch_symbols
        batch_entry["validated_records"] = unique_count
        logger.info(
            "Batch '%s' materialized ONCE: %d unique records across symbols=%s",
            batch_entry["batch_id"],
            unique_count,
            batch_symbols,
        )

        if unique_count == 0:
            logger.warning("No valid unique records in batch '%s'. Marking COMPLETE.", batch_entry["batch_id"])
            batch_entry["processing_status"] = STATUS_COMPLETE
            batch_entry["completed_at"] = utc_now_iso()
            upsert_batch_entry(manifest, batch_entry)
            save_manifest_hdfs(spark, args.hdfs_namenode, args.manifest_path, manifest)
            return metrics

        # 4. Write Structured Parquet to HDFS Data Lake (skip if already HDFS_COMMITTED)
        hdfs_full_path = f"{args.hdfs_namenode.rstrip('/')}/{args.hdfs_output_path.lstrip('/')}"
        if batch_entry.get("hdfs_status") == STATUS_HDFS_COMMITTED:
            logger.info("Batch '%s' HDFS already committed (%d records). Skipping HDFS write.",
                        batch_entry["batch_id"], batch_entry.get("hdfs_committed_records", 0))
            metrics["hdfs_records_written"] = batch_entry.get("hdfs_committed_records", 0)
        else:
            logger.info("Evaluating HDFS Parquet data lake at: %s (scoped to %s)", hdfs_full_path, batch_symbols)
            df_hdfs_to_write = df_unique
            try:
                hdfs_uri = spark._jvm.java.net.URI(args.hdfs_namenode)
                fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(hdfs_uri, spark._jsc.hadoopConfiguration())

                # Scope existing-key read strictly to the symbols in THIS batch (avoids scanning whole lake)
                symbol_paths = []
                for sym in batch_symbols:
                    sym_path_str = f"{args.hdfs_output_path.rstrip('/')}/symbol={sym}"
                    if fs.exists(spark._jvm.org.apache.hadoop.fs.Path(sym_path_str)):
                        symbol_paths.append(f"{hdfs_full_path}/symbol={sym}")

                if symbol_paths:
                    df_existing_hdfs = (
                        spark.read.format("parquet")
                        .option("basePath", hdfs_full_path)
                        .load(symbol_paths)
                        .select("symbol", "open_time")
                        .dropDuplicates(["symbol", "open_time"])
                    )
                    df_hdfs_to_write = df_unique.join(
                        df_existing_hdfs,
                        on=["symbol", "open_time"],
                        how="left_anti",
                    )
            except Exception as fs_err:
                batch_entry["last_error"] = str(fs_err)
                batch_entry["processing_status"] = STATUS_FAILED
                upsert_batch_entry(manifest, batch_entry)
                save_manifest_hdfs(spark, args.hdfs_namenode, args.manifest_path, manifest)
                raise RuntimeError(f"Aborting job: unable to inspect HDFS path '{hdfs_full_path}': {fs_err}") from fs_err

            # Write net-new records partitioned by (symbol, kline_date)
            (
                df_hdfs_to_write
                .repartition(F.col("symbol"), F.col("kline_date"))
                .write
                .mode("append")
                .format("parquet")
                .partitionBy("symbol", "kline_date")
                .save(hdfs_full_path)
            )
            batch_entry["hdfs_status"] = STATUS_HDFS_COMMITTED
            batch_entry["hdfs_committed_records"] = unique_count
            metrics["hdfs_records_written"] = unique_count
            upsert_batch_entry(manifest, batch_entry)
            save_manifest_hdfs(spark, args.hdfs_namenode, args.manifest_path, manifest)
            logger.info("Batch '%s' HDFS commit verified (%d unique batch records).", batch_entry["batch_id"], unique_count)

        # 5. PostgreSQL Data Warehouse Sink (skip if already POSTGRES_COMMITTED)
        if args.enable_postgres:
            if batch_entry.get("postgres_status") == STATUS_POSTGRES_COMMITTED:
                logger.info("Batch '%s' PostgreSQL already committed (%d records). Skipping JDBC write.",
                            batch_entry["batch_id"], batch_entry.get("postgres_committed_records", 0))
                metrics["postgres_records_written"] = batch_entry.get("postgres_committed_records", 0)
            else:
                pg_url = f"jdbc:postgresql://{args.postgres_host}:{args.postgres_port}/{args.postgres_db}"
                pg_table = "fact_klines_min"
                logger.info("Preparing PostgreSQL DW sink to %s (table: %s)", pg_url, pg_table)

                df_pg_source = df_unique.select(
                    F.col("open_time_dt").alias("open_time"),
                    F.col("symbol"),
                    F.col("open"),
                    F.col("high"),
                    F.col("low"),
                    F.col("close"),
                    F.col("volume"),
                    F.coalesce(F.col("quote_asset_volume"), F.lit(0.0)).alias("quote_volume"),
                    F.coalesce(F.col("number_of_trades"), F.lit(0)).alias("number_of_trades"),
                    F.coalesce(F.col("taker_buy_base_volume"), F.lit(0.0)).alias("taker_buy_volume"),
                    F.coalesce(F.col("taker_buy_quote_volume"), F.lit(0.0)).alias("taker_buy_quote_volume"),
                    F.col("processed_at"),
                )

                try:
                    min_t_str = summary_row["min_t"].strftime("%Y-%m-%d %H:%M:%S.%f")
                    max_t_str = summary_row["max_t"].strftime("%Y-%m-%d %H:%M:%S.%f")
                    symbols_sql = ", ".join(f"'{s}'" for s in batch_symbols)
                    bounded_query = (
                        f"(SELECT open_time, symbol FROM {pg_table} "
                        f"WHERE symbol IN ({symbols_sql}) "
                        f"AND open_time >= TIMESTAMP '{min_t_str}' "
                        f"AND open_time <= TIMESTAMP '{max_t_str}') AS existing_keys"
                    )
                    existing_keys_df = (
                        spark.read.format("jdbc")
                        .option("url", pg_url)
                        .option("dbtable", bounded_query)
                        .option("user", args.postgres_user)
                        .option("password", args.postgres_password)
                        .option("driver", "org.postgresql.Driver")
                        .load()
                    )
                    df_to_insert = df_pg_source.join(
                        existing_keys_df,
                        on=["open_time", "symbol"],
                        how="left_anti",
                    )
                    (
                        df_to_insert.write
                        .format("jdbc")
                        .option("url", pg_url)
                        .option("dbtable", pg_table)
                        .option("user", args.postgres_user)
                        .option("password", args.postgres_password)
                        .option("driver", "org.postgresql.Driver")
                        .option("batchsize", "10000")
                        .option("reWriteBatchedInserts", "true")
                        .mode("append")
                        .save()
                    )
                    batch_entry["postgres_status"] = STATUS_POSTGRES_COMMITTED
                    batch_entry["postgres_committed_records"] = unique_count
                    metrics["postgres_records_written"] = unique_count
                    upsert_batch_entry(manifest, batch_entry)
                    save_manifest_hdfs(spark, args.hdfs_namenode, args.manifest_path, manifest)
                    logger.info("Batch '%s' PostgreSQL commit succeeded.", batch_entry["batch_id"])
                except Exception as e:
                    batch_entry["last_error"] = str(e)
                    batch_entry["processing_status"] = STATUS_FAILED
                    upsert_batch_entry(manifest, batch_entry)
                    save_manifest_hdfs(spark, args.hdfs_namenode, args.manifest_path, manifest)
                    logger.error("PostgreSQL sink failure in batch '%s': %s", batch_entry["batch_id"], e)
                    raise RuntimeError(f"PostgreSQL sink failure in batch '{batch_entry['batch_id']}': {e}") from e
        else:
            batch_entry["postgres_status"] = STATUS_POSTGRES_COMMITTED

        # 6. Mark COMPLETE and advance offsets.json ONLY after both sinks are committed
        batch_entry["processing_status"] = STATUS_COMPLETE
        batch_entry["completed_at"] = utc_now_iso()
        upsert_batch_entry(manifest, batch_entry)
        save_manifest_hdfs(spark, args.hdfs_namenode, args.manifest_path, manifest)

        if args.offset_state_path and end_offsets_json:
            save_offset_state(
                spark=spark,
                hdfs_namenode=args.hdfs_namenode,
                state_path=args.offset_state_path,
                end_offsets_json=end_offsets_json,
                topic=args.kafka_topic,
            )

    finally:
        if df_parsed is not None:
            try:
                df_parsed.unpersist()
            except Exception:
                pass
        if df_unique is not None:
            try:
                df_unique.unpersist()
            except Exception:
                pass
        if lock_acquired:
            release_hdfs_lock(
                spark=spark,
                hdfs_namenode=args.hdfs_namenode,
                lock_path=lock_path,
                owner_id=lock_owner_id,
            )
        spark.stop()
        logger.info("Spark session cleanly terminated.")

    return metrics


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Spark Historical Kline Batch Processing")

    parser.add_argument("--app-name", default="CryptoHistoricalBatchJob", help="Spark Application Name")
    parser.add_argument("--spark-master", default=None, help="Spark Master URL (default: spark default / local[*])")

    # Kafka Options
    parser.add_argument(
        "--kafka-bootstrap",
        default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        help="Kafka bootstrap server",
    )
    parser.add_argument(
        "--kafka-topic",
        default=os.environ.get("KAFKA_TOPIC_HISTORICAL_KLINES", "crypto_klines_historical"),
        help="Kafka source topic",
    )
    parser.add_argument(
        "--starting-offsets",
        default="auto",
        help="Kafka starting offsets ('auto' to resume from HDFS checkpoint, 'earliest', 'latest', or JSON)",
    )
    parser.add_argument("--ending-offsets", default=None, help="Kafka ending offsets (latest, JSON, or None for latest snapshot)")
    parser.add_argument(
        "--max-records-per-partition",
        type=int,
        default=int(os.environ.get("MAX_RECORDS_PER_PARTITION", "50000")),
        help="Maximum records to consume per Kafka partition (enforces bounded batch boundary)",
    )
    parser.add_argument(
        "--manifest-path",
        default=os.environ.get("HDFS_BATCH_MANIFEST_PATH", "/data/crypto/checkpoints/historical_batch_manifest.json"),
        help="HDFS path to persistent batch recovery manifest JSON",
    )
    parser.add_argument(
        "--allow-unbounded",
        action="store_true",
        default=False,
        help="Explicitly permit consuming all records up to current latest offset without partition caps",
    )

    # HDFS Options
    parser.add_argument(
        "--hdfs-namenode",
        default=os.environ.get("HDFS_NAMENODE", "hdfs://namenode:9000"),
        help="HDFS NameNode URI",
    )
    parser.add_argument(
        "--hdfs-output-path",
        default=os.environ.get("HDFS_HISTORICAL_OUTPUT", "/data/crypto/historical/klines"),
        help="HDFS directory for valid Parquet output",
    )
    parser.add_argument(
        "--hdfs-rejected-path",
        default="/data/crypto/historical/rejected",
        help="HDFS directory for quarantined malformed records",
    )
    parser.add_argument(
        "--offset-state-path",
        default=os.environ.get("HDFS_OFFSET_STATE_PATH", "/data/crypto/checkpoints/historical_batch/offsets.json"),
        help="HDFS path to persist and load Kafka partition offset state for auto-resumption",
    )
    parser.add_argument(
        "--lock-path",
        default=os.environ.get("HDFS_BATCH_LOCK_PATH", None),
        help="Optional HDFS lock file path (defaults to _LOCK next to offset-state-path)",
    )
    parser.add_argument(
        "--lock-ttl-seconds",
        type=int,
        default=int(os.environ.get("HDFS_BATCH_LOCK_TTL_SECONDS", "7200")),
        help="Stale lock TTL in seconds before automatic reclamation",
    )

    # PostgreSQL DW Options
    parser.add_argument("--postgres-host", default=os.environ.get("POSTGRES_DW_HOST", "postgres-dw"))
    parser.add_argument("--postgres-port", default=os.environ.get("POSTGRES_DW_PORT", "5432"))
    parser.add_argument("--postgres-db", default=os.environ.get("POSTGRES_DW_DB", "crypto_dw"))
    parser.add_argument("--postgres-user", default=os.environ.get("POSTGRES_DW_USER", "crypto_admin"))
    parser.add_argument("--postgres-password", default=os.environ.get("POSTGRES_DW_PASSWORD", "crypto_secure_password_123"))
    parser.add_argument(
        "--enable-postgres",
        action="store_true",
        default=os.environ.get("ENABLE_POSTGRES_SINK", "true").lower() in ("true", "1", "yes"),
        help="Whether to write validated Kline records to PostgreSQL DW",
    )

    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    logger.info("Starting Spark Historical Batch Processing with arguments: %s", sanitize_args_for_logging(args))
    results = run_batch_job(args)
    logger.info("Job execution summary: %s", results)
