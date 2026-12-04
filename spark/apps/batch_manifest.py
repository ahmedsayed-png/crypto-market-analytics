"""
==============================================================================
spark/apps/batch_manifest.py
Persistent Batch Recovery Manifest for Historical Spark Processing.

Tracks each bounded Kafka -> HDFS + PostgreSQL batch independently in HDFS JSON:
  /data/crypto/checkpoints/historical_batch_manifest.json

Supports:
  - Independent sink statuses (HDFS_COMMITTED, POSTGRES_COMMITTED)
  - Cross-sink partial-failure recovery without replaying completed sinks
  - Safe resume after Spark executor/driver crashes or container restarts
==============================================================================
"""

from datetime import datetime, timezone
import json
import logging
from typing import Any, Dict, List, Optional

logger = logging.getLogger("batch_manifest")

STATUS_PENDING = "PENDING"
STATUS_PROCESSING = "PROCESSING"
STATUS_HDFS_COMMITTED = "HDFS_COMMITTED"
STATUS_POSTGRES_COMMITTED = "POSTGRES_COMMITTED"
STATUS_COMPLETE = "COMPLETE"
STATUS_FAILED = "FAILED"
STATUS_RECOVERY_REQUIRED = "RECOVERY_REQUIRED"


def utc_now_iso() -> str:
    return datetime.now(tz=timezone.utc).isoformat()


def create_batch_entry(
    batch_id: str,
    kafka_topic: str,
    partition_offsets_start: Dict[str, int],
    partition_offsets_end: Dict[str, int],
    expected_records: int,
    hdfs_output_path: str,
) -> Dict[str, Any]:
    """Create a new manifest record for a bounded batch."""
    return {
        "batch_id": batch_id,
        "kafka_topic": kafka_topic,
        "partition_offsets_start": {str(k): int(v) for k, v in partition_offsets_start.items()},
        "partition_offsets_end": {str(k): int(v) for k, v in partition_offsets_end.items()},
        "symbols": [],
        "expected_records": int(expected_records),
        "validated_records": 0,
        "hdfs_committed_records": 0,
        "postgres_committed_records": 0,
        "hdfs_output_path": hdfs_output_path,
        "processing_status": STATUS_PROCESSING,
        "hdfs_status": STATUS_PENDING,
        "postgres_status": STATUS_PENDING,
        "started_at": utc_now_iso(),
        "completed_at": None,
        "last_error": None,
    }


def find_incomplete_batch(manifest: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """Return the most recent batch that is not COMPLETE, if any."""
    batches: List[Dict[str, Any]] = manifest.get("batches", [])
    for entry in reversed(batches):
        if entry.get("processing_status") != STATUS_COMPLETE:
            return entry
    return None


def upsert_batch_entry(manifest: Dict[str, Any], entry: Dict[str, Any]) -> Dict[str, Any]:
    """Insert or update a batch entry in the manifest in-place."""
    batches: List[Dict[str, Any]] = manifest.setdefault("batches", [])
    for idx, existing in enumerate(batches):
        if existing.get("batch_id") == entry.get("batch_id"):
            batches[idx] = entry
            return manifest
    batches.append(entry)
    return manifest


def load_manifest_hdfs(spark, hdfs_namenode: str, manifest_path: str) -> Dict[str, Any]:
    """
    Load the batch recovery manifest from HDFS.
    - Returns {"batches": []} ONLY when no manifest (or backup) exists yet.
    - Fails closed (raises RuntimeError) if the manifest exists but is unreadable or corrupt JSON.
    """
    hdfs_uri = spark._jvm.java.net.URI(hdfs_namenode)
    fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(hdfs_uri, spark._jsc.hadoopConfiguration())
    target = spark._jvm.org.apache.hadoop.fs.Path(manifest_path)
    bak_target = spark._jvm.org.apache.hadoop.fs.Path(f"{manifest_path}.bak")

    read_path = None
    if fs.exists(target):
        read_path = target
    elif fs.exists(bak_target):
        logger.warning("Primary manifest missing at %s; recovering from backup %s", manifest_path, bak_target)
        read_path = bak_target
    else:
        return {"batches": []}

    in_stream = None
    try:
        in_stream = fs.open(read_path)
        reader = spark._jvm.java.io.BufferedReader(spark._jvm.java.io.InputStreamReader(in_stream, "UTF-8"))
        lines = []
        line = reader.readLine()
        while line is not None:
            lines.append(str(line))
            line = reader.readLine()
        raw_json = "\n".join(lines)
        parsed = json.loads(raw_json)
        if not isinstance(parsed, dict) or not isinstance(parsed.get("batches"), list):
            raise ValueError("Manifest JSON must be an object containing a 'batches' list")
        return parsed
    except Exception as exc:
        raise RuntimeError(f"Corrupt or unreadable batch manifest at '{read_path}': {exc}") from exc
    finally:
        if in_stream is not None:
            try:
                in_stream.close()
            except Exception:
                pass


def save_manifest_hdfs(spark, hdfs_namenode: str, manifest_path: str, manifest: Dict[str, Any]) -> None:
    """
    Persist the batch recovery manifest to HDFS safely:
    1. Write to .tmp
    2. Move existing target to .bak (never delete before replacement is ready)
    3. Rename .tmp to target (restoring .bak on failure)
    4. Remove .bak
    """
    hdfs_uri = spark._jvm.java.net.URI(hdfs_namenode)
    fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(hdfs_uri, spark._jsc.hadoopConfiguration())
    target = spark._jvm.org.apache.hadoop.fs.Path(manifest_path)
    temp_target = spark._jvm.org.apache.hadoop.fs.Path(f"{manifest_path}.tmp")
    bak_target = spark._jvm.org.apache.hadoop.fs.Path(f"{manifest_path}.bak")
    parent = target.getParent()
    if parent is not None and not fs.exists(parent):
        fs.mkdirs(parent)

    payload = json.dumps(manifest, indent=2).encode("utf-8")
    out_stream = fs.create(temp_target, True)
    try:
        out_stream.write(bytearray(payload))
    finally:
        out_stream.close()

    moved_to_bak = False
    try:
        if fs.exists(bak_target):
            fs.delete(bak_target, False)
        if fs.exists(target):
            if not fs.rename(target, bak_target):
                raise RuntimeError(f"Failed to move existing manifest '{target}' to '{bak_target}'")
            moved_to_bak = True

        if not fs.rename(temp_target, target):
            raise RuntimeError(f"Failed to rename '{temp_target}' to '{target}'")

        if moved_to_bak and fs.exists(bak_target):
            fs.delete(bak_target, False)
    except Exception:
        if moved_to_bak and not fs.exists(target) and fs.exists(bak_target):
            try:
                fs.rename(bak_target, target)
            except Exception:
                pass
        raise
