"""
==============================================================================
spark/apps/ml/artifacts.py
Unified local-filesystem and HDFS artifact I/O for Spark ML models, metadata,
predictions, and evaluation reports.

Supports:
  - Both local paths (e.g. 'data/models') and HDFS URIs (e.g. 'hdfs://namenode:9000/data/crypto/models').
  - Atomic staged directory publication with `_SUCCESS` marker.
  - Collision protection: refuses to silently overwrite an existing model version
    unless `overwrite=True` is explicitly provided.
  - Spark-native Parquet reads for HDFS predictions in evaluation.
==============================================================================
"""

import json
import logging
import os
import shutil
import uuid
from typing import Any, Optional

import pandas as pd
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession

logger = logging.getLogger("crypto_ml_artifacts")


def is_remote_uri(path: str) -> bool:
    """Return True if *path* is a non-local URI such as hdfs://..."""
    lower = path.strip().lower()
    return "://" in lower and not lower.startswith("file://")


def _strip_file_scheme(path: str) -> str:
    if path.startswith("file:///"):
        return path[len("file://"):]
    if path.startswith("file://"):
        return path[len("file://"):]
    return path


def join_path(base: str, *parts: str) -> str:
    """Join path segments cleanly for both HDFS URIs and local paths."""
    if is_remote_uri(base) or base.startswith("file://"):
        cleaned = [base.rstrip("/")] + [p.strip("/") for p in parts if p]
        return "/".join(cleaned)
    return os.path.join(base, *parts)


def parent_dir(path: str) -> str:
    """Return the parent directory for either an HDFS URI or a local path."""
    if is_remote_uri(path) or path.startswith("file://"):
        trimmed = path.rstrip("/")
        idx = trimmed.rfind("/")
        return trimmed[:idx] if idx > 0 else trimmed
    return os.path.dirname(os.path.abspath(path))


def _get_hdfs_fs(spark: SparkSession, path: str):
    """Return (Hadoop FileSystem, Hadoop Path) for *path*."""
    jvm = spark._jvm
    uri = jvm.java.net.URI(path)
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(uri, spark._jsc.hadoopConfiguration())
    hp = jvm.org.apache.hadoop.fs.Path(path)
    return fs, hp


def _require_spark(spark: Optional[SparkSession], path: str) -> SparkSession:
    if spark is not None:
        return spark
    active = SparkSession.getActiveSession()
    if active is not None:
        return active
    raise RuntimeError(f"An active SparkSession is required to access HDFS URI '{path}'.")


def path_exists(path: str, spark: Optional[SparkSession] = None) -> bool:
    """Return True if *path* exists on local disk or HDFS."""
    if is_remote_uri(path):
        ss = _require_spark(spark, path)
        fs, hp = _get_hdfs_fs(ss, path)
        return bool(fs.exists(hp))
    return os.path.exists(_strip_file_scheme(path))


def ensure_dir(path: str, spark: Optional[SparkSession] = None) -> None:
    """Create directory *path* (including parents) on local disk or HDFS."""
    if is_remote_uri(path):
        ss = _require_spark(spark, path)
        fs, hp = _get_hdfs_fs(ss, path)
        if not fs.exists(hp):
            fs.mkdirs(hp)
    else:
        os.makedirs(_strip_file_scheme(path), exist_ok=True)


def cleanup_dir(path: str, spark: Optional[SparkSession] = None) -> None:
    """Best-effort recursive removal of a temporary staging directory."""
    try:
        if is_remote_uri(path):
            ss = _require_spark(spark, path)
            fs, hp = _get_hdfs_fs(ss, path)
            if fs.exists(hp):
                fs.delete(hp, True)
        else:
            local_p = _strip_file_scheme(path)
            if os.path.exists(local_p):
                shutil.rmtree(local_p, ignore_errors=True)
    except Exception as exc:
        logger.warning("Failed to clean up staging directory '%s': %s", path, exc)


def write_text_atomic(path: str, content: str, spark: Optional[SparkSession] = None) -> None:
    """Write UTF-8 text atomically via a temporary file and rename."""
    encoded = content.encode("utf-8")
    if is_remote_uri(path):
        ss = _require_spark(spark, path)
        fs, target = _get_hdfs_fs(ss, path)
        parent = target.getParent()
        if parent is not None and not fs.exists(parent):
            fs.mkdirs(parent)
        tmp_path = ss._jvm.org.apache.hadoop.fs.Path(f"{path}.tmp.{uuid.uuid4().hex[:8]}")
        bak_path = ss._jvm.org.apache.hadoop.fs.Path(f"{path}.bak.{uuid.uuid4().hex[:8]}")
        out_stream = fs.create(tmp_path, True)
        try:
            out_stream.write(bytearray(encoded))
        finally:
            out_stream.close()

        moved_bak = False
        try:
            if fs.exists(target):
                if not fs.rename(target, bak_path):
                    raise RuntimeError(f"Failed to move existing HDFS file '{target}' to '{bak_path}'")
                moved_bak = True
            if not fs.rename(tmp_path, target):
                raise RuntimeError(f"Failed to rename '{tmp_path}' to '{target}'")
            if moved_bak and fs.exists(bak_path):
                fs.delete(bak_path, False)
        except Exception:
            if moved_bak and not fs.exists(target) and fs.exists(bak_path):
                try:
                    fs.rename(bak_path, target)
                except Exception:
                    pass
            if fs.exists(tmp_path):
                fs.delete(tmp_path, False)
            raise
    else:
        local_p = _strip_file_scheme(path)
        parent = os.path.dirname(os.path.abspath(local_p))
        if parent:
            os.makedirs(parent, exist_ok=True)
        tmp_local = f"{local_p}.tmp.{uuid.uuid4().hex[:8]}"
        with open(tmp_local, "w", encoding="utf-8", newline="\n") as f:
            f.write(content)
        os.replace(tmp_local, local_p)


def read_text(path: str, spark: Optional[SparkSession] = None) -> str:
    """Read UTF-8 text from local disk or HDFS."""
    if is_remote_uri(path):
        ss = _require_spark(spark, path)
        fs, hp = _get_hdfs_fs(ss, path)
        if not fs.exists(hp):
            raise FileNotFoundError(f"HDFS file not found: {path}")
        in_stream = fs.open(hp)
        try:
            reader = ss._jvm.java.io.BufferedReader(
                ss._jvm.java.io.InputStreamReader(in_stream, "UTF-8")
            )
            lines = []
            line = reader.readLine()
            while line is not None:
                lines.append(str(line))
                line = reader.readLine()
            return "\n".join(lines)
        finally:
            in_stream.close()
    else:
        local_p = _strip_file_scheme(path)
        with open(local_p, "r", encoding="utf-8") as f:
            return f.read()


def write_json_atomic(path: str, data: Any, spark: Optional[SparkSession] = None) -> None:
    """Serialize *data* to JSON and write atomically."""
    write_text_atomic(path, json.dumps(data, indent=2), spark=spark)


def read_json(path: str, spark: Optional[SparkSession] = None) -> Any:
    """Read and parse JSON from local disk or HDFS."""
    return json.loads(read_text(path, spark=spark))


def read_predictions_parquet(
    path: str,
    spark: Optional[SparkSession] = None,
    columns: Optional[list] = None,
) -> pd.DataFrame:
    """
    Read bounded test_predictions.parquet into a pandas DataFrame.
    Uses Spark-native Parquet reads for HDFS URIs (or when spark is provided),
    and pyarrow/pandas directly for local paths when no SparkSession is active.
    """
    if is_remote_uri(path) or spark is not None:
        from pyspark.sql import functions as F
        from pyspark.sql.types import TimestampType

        ss = _require_spark(spark, path)
        df_spark = ss.read.parquet(path)
        if columns:
            df_spark = df_spark.select(*columns)
        ts_cols = [f.name for f in df_spark.schema.fields if isinstance(f.dataType, TimestampType)]
        if ts_cols:
            df_safe = df_spark
            for c in ts_cols:
                df_safe = df_safe.withColumn(c, F.col(c).cast("string"))
            pdf = df_safe.toPandas()
            for c in ts_cols:
                pdf[c] = pd.to_datetime(pdf[c], errors="coerce")
            return pdf
        return df_spark.toPandas()
    return pd.read_parquet(_strip_file_scheme(path), columns=columns)


def publish_staged_dir(
    staging_dir: str,
    target_dir: str,
    overwrite: bool = False,
    spark: Optional[SparkSession] = None,
) -> str:
    """
    Atomically publish a completed *staging_dir* to *target_dir*.
    Refuses to overwrite an existing *target_dir* unless `overwrite=True`.
    """
    if path_exists(target_dir, spark=spark):
        if not overwrite:
            raise FileExistsError(
                f"Model artifact directory already exists at '{target_dir}'. "
                "Specify a new model_version or pass overwrite=True explicitly."
            )

    if is_remote_uri(target_dir) or is_remote_uri(staging_dir):
        ss = _require_spark(spark, target_dir)
        fs, target_hp = _get_hdfs_fs(ss, target_dir)
        _, staging_hp = _get_hdfs_fs(ss, staging_dir)
        parent_hp = target_hp.getParent()
        if parent_hp is not None and not fs.exists(parent_hp):
            fs.mkdirs(parent_hp)

        bak_dir = f"{target_dir}.bak.{uuid.uuid4().hex[:8]}"
        bak_hp = ss._jvm.org.apache.hadoop.fs.Path(bak_dir)
        moved_bak = False
        try:
            if fs.exists(target_hp):
                if not fs.rename(target_hp, bak_hp):
                    raise RuntimeError(f"Failed to move existing directory '{target_dir}' to '{bak_dir}'")
                moved_bak = True
            if not fs.rename(staging_hp, target_hp):
                raise RuntimeError(f"Failed to publish '{staging_dir}' to '{target_dir}'")
            if moved_bak and fs.exists(bak_hp):
                fs.delete(bak_hp, True)
        except Exception:
            if moved_bak and not fs.exists(target_hp) and fs.exists(bak_hp):
                try:
                    fs.rename(bak_hp, target_hp)
                except Exception:
                    pass
            raise
    else:
        local_target = _strip_file_scheme(target_dir)
        local_staging = _strip_file_scheme(staging_dir)
        parent = os.path.dirname(os.path.abspath(local_target))
        if parent:
            os.makedirs(parent, exist_ok=True)
        bak_local = f"{local_target}.bak.{uuid.uuid4().hex[:8]}"
        moved_bak = False
        try:
            if os.path.exists(local_target):
                os.replace(local_target, bak_local)
                moved_bak = True
            os.replace(local_staging, local_target)
            if moved_bak and os.path.exists(bak_local):
                shutil.rmtree(bak_local, ignore_errors=True)
        except Exception:
            if moved_bak and not os.path.exists(local_target) and os.path.exists(bak_local):
                try:
                    os.replace(bak_local, local_target)
                except Exception:
                    pass
            raise
    return target_dir


def load_pipeline_model(
    model_dir: str,
    spark: Optional[SparkSession] = None,
    require_success_marker: bool = True,
) -> PipelineModel:
    """
    Load a persisted Spark PipelineModel from *model_dir* (local or HDFS).
    Verifies `_SUCCESS` marker when `require_success_marker=True` so incomplete
    staged artifacts are never loaded silently.
    """
    if require_success_marker:
        marker = join_path(model_dir, "_SUCCESS")
        if not path_exists(marker, spark=spark):
            raise FileNotFoundError(
                f"Incomplete model artifacts at '{model_dir}': missing '_SUCCESS' completion marker."
            )
    pipe_path = join_path(model_dir, "pipeline_model")
    return PipelineModel.load(pipe_path)
