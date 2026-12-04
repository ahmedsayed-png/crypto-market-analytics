"""
==============================================================================
tests/ml/test_artifacts.py
Tests for local & HDFS-compatible ML artifact persistence, atomic staged
publication, collision protection, and evaluation loading.
==============================================================================
"""

import json
import os
import sys
from unittest.mock import MagicMock, patch

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from spark.apps.ml.artifacts import (
    is_remote_uri,
    join_path,
    load_pipeline_model,
    parent_dir,
    read_json,
    read_predictions_parquet,
    write_json_atomic,
)
from spark.apps.ml.evaluate import run_evaluation
from spark.apps.ml.labels import MS_PER_MINUTE
from spark.apps.ml.splits import split_time_series
from spark.apps.ml.train import (
    add_sample_weights,
    compute_balanced_weights,
    save_model_artifacts,
    train_model,
)


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    ss = (
        SparkSession.builder.appName("TestMLArtifacts")
        .master("local[1]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    ss.sparkContext.setLogLevel("ERROR")
    return ss


def _train_tiny_model(spark: SparkSession, horizon: int = 5):
    base_time = 1_700_000_040_000
    rows = [
        (base_time + i * MS_PER_MINUTE, "BTCUSDT", float(i % 7), 50000.0 + i, 0.001 * (1 if i % 2 else -1), float(i % 2))
        for i in range(120)
    ]
    schema = StructType([
        StructField("open_time", LongType(), False),
        StructField("symbol", StringType(), False),
        StructField("f1", DoubleType(), False),
        StructField("close", DoubleType(), False),
        StructField("future_return_5m", DoubleType(), False),
        StructField("label", DoubleType(), False),
    ])
    df = spark.createDataFrame(rows, schema=schema)
    train_df, val_df, test_df, _ = split_time_series(df, horizon_minutes=horizon, label_col="label")
    weights = compute_balanced_weights(train_df)
    train_df = add_sample_weights(train_df, weights)
    val_df = add_sample_weights(val_df, weights)
    test_df = add_sample_weights(test_df, weights)
    res = train_model(
        train_df=train_df,
        val_df=val_df,
        test_df=test_df,
        model_name="logreg",
        feature_cols=["f1"],
        param_grid=[{"regParam": 0.01, "elasticNetParam": 0.0}],
        seed=42,
    )
    return res, test_df


class TestArtifactStorage:
    def test_uri_path_helpers(self) -> None:
        assert is_remote_uri("hdfs://namenode:9000/data/models") is True
        assert is_remote_uri("/tmp/local_models") is False
        assert is_remote_uri("file:///tmp/local_models") is False
        assert join_path("hdfs://namenode:9000/data/models", "horizon_5m", "logreg") == (
            "hdfs://namenode:9000/data/models/horizon_5m/logreg"
        )
        assert parent_dir("hdfs://namenode:9000/data/models/horizon_5m/logreg") == (
            "hdfs://namenode:9000/data/models/horizon_5m"
        )

    def test_json_round_trip_local(self, tmp_path) -> None:
        target = str(tmp_path / "nested" / "metadata.json")
        payload = {"horizon": 5, "model_name": "logreg", "metrics": {"test_auc": 0.55}}
        write_json_atomic(target, payload)
        assert read_json(target) == payload

    def test_local_save_load_and_collision_protection(self, spark: SparkSession, tmp_path) -> None:
        res, test_df = _train_tiny_model(spark, horizon=5)
        out_dir = str(tmp_path / "models")
        meta = {
            "prediction_schema_version": "1.0.0",
            "horizon": 5,
            "model_name": "logreg",
            "metrics": {"majority_baseline_accuracy": 0.5},
        }
        saved_dir = save_model_artifacts(
            output_dir=out_dir,
            horizon=5,
            model_name="logreg",
            fitted_pipeline=res["fitted_pipeline"],
            test_predictions=res["test_predictions"],
            metadata=meta,
            feature_weights=res["feature_importance"],
            model_version="v1",
        )
        assert os.path.exists(os.path.join(saved_dir, "_SUCCESS"))
        reloaded = load_pipeline_model(saved_dir, spark=spark)
        assert reloaded.transform(test_df).count() == test_df.count()

        # Collision protection: same version without overwrite=True must fail
        with pytest.raises(FileExistsError):
            save_model_artifacts(
                output_dir=out_dir,
                horizon=5,
                model_name="logreg",
                fitted_pipeline=res["fitted_pipeline"],
                test_predictions=res["test_predictions"],
                metadata=meta,
                feature_weights=res["feature_importance"],
                model_version="v1",
                overwrite=False,
            )

        # New version succeeds
        saved_v2 = save_model_artifacts(
            output_dir=out_dir,
            horizon=5,
            model_name="logreg",
            fitted_pipeline=res["fitted_pipeline"],
            test_predictions=res["test_predictions"],
            metadata=meta,
            feature_weights=res["feature_importance"],
            model_version="v2",
        )
        assert os.path.exists(os.path.join(saved_v2, "_SUCCESS"))

    def test_incomplete_model_rejected_and_failure_leaves_no_partial_target(
        self, spark: SparkSession, tmp_path
    ) -> None:
        res, _ = _train_tiny_model(spark, horizon=5)
        incomplete_dir = tmp_path / "incomplete"
        incomplete_dir.mkdir()
        with pytest.raises(FileNotFoundError, match="_SUCCESS"):
            load_pipeline_model(str(incomplete_dir), spark=spark)

        out_dir = str(tmp_path / "failed_pub")
        with patch("spark.apps.ml.train.publish_staged_dir", side_effect=RuntimeError("simulated rename failure")):
            with pytest.raises(RuntimeError, match="simulated rename failure"):
                save_model_artifacts(
                    output_dir=out_dir,
                    horizon=5,
                    model_name="logreg",
                    fitted_pipeline=res["fitted_pipeline"],
                    test_predictions=res["test_predictions"],
                    metadata={"horizon": 5, "model_name": "logreg"},
                    feature_weights=res["feature_importance"],
                    model_version="v_fail",
                )
        assert not os.path.exists(os.path.join(out_dir, "horizon_5m", "logreg", "v_fail"))
        # No staging dirs left behind
        horizon_dir = os.path.join(out_dir, "horizon_5m", "logreg")
        if os.path.exists(horizon_dir):
            assert [d for d in os.listdir(horizon_dir) if d.startswith("._staging_")] == []

    def test_evaluation_loads_versioned_artifacts_via_spark(self, spark: SparkSession, tmp_path) -> None:
        res, _ = _train_tiny_model(spark, horizon=5)
        out_dir = str(tmp_path / "eval_models")
        save_model_artifacts(
            output_dir=out_dir,
            horizon=5,
            model_name="logreg",
            fitted_pipeline=res["fitted_pipeline"],
            test_predictions=res["test_predictions"],
            metadata={"horizon": 5, "model_name": "logreg", "metrics": {"majority_baseline_accuracy": 0.5}},
            feature_weights=res["feature_importance"],
            model_version="v_eval",
        )
        pred_df = read_predictions_parquet(
            join_path(out_dir, "horizon_5m", "logreg", "v_eval", "test_predictions.parquet"),
            spark=spark,
        )
        assert len(pred_df) > 0

        report_path = str(tmp_path / "report.md")
        eval_res = run_evaluation(
            models_dir=out_dir,
            horizons=(5,),
            n_boot=20,
            output_path=report_path,
            model_version="v_eval",
            spark=spark,
        )
        assert len(eval_res["evaluation_summary"]) == 1
        assert os.path.exists(report_path)

    def test_hdfs_uri_routes_through_hadoop_filesystem(self) -> None:
        mock_fs = MagicMock()
        mock_fs.exists.return_value = True
        mock_spark = MagicMock()
        with patch("spark.apps.ml.artifacts._get_hdfs_fs", return_value=(mock_fs, MagicMock())) as get_fs:
            from spark.apps.ml.artifacts import path_exists

            assert path_exists("hdfs://namenode:9000/data/crypto/models/v1", spark=mock_spark) is True
            get_fs.assert_called_once()
