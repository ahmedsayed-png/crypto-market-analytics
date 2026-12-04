"""
==============================================================================
airflow/dags/dag_crypto_ml_training.py
Airflow DAG: Spark MLlib Training, Artifact Verification, Evaluation, and
Explicitly Gated PostgreSQL Prediction Publishing.

Execution:
- Manually triggered (schedule_interval=None), independent of streaming.
- max_active_runs=1, catchup=False.
- Zero Spark jobs executed at DAG import time.
- `publish_predictions` defaults to False so normal training/evaluation runs
  never write to PostgreSQL `fact_predictions`.
==============================================================================
"""

from datetime import datetime, timedelta
import os

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

default_args = {
    "owner": "data_engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(hours=2),
}


def verify_ml_prerequisites():
    """Verify connectivity to HDFS NameNode, Spark Master, and PostgreSQL DW."""
    import socket

    endpoints = [
        (os.environ.get("HDFS_HOST", "namenode"), int(os.environ.get("HDFS_RPC_PORT", "9000")), "HDFS NameNode"),
        (os.environ.get("SPARK_MASTER_HOST", "spark-master"), int(os.environ.get("SPARK_MASTER_PORT", "7077")), "Spark Master"),
        (os.environ.get("POSTGRES_DW_HOST", "postgres-dw"), int(os.environ.get("POSTGRES_DW_PORT", "5432")), "PostgreSQL DW"),
    ]
    for host, port, name in endpoints:
        s = socket.socket()
        s.settimeout(5)
        try:
            s.connect((host, port))
            s.close()
            print(f"OK: {name} ({host}:{port}) is reachable.")
        except Exception as exc:
            s.close()
            raise ConnectionError(f"Precondition failed: {name} ({host}:{port}) is unreachable: {exc}") from exc


with DAG(
    dag_id="crypto_ml_training_pipeline",
    default_args=default_args,
    description="Manual/on-demand Spark MLlib training, evaluation, and gated prediction sink",
    schedule_interval=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["crypto", "ml", "spark", "mllib", "hdfs", "postgres"],
    params={
        "input_path": Param("hdfs://namenode:9000/data/crypto/historical/klines", type="string"),
        "output_dir": Param("hdfs://namenode:9000/data/crypto/models", type="string"),
        "report_path": Param("hdfs://namenode:9000/data/crypto/models/ml_evaluation_report.md", type="string"),
        "symbols": Param("BTCUSDT,ETHUSDT", type="string"),
        "horizons": Param("5,15,60", type="string"),
        "models": Param("logreg,rf,gbt", type="string"),
        "model_version": Param("v1", type="string"),
        "overwrite": Param(False, type="boolean"),
        "quick": Param(True, type="boolean"),
        "publish_predictions": Param(False, type="boolean", description="Explicit opt-in to write to fact_predictions"),
    },
) as dag:

    check_prerequisites = PythonOperator(
        task_id="check_ml_prerequisites",
        python_callable=verify_ml_prerequisites,
    )

    train_command = """
    spark-submit \
        --master "${SPARK_MASTER:-spark://spark-master:7077}" \
        --total-executor-cores 1 \
        --executor-memory 3g \
        --driver-memory 2g \
        --conf spark.sql.shuffle.partitions=16 \
        --conf spark.memory.fraction=0.7 \
        --conf spark.buffer.pageSize=1m \
        --conf spark.jars.ivy=/tmp/.ivy2 \
        --conf spark.sql.session.timeZone=UTC \
        /opt/spark-apps/ml/train.py \
            --input "{{ params.input_path }}" \
            --output-dir "{{ params.output_dir }}" \
            --symbols "{{ params.symbols }}" \
            --horizons "{{ params.horizons }}" \
            --models "{{ params.models }}" \
            --model-version "{{ params.model_version }}" \
            {% if params.overwrite %}--overwrite{% endif %} \
            {% if params.quick %}--quick{% endif %}
    """

    train_ml_models = BashOperator(
        task_id="train_ml_models",
        bash_command=train_command,
        append_env=True,
        env={
            "PYTHONPATH": "/opt/spark-apps",
            "SPARK_MASTER": os.environ.get("SPARK_MASTER", "spark://spark-master:7077"),
        },
    )

    verify_artifacts_command = """
    python3 - <<'PY'
import sys
sys.path.insert(0, "/opt/spark-apps")
from ml.artifacts import join_path, path_exists, read_json, read_predictions_parquet
from ml.spark_session import get_spark_session

output_dir = "{{ params.output_dir }}"
horizons = [int(h.strip()) for h in "{{ params.horizons }}".split(",") if h.strip()]
models = [m.strip().lower() for m in "{{ params.models }}".split(",") if m.strip()]
version = "{{ params.model_version }}".strip()

spark = get_spark_session(app_name="CryptoMLVerifyArtifacts")
try:
    for h in horizons:
        for m in models:
            model_dir = join_path(output_dir, f"horizon_{h}m", m, version) if version else join_path(output_dir, f"horizon_{h}m", m)
            for req in ("_SUCCESS", "metadata.json", "feature_importance.json", "pipeline_model/metadata", "test_predictions.parquet"):
                p = join_path(model_dir, req)
                if not path_exists(p, spark=spark):
                    raise FileNotFoundError(f"Missing required ML artifact: {p}")
            meta = read_json(join_path(model_dir, "metadata.json"), spark=spark)
            preds = read_predictions_parquet(join_path(model_dir, "test_predictions.parquet"), spark=spark)
            if len(preds) == 0:
                raise ValueError(f"Empty test_predictions.parquet at {model_dir}")
            print(f"VERIFIED: {model_dir} (preds={len(preds)}, schema={meta.get('prediction_schema_version')})")
finally:
    spark.stop()
PY
    """

    verify_model_artifacts = BashOperator(
        task_id="verify_model_artifacts",
        bash_command=verify_artifacts_command,
        append_env=True,
        env={"PYTHONPATH": "/opt/spark-apps"},
    )

    evaluate_command = """
    python3 /opt/spark-apps/ml/evaluate.py \
        --models-dir "{{ params.output_dir }}" \
        --horizons "{{ params.horizons }}" \
        --model-version "{{ params.model_version }}" \
        --output "{{ params.report_path }}"
    """

    evaluate_ml_models = BashOperator(
        task_id="evaluate_ml_models",
        bash_command=evaluate_command,
        append_env=True,
        env={"PYTHONPATH": "/opt/spark-apps"},
    )

    prepare_predictions_command = """
    python3 - <<'PY'
import sys
sys.path.insert(0, "/opt/spark-apps")
from ml.artifacts import join_path, read_predictions_parquet
from ml.predict_sink import publish_predictions
from ml.spark_session import get_spark_session

output_dir = "{{ params.output_dir }}"
horizons = [int(h.strip()) for h in "{{ params.horizons }}".split(",") if h.strip()]
models = [m.strip().lower() for m in "{{ params.models }}".split(",") if m.strip()]
version = "{{ params.model_version }}".strip() or None

spark = get_spark_session(app_name="CryptoMLPreparePredictions")
try:
    for h in horizons:
        for m in models:
            model_dir = join_path(output_dir, f"horizon_{h}m", m, version) if version else join_path(output_dir, f"horizon_{h}m", m)
            df = read_predictions_parquet(join_path(model_dir, "test_predictions.parquet"), spark=spark)
            res = publish_predictions(df, version_tag=version, publish=False)
            print(f"PREPARED (dry-run): {model_dir} -> {res}")
finally:
    spark.stop()
PY
    """

    prepare_predictions = BashOperator(
        task_id="prepare_predictions",
        bash_command=prepare_predictions_command,
        append_env=True,
        env={"PYTHONPATH": "/opt/spark-apps"},
    )

    publish_command = """
    {% if params.publish_predictions is sameas true %}
    python3 - <<'PY'
import sys
sys.path.insert(0, "/opt/spark-apps")
from ml.artifacts import join_path
import subprocess

output_dir = "{{ params.output_dir }}"
horizons = [int(h.strip()) for h in "{{ params.horizons }}".split(",") if h.strip()]
models = [m.strip().lower() for m in "{{ params.models }}".split(",") if m.strip()]
version = "{{ params.model_version }}".strip()

for h in horizons:
    for m in models:
        model_dir = join_path(output_dir, f"horizon_{h}m", m, version) if version else join_path(output_dir, f"horizon_{h}m", m)
        pred_path = join_path(model_dir, "test_predictions.parquet")
        cmd = ["python3", "/opt/spark-apps/ml/predict_sink.py", "--predictions-path", pred_path, "--publish"]
        if version:
            cmd.extend(["--version-tag", version])
        subprocess.run(cmd, check=True)
PY
    {% else %}
    echo "publish_predictions=False — skipping PostgreSQL write (dry-run mode)."
    {% endif %}
    """

    publish_predictions_to_postgres = BashOperator(
        task_id="publish_predictions_to_postgres",
        bash_command=publish_command,
        append_env=True,
        env={
            "PYTHONPATH": "/opt/spark-apps",
            "POSTGRES_DW_HOST": os.environ.get("POSTGRES_DW_HOST", "postgres-dw"),
            "POSTGRES_DW_PORT": os.environ.get("POSTGRES_DW_PORT", "5432"),
            "POSTGRES_DW_DB": os.environ.get("POSTGRES_DW_DB", "crypto_dw"),
            "POSTGRES_DW_USER": os.environ.get("POSTGRES_DW_USER", "crypto_admin"),
            "POSTGRES_DW_PASSWORD": os.environ.get("POSTGRES_DW_PASSWORD", "crypto_secure_password_123"),
        },
    )

    (
        check_prerequisites
        >> train_ml_models
        >> verify_model_artifacts
        >> evaluate_ml_models
        >> prepare_predictions
        >> publish_predictions_to_postgres
    )
