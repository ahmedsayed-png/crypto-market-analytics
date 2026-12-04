"""
Package initialization for Spark ML analytics modules.
"""

from .artifacts import (
    load_pipeline_model,
    read_json,
    read_predictions_parquet,
    write_json_atomic,
)
from .features import (
    BASE_FEATURE_COLUMNS,
    FEATURE_COLUMNS,
    add_features,
    drop_null_features,
    get_feature_columns,
)
from .labels import (
    DEFAULT_HORIZONS,
    add_labels,
    compute_label_balance,
)
from .loader import (
    REQUIRED_KLINE_COLUMNS,
    clean_klines,
    load_klines,
)
from .pipeline import (
    build_feature_pipeline,
    build_feature_stages,
)
from .predict_sink import (
    format_model_version,
    map_predictions_for_dw,
    publish_predictions,
)
from .spark_session import get_spark_session
from .splits import (
    compute_time_boundaries,
    make_time_splits,
    split_chronological,
    split_time_series,
)
from .train import (
    DEFAULT_PARAM_GRIDS,
    add_sample_weights,
    compute_balanced_weights,
    compute_majority_baseline,
    create_estimator,
    extract_feature_importances,
    format_results_table,
    run_training_job,
    save_model_artifacts,
    train_model,
)

__all__ = [
    "BASE_FEATURE_COLUMNS",
    "DEFAULT_HORIZONS",
    "DEFAULT_PARAM_GRIDS",
    "FEATURE_COLUMNS",
    "REQUIRED_KLINE_COLUMNS",
    "add_features",
    "add_labels",
    "add_sample_weights",
    "build_feature_pipeline",
    "build_feature_stages",
    "clean_klines",
    "compute_balanced_weights",
    "compute_label_balance",
    "compute_majority_baseline",
    "compute_time_boundaries",
    "create_estimator",
    "drop_null_features",
    "extract_feature_importances",
    "format_results_table",
    "get_feature_columns",
    "get_spark_session",
    "load_klines",
    "make_time_splits",
    "run_training_job",
    "save_model_artifacts",
    "split_chronological",
    "split_time_series",
    "train_model",
]
