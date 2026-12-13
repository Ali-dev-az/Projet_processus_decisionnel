"""Shared distributed Spark feature engineering & C-MAPSS loader for training and inference."""

import os
import sys
from pathlib import Path
from typing import Iterable, Tuple

from pyspark.sql import DataFrame, SparkSession, Window  # type: ignore
from pyspark.sql.functions import (  # type: ignore
    avg,
    coalesce,
    col,
    element_at,
    least,
    lit,
    max as spark_max,
    monotonically_increasing_id,
    row_number,
    split,
    stddev_samp,
    trim,
    when,
)

PROJECT_ROOT = Path(__file__).resolve().parent.parent
ALI_DIR = PROJECT_ROOT / "ali_ingestion_lakehouse"
if str(ALI_DIR) not in sys.path:
    sys.path.insert(0, str(ALI_DIR))

from schema_config import (  # noqa: E402
    ACTIVE_SENSORS,
    ALL_SENSORS,
    OP_SETTINGS,
    SILVER_PATH,
    resolve_host,
)
from spark_utils import create_spark_session  # noqa: E402

RAW_CMAPSS_S3A = "s3a://lakehouse/raw/cmapss"
GOLD_FEATURES_PATH = "s3a://lakehouse/gold/engine_features"
GOLD_PREDICTIONS_PATH = "s3a://lakehouse/gold/engine_predictions"
GOLD_CUBE_PATH = "s3a://lakehouse/gold/cube_fleet_health"
MLFLOW_DFS_TMPDIR = "/opt/project/data/mlflow_tmp"

MLFLOW_EXPERIMENT_NAME = "cmapss_rul_predictive_maintenance"
RUL_REGRESSOR_NAME = "cmapss_rul_regressor"
FAILURE_CLASSIFIER_NAME = "cmapss_failure_classifier"

RUL_CAP = 125.0
FAILURE_RUL_THRESHOLD = 15.0

FEATURE_COLUMNS = (
    OP_SETTINGS
    + ACTIVE_SENSORS
    + [f"{s}_roll_mean" for s in ACTIVE_SENSORS]
    + [f"{s}_roll_std" for s in ACTIVE_SENSORS]
)

RAW_CMAPSS_COLUMNS = ["unit_id", "time_cycles"] + OP_SETTINGS + ALL_SENSORS


def get_mlflow_tracking_uri() -> str:
    """Resolve MLflow URI automatically inside Docker network or on host."""
    if os.environ.get("MLFLOW_TRACKING_URI"):
        return os.environ["MLFLOW_TRACKING_URI"]
    host = resolve_host("mlflow", "localhost")
    return f"http://{host}:5000"


def get_postgres_jdbc_config() -> dict:
    """Return JDBC URL, properties, and host/port for PostgreSQL bi_gold."""
    pg_host = os.environ.get("PGHOST") or resolve_host("postgres", "localhost")
    pg_port = os.environ.get("PGPORT", "5432")
    pg_db = os.environ.get("POSTGRES_BI_DB", "bi_gold")
    pg_user = os.environ.get("POSTGRES_USER", "postgres")
    pg_password = os.environ.get("POSTGRES_PASSWORD", "postgres")
    return {
        "host": pg_host,
        "port": int(pg_port),
        "dbname": pg_db,
        "user": pg_user,
        "password": pg_password,
        "url": f"jdbc:postgresql://{pg_host}:{pg_port}/{pg_db}",
        "properties": {
            "user": pg_user,
            "password": pg_password,
            "driver": "org.postgresql.Driver",
        },
    }


def compute_rolling_features(
    df: DataFrame,
    window_size: int = 5,
    partition_cols: Tuple[str, ...] = ("unit_id",),
) -> DataFrame:
    """Compute distributed rolling mean and std over the last N cycles per engine."""
    if window_size < 1:
        raise ValueError(f"window_size doit etre >= 1 (recu: {window_size})")

    win = (
        Window.partitionBy(*partition_cols)
        .orderBy("time_cycles")
        .rowsBetween(-(window_size - 1), 0)
    )

    result = df
    for sensor in ACTIVE_SENSORS:
        result = result.withColumn(f"{sensor}_roll_mean", avg(col(sensor)).over(win))
        result = result.withColumn(
            f"{sensor}_roll_std",
            coalesce(stddev_samp(col(sensor)).over(win), lit(0.0)),
        )

    result = result.withColumn("window_size_used", lit(int(window_size)).cast("int"))
    return result


def _parse_cmapss_file(spark: SparkSession, uri: str, dataset_id: str) -> DataFrame:
    """Parse a whitespace-separated NASA C-MAPSS text file with Spark."""
    lines_df = spark.read.text(uri).filter(trim(col("value")) != "")
    parts = split(trim(col("value")), r"\s+")

    parsed = lines_df.select(
        element_at(parts, 1).cast("int").alias("unit_id"),
        element_at(parts, 2).cast("int").alias("time_cycles"),
        *[
            element_at(parts, idx + 3).cast("double").alias(col_name)
            for idx, col_name in enumerate(OP_SETTINGS)
        ],
        *[
            element_at(parts, idx + 6).cast("double").alias(col_name)
            for idx, col_name in enumerate(ALL_SENSORS)
        ],
    ).withColumn("dataset_id", lit(dataset_id))

    # Drop the 6 FD001 constant sensors to match the exact Silver feature set
    return parsed.select("dataset_id", "unit_id", "time_cycles", *OP_SETTINGS, *ACTIVE_SENSORS)


def load_cmapss_train_df(
    spark: SparkSession,
    datasets: Iterable[str] = ("FD001", "FD002", "FD003", "FD004"),
    raw_base_uri: str = RAW_CMAPSS_S3A,
    window_size: int = 5,
) -> DataFrame:
    """Load NASA C-MAPSS train_FD00X files, compute capped RUL & rolling features."""
    dfs = []
    for ds in datasets:
        uri = f"{raw_base_uri}/train_{ds}.txt"
        df = _parse_cmapss_file(spark, uri, ds)
        unit_win = Window.partitionBy("dataset_id", "unit_id")
        df = (
            df.withColumn("_max_cycle", spark_max("time_cycles").over(unit_win))
            .withColumn(
                "rul",
                least(lit(RUL_CAP), (col("_max_cycle") - col("time_cycles")).cast("double")),
            )
            .withColumn(
                "failure_imminent",
                when(col("rul") <= FAILURE_RUL_THRESHOLD, lit(1)).otherwise(lit(0)),
            )
            .drop("_max_cycle")
        )
        dfs.append(df)

    combined = dfs[0]
    for extra in dfs[1:]:
        combined = combined.unionByName(extra)

    return compute_rolling_features(
        combined,
        window_size=window_size,
        partition_cols=("dataset_id", "unit_id"),
    )


def load_cmapss_test_last_cycle_df(
    spark: SparkSession,
    datasets: Iterable[str] = ("FD001", "FD002", "FD003", "FD004"),
    raw_base_uri: str = RAW_CMAPSS_S3A,
    window_size: int = 5,
) -> DataFrame:
    """Load NASA C-MAPSS test_FD00X + RUL_FD00X and keep the final cycle per engine for eval."""
    dfs = []
    for ds in datasets:
        test_df = _parse_cmapss_file(spark, f"{raw_base_uri}/test_{ds}.txt", ds)
        feat_df = compute_rolling_features(
            test_df,
            window_size=window_size,
            partition_cols=("dataset_id", "unit_id"),
        )

        # Keep last cycle per unit_id in test_FD00X (matches RUL_FD00X line order)
        last_win = Window.partitionBy("dataset_id", "unit_id").orderBy(col("time_cycles").desc())
        last_df = (
            feat_df.withColumn("_rn", row_number().over(last_win))
            .filter(col("_rn") == 1)
            .drop("_rn")
        )

        # Parse RUL_FD00X (1 line per unit_id ordered 1..N)
        rul_lines = (
            spark.read.text(f"{raw_base_uri}/RUL_{ds}.txt")
            .filter(trim(col("value")) != "")
            .withColumn("_order", monotonically_increasing_id())
        )
        rul_win = Window.orderBy("_order")
        rul_df = rul_lines.select(
            row_number().over(rul_win).alias("unit_id"),
            least(lit(RUL_CAP), trim(col("value")).cast("double")).alias("rul"),
        )

        joined = (
            last_df.join(rul_df, on="unit_id", how="inner")
            .withColumn(
                "failure_imminent",
                when(col("rul") <= FAILURE_RUL_THRESHOLD, lit(1)).otherwise(lit(0)),
            )
        )
        dfs.append(joined)

    combined = dfs[0]
    for extra in dfs[1:]:
        combined = combined.unionByName(extra)
    return combined


def main() -> None:
    import argparse

    parser = argparse.ArgumentParser(
        description="Calcul des features Gold (fenetres glissantes) depuis Silver"
    )
    parser.add_argument("--window-size", type=int, default=5)
    args = parser.parse_args()

    spark = create_spark_session("MaintiPredictive-FeatureEngineering")
    silver_df = spark.read.format("delta").load(SILVER_PATH)
    gold_features = compute_rolling_features(silver_df, window_size=args.window_size)
    (
        gold_features.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(GOLD_FEATURES_PATH)
    )
    print(
        f"Gold Features ecrit ({gold_features.count()} lignes, window_size={args.window_size}) : "
        f"{GOLD_FEATURES_PATH}"
    )
    spark.stop()


if __name__ == "__main__":
    main()
