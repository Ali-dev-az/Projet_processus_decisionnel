"""Gold feature engineering, Spark MLlib inference (MLflow Production), and PostgreSQL sync."""

import argparse
import shutil
import sys
from pathlib import Path

import mlflow  # type: ignore
import psycopg2  # type: ignore
from mlflow.tracking import MlflowClient  # type: ignore
from pyspark.ml import PipelineModel  # type: ignore
from pyspark.ml.functions import vector_to_array  # type: ignore
from pyspark.sql.functions import (  # type: ignore
    col,
    current_timestamp,
    greatest,
    least,
    lit,
    round as spark_round,
    when,
)

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from feature_engineering import (  # noqa: E402
    FAILURE_CLASSIFIER_NAME,
    GOLD_FEATURES_PATH,
    GOLD_PREDICTIONS_PATH,
    MLFLOW_DFS_TMPDIR,
    RUL_CAP,
    RUL_REGRESSOR_NAME,
    SILVER_PATH,
    compute_rolling_features,
    create_spark_session,
    get_mlflow_tracking_uri,
    get_postgres_jdbc_config,
)


def resolve_production_version(client: MlflowClient, model_name: str) -> str:
    """Resolve the active Production model version number."""
    try:
        mv = client.get_model_version_by_alias(model_name, "Production")
        return str(mv.version)
    except Exception:
        versions = client.get_latest_versions(model_name, stages=["Production"])
        if not versions:
            raise RuntimeError(f"Aucune version Production trouvee pour {model_name}")
        return str(versions[0].version)


def sync_predictions_to_postgres(pg_df, window_size: int) -> None:
    """Idempotently sync gold_engine_predictions for a given window_size via JDBC."""
    pg = get_postgres_jdbc_config()
    conn = psycopg2.connect(
        host=pg["host"],
        port=pg["port"],
        dbname=pg["dbname"],
        user=pg["user"],
        password=pg["password"],
        connect_timeout=5,
    )
    with conn:
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM gold_engine_predictions WHERE window_size_used = %s",
                (int(window_size),),
            )
    conn.close()

    (
        pg_df.write.format("jdbc")
        .option("url", pg["url"])
        .option("dbtable", "gold_engine_predictions")
        .option("user", pg["user"])
        .option("password", pg["password"])
        .option("driver", "org.postgresql.Driver")
        .mode("append")
        .save()
    )
    print(f"Synchronisation PostgreSQL gold_engine_predictions OK (window_size={window_size}).")


def load_spark_model_from_mlflow(model_name: str, version: str) -> PipelineModel:
    """Download MLflow Production model into shared /opt/project dir for Spark cluster."""
    dst_dir = Path(MLFLOW_DFS_TMPDIR) / f"{model_name}_v{version}"
    if dst_dir.exists():
        shutil.rmtree(dst_dir)
    dst_dir.mkdir(parents=True, exist_ok=True)
    mlflow.artifacts.download_artifacts(
        artifact_uri=f"models:/{model_name}/Production",
        dst_path=str(dst_dir),
    )
    return PipelineModel.load(f"file://{dst_dir}/sparkml")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Feature engineering Gold + Inference MLlib + Sync PostgreSQL"
    )
    parser.add_argument("--window-size", type=int, default=5)
    args = parser.parse_args()

    spark = create_spark_session("MaintiPredictive-Gold-Inference")
    tracking_uri = get_mlflow_tracking_uri()
    mlflow.set_tracking_uri(tracking_uri)
    client = MlflowClient(tracking_uri=tracking_uri)

    print(f"Lecture Silver : {SILVER_PATH}")
    silver_df = spark.read.format("delta").load(SILVER_PATH)
    silver_count = silver_df.count()
    print(f"Lignes Silver lues : {silver_count}")

    print(f"Calcul des features glissantes (window_size={args.window_size})...")
    features_df = compute_rolling_features(silver_df, window_size=args.window_size).cache()
    (
        features_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(GOLD_FEATURES_PATH)
    )
    print(f"Gold Features enregistre : {GOLD_FEATURES_PATH}")

    reg_version = resolve_production_version(client, RUL_REGRESSOR_NAME)
    cls_version = resolve_production_version(client, FAILURE_CLASSIFIER_NAME)
    model_version_tag = f"reg_v{reg_version}_cls_v{cls_version}"
    print(f"Chargement des modeles Production depuis {tracking_uri} ({model_version_tag})...")

    reg_model = load_spark_model_from_mlflow(RUL_REGRESSOR_NAME, reg_version)
    cls_model = load_spark_model_from_mlflow(FAILURE_CLASSIFIER_NAME, cls_version)

    reg_scored = (
        reg_model.transform(features_df)
        .withColumn(
            "predicted_rul",
            spark_round(greatest(lit(0.0), least(lit(RUL_CAP), col("prediction"))), 2),
        )
        .drop("raw_features", "features", "prediction")
    )

    cls_scored = (
        cls_model.transform(reg_scored)
        .withColumn("classifier_prediction", col("prediction").cast("short"))
        .withColumn(
            "classifier_failure_prob",
            spark_round(vector_to_array(col("probability"))[1], 4),
        )
        .drop("raw_features", "features", "rawPrediction", "probability", "prediction")
    )

    predictions_df = (
        cls_scored
        .withColumn(
            "failure_imminent",
            when(col("predicted_rul") <= 15.0, lit(1)).otherwise(lit(0)).cast("short"),
        )
        .withColumn(
            "criticality_level",
            when(col("predicted_rul") <= 15.0, lit("CRITIQUE"))
            .when(col("predicted_rul") <= 40.0, lit("VIGILANCE"))
            .otherwise(lit("NORMAL")),
        )
        .withColumn("model_version", lit(model_version_tag))
        .withColumn("prediction_timestamp", current_timestamp())
        .select(
            "unit_id",
            "time_cycles",
            "event_timestamp",
            "predicted_rul",
            "failure_imminent",
            "criticality_level",
            "window_size_used",
            "model_version",
            "prediction_timestamp",
            "classifier_prediction",
            "classifier_failure_prob",
        )
        .cache()
    )

    (
        predictions_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(GOLD_PREDICTIONS_PATH)
    )
    pred_count = predictions_df.count()
    print(f"Gold Predictions enregistre ({pred_count} lignes) : {GOLD_PREDICTIONS_PATH}")

    predictions_df.groupBy("criticality_level").count().show()

    pg_df = predictions_df.select(
        "unit_id",
        "time_cycles",
        "event_timestamp",
        "predicted_rul",
        "failure_imminent",
        "criticality_level",
        "window_size_used",
        "model_version",
        "prediction_timestamp",
    )
    sync_predictions_to_postgres(pg_df, args.window_size)

    spark.stop()


if __name__ == "__main__":
    main()
