"""Analytical Spark SQL CUBE over Gold Predictions and PostgreSQL sync for Superset."""

import argparse
import sys
from pathlib import Path

import psycopg2  # type: ignore
from pyspark.sql.functions import col  # type: ignore

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from feature_engineering import (  # noqa: E402
    GOLD_CUBE_PATH,
    GOLD_PREDICTIONS_PATH,
    create_spark_session,
    get_postgres_jdbc_config,
)


def sync_cube_to_postgres(cube_df, window_size: int) -> None:
    """Idempotently sync gold_cube_fleet_health for a given window_size via JDBC."""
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
                "DELETE FROM gold_cube_fleet_health WHERE window_size_used = %s",
                (int(window_size),),
            )
    conn.close()

    (
        cube_df.write.format("jdbc")
        .option("url", pg["url"])
        .option("dbtable", "gold_cube_fleet_health")
        .option("user", pg["user"])
        .option("password", pg["password"])
        .option("driver", "org.postgresql.Driver")
        .mode("append")
        .save()
    )
    print(f"Synchronisation PostgreSQL gold_cube_fleet_health OK (window_size={window_size}).")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Construction du Cube analytique Spark SQL sur Gold Predictions"
    )
    parser.add_argument("--window-size", type=int, default=5)
    args = parser.parse_args()

    spark = create_spark_session("MaintiPredictive-Gold-Cube-SparkSQL")
    preds_df = (
        spark.read.format("delta")
        .load(GOLD_PREDICTIONS_PATH)
        .filter(col("window_size_used") == int(args.window_size))
    )

    if preds_df.count() == 0:
        raise ValueError(
            f"Aucune prediction trouvee dans {GOLD_PREDICTIONS_PATH} pour window_size={args.window_size}"
        )

    preds_df.createOrReplaceTempView("gold_predictions_view")

    cube_query = f"""
    SELECT
        criticality_level,
        cycle_bucket,
        CAST({int(args.window_size)} AS INT) AS window_size_used,
        CAST(COUNT(DISTINCT unit_id) AS INT) AS engine_count,
        ROUND(AVG(predicted_rul), 2) AS avg_predicted_rul,
        ROUND(MIN(predicted_rul), 2) AS min_predicted_rul,
        CAST(COUNT(DISTINCT CASE WHEN failure_imminent = 1 THEN unit_id END) AS INT) AS imminent_failure_count,
        ROUND(
            100.0 * (
                COUNT(DISTINCT unit_id)
                - COUNT(DISTINCT CASE WHEN failure_imminent = 1 THEN unit_id END)
            ) / NULLIF(COUNT(DISTINCT unit_id), 0),
            2
        ) AS fleet_availability_pct,
        current_timestamp() AS computed_at
    FROM (
        SELECT
            unit_id,
            predicted_rul,
            failure_imminent,
            criticality_level,
            CASE
                WHEN time_cycles <= 50 THEN '0-50'
                WHEN time_cycles <= 100 THEN '51-100'
                ELSE '100+'
            END AS cycle_bucket
        FROM gold_predictions_view
    ) t
    GROUP BY CUBE (criticality_level, cycle_bucket)
    ORDER BY criticality_level NULLS LAST, cycle_bucket NULLS LAST
    """

    cube_df = spark.sql(cube_query).cache()
    (
        cube_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(GOLD_CUBE_PATH)
    )
    print(f"Cube analytique Delta enregistre ({cube_df.count()} lignes) : {GOLD_CUBE_PATH}")
    cube_df.show(30, truncate=False)

    sync_cube_to_postgres(cube_df, args.window_size)
    spark.stop()


if __name__ == "__main__":
    main()
