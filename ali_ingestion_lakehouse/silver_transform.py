"""Silver transformation & Quarantine routing job (Bronze/Replay -> Silver + Quarantine)."""

import argparse
import sys
from pathlib import Path

from pyspark.sql import Window  # type: ignore
from pyspark.sql.functions import (  # type: ignore
    coalesce,
    col,
    current_timestamp,
    expr,
    isnan,
    lit,
    row_number,
    when,
)

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from schema_config import (  # noqa: E402
    ACTIVE_SENSORS,
    BRONZE_NUMERIC_COLUMNS,
    BRONZE_PATH,
    OP_SETTINGS,
    QUARANTINE_PATH,
    REPLAY_PATH,
    SENSOR_BOUNDS,
    SILVER_COLUMNS,
    SILVER_PATH,
)
from spark_utils import create_spark_session  # noqa: E402


def transform_silver(source: str = "bronze") -> None:
    """Validate Bronze/Replay records, route invalid rows to Quarantine, and write Silver."""
    spark = create_spark_session("MaintiPredictive-Silver")
    spark.conf.set("spark.sql.constraintPropagation.enabled", "false")
    source_path = REPLAY_PATH if source == "replay" else BRONZE_PATH

    print(f"\n=== Lecture de la source ({source}) : {source_path} ===")
    raw_df = spark.read.format("delta").load(source_path)
    total_count = raw_df.count()
    print(f"Nombre total de lignes lues : {total_count}")

    # Normalize replay_timestamp -> ingestion_timestamp if reading from replay table
    if "ingestion_timestamp" not in raw_df.columns and "replay_timestamp" in raw_df.columns:
        raw_df = raw_df.withColumn("ingestion_timestamp", col("replay_timestamp"))

    # Tolerant cast (try_cast for Spark 4.x ANSI mode) keeping raw columns for Quarantine
    typed_df = (
        raw_df
        .withColumn("unit_id", expr("try_cast(unit_id AS INT)"))
        .withColumn("time_cycles", expr("try_cast(time_cycles AS INT)"))
        .withColumn("event_timestamp_parsed", expr("try_cast(event_timestamp AS TIMESTAMP)"))
    )
    for c in BRONZE_NUMERIC_COLUMNS:
        typed_df = typed_df.withColumn(c, expr(f"try_cast({c} AS DOUBLE)"))

    missing_check = when(
        col("unit_id").isNull()
        | col("time_cycles").isNull()
        | col("event_timestamp_parsed").isNull()
        | col("source_name").isNull()
        | (col("source_name") == ""),
        lit("Champ obligatoire ou timestamp ISO-8601 manquant/invalide"),
    )

    invalid_id_check = when(
        (col("unit_id") <= 0) | (col("time_cycles") < 1),
        lit("Identifiant moteur (unit_id <= 0) ou cycle (< 1) invalide"),
    )

    numeric_checks = [
        when(
            col(c).isNull()
            | isnan(col(c))
            | (col(c) == float("inf"))
            | (col(c) == float("-inf")),
            lit("Valeur numerique nulle, NaN ou infinie"),
        )
        for c in BRONZE_NUMERIC_COLUMNS
    ]

    bounds_checks = [
        when(
            (col(sensor) < low) | (col(sensor) > high),
            lit("Valeur capteur hors bornes physiques"),
        )
        for sensor, (low, high) in SENSOR_BOUNDS.items()
    ]

    classified_df = typed_df.withColumn(
        "rejection_reason",
        coalesce(missing_check, invalid_id_check, *numeric_checks, *bounds_checks),
    )

    # Route ALL invalid records to Quarantine before deduplicating valid records
    invalid_df = classified_df.filter(col("rejection_reason").isNotNull())
    valid_df = classified_df.filter(col("rejection_reason").isNull())

    valid_before_dedup = valid_df.count()

    # Deterministic deduplication on (unit_id, time_cycles), keeping latest offset/ingestion
    order_cols = []
    if "ingestion_timestamp" in valid_df.columns:
        order_cols.append(col("ingestion_timestamp").desc())
    if "kafka_offset" in valid_df.columns:
        order_cols.append(col("kafka_offset").desc())
    if not order_cols:
        order_cols.append(col("unit_id").asc())

    dedup_window = Window.partitionBy("unit_id", "time_cycles").orderBy(*order_cols)
    dedup_valid_df = (
        valid_df
        .withColumn("_rn", row_number().over(dedup_window))
        .filter(col("_rn") == 1)
        .drop("_rn")
    )

    # Project exact 22-column Silver schema (drops the 6 constant sensors)
    silver_df = (
        dedup_valid_df
        .withColumn("event_timestamp", col("event_timestamp_parsed").cast("timestamp"))
        .withColumn("source_name", col("source_name").cast("string"))
        .select(*SILVER_COLUMNS)
    )

    silver_count = silver_df.count()
    quarantine_count = invalid_df.count()

    print(f"Lignes valides avant dedup : {valid_before_dedup}")
    print(f"Lignes valides Silver      : {silver_count}")
    print(f"Lignes invalides Quarant.  : {quarantine_count}")

    (
        silver_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(SILVER_PATH)
    )
    print(f"Silver enregistree : {SILVER_PATH}")

    # Always write Quarantine table (even when 0 rows) so downstream monitoring/catalog has schema
    quarantine_df = (
        invalid_df
        .drop("event_timestamp_parsed")
        .withColumn("check_timestamp", current_timestamp())
    )
    (
        quarantine_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(QUARANTINE_PATH)
    )
    print(f"Quarantine enregistree ({quarantine_count} lignes) : {QUARANTINE_PATH}")

    print("\n========== BILAN SILVER ==========")
    print(f"Source ({source})          : {total_count}")
    print(f"Valides avant dedup        : {valid_before_dedup}")
    print(f"Silver (uniques)           : {silver_count}")
    print(f"Quarantine                 : {quarantine_count}")

    spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Transformation Bronze/Replay -> Silver & Quarantine"
    )
    parser.add_argument(
        "--source",
        choices=["bronze", "replay"],
        default="bronze",
        help="Table source a transformer (bronze par defaut, ou replay pour rejeu Kappa)",
    )
    args = parser.parse_args()
    transform_silver(source=args.source)


if __name__ == "__main__":
    main()
