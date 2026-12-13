"""Spark Structured Streaming job ingesting Kafka telemetry into Delta Lake Bronze."""

import argparse
import sys
from pathlib import Path

from pyspark.sql.functions import col, current_timestamp, from_json  # type: ignore

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from schema_config import (  # noqa: E402
    BRONZE_CHECKPOINT,
    BRONZE_PATH,
    KAFKA_BOOTSTRAP_INTERNAL,
    KAFKA_TOPIC,
)
from spark_utils import create_spark_session, get_kafka_telemetry_schema  # noqa: E402


def run_bronze_stream(
    available_now: bool = False,
    output_path: str = BRONZE_PATH,
    checkpoint_path: str = BRONZE_CHECKPOINT,
    timestamp_col: str = "ingestion_timestamp",
) -> None:
    """Read iot.engines.telemetry from Kafka and persist raw events to Delta Lake."""
    spark = create_spark_session("MaintiPredictive-Bronze")
    schema = get_kafka_telemetry_schema()

    kafka_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_INTERNAL)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    bronze_stream = (
        kafka_stream
        .select(
            col("value").cast("string").alias("raw_value"),
            col("key").cast("string").alias("kafka_key"),
            col("offset").cast("long").alias("kafka_offset"),
            col("partition").cast("int").alias("kafka_partition"),
            col("timestamp").alias("kafka_timestamp"),
        )
        .withColumn("data", from_json(col("raw_value"), schema))
        .select(
            "data.*",
            "raw_value",
            "kafka_key",
            "kafka_offset",
            "kafka_partition",
            "kafka_timestamp",
        )
        .withColumn(timestamp_col, current_timestamp())
    )

    writer = (
        bronze_stream.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_path)
    )
    if available_now:
        writer = writer.trigger(availableNow=True)

    query = writer.start(output_path)

    print("Streaming Bronze demarre.")
    print(f"Topic Kafka  : {KAFKA_TOPIC}")
    print(f"Destination  : {output_path}")
    print(f"Checkpoint   : {checkpoint_path}")
    print(f"Mode         : {'availableNow (batch)' if available_now else 'continu'}")

    query.awaitTermination()
    if available_now:
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Ingestion Spark Structured Streaming Kafka -> Delta Bronze"
    )
    parser.add_argument(
        "--available-now",
        action="store_true",
        help="Traite tous les messages Kafka disponibles puis s'arrete",
    )
    args = parser.parse_args()
    run_bronze_stream(available_now=args.available_now)


if __name__ == "__main__":
    main()
