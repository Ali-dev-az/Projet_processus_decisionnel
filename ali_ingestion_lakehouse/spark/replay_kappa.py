"""Kappa replay job: re-reads Kafka iot.engines.telemetry from earliest into Delta Replay."""

import sys
from pathlib import Path

from pyspark.sql.functions import col, current_timestamp, from_json  # type: ignore

PARENT_DIR = Path(__file__).resolve().parent.parent
if str(PARENT_DIR) not in sys.path:
    sys.path.insert(0, str(PARENT_DIR))

from schema_config import (  # noqa: E402
    KAFKA_BOOTSTRAP_INTERNAL,
    KAFKA_TOPIC,
    KAPPA_REPLAY_CHECKPOINT,
    REPLAY_PATH,
)
from spark_utils import create_spark_session, get_kafka_telemetry_schema  # noqa: E402


def reset_replay_target_if_fresh_checkpoint(spark) -> None:
    """Clear previous Replay Delta data when starting from a fresh checkpoint."""
    hadoop_conf = spark._jsc.hadoopConfiguration()
    j_path = spark._jvm.org.apache.hadoop.fs.Path(REPLAY_PATH)
    fs = j_path.getFileSystem(hadoop_conf)
    if not Path(KAPPA_REPLAY_CHECKPOINT).exists() and fs.exists(j_path):
        fs.delete(j_path, True)
        print(f"Table Replay reinitialisee : {REPLAY_PATH}")


def main() -> None:
    spark = create_spark_session("MaintiPredictive-Kappa-Replay")
    schema = get_kafka_telemetry_schema()
    reset_replay_target_if_fresh_checkpoint(spark)

    print("========================================")
    print("DEMARRAGE DU REPLAY KAPPA (COMPLET)")
    print("========================================")
    print(f"Topic Kafka         : {KAFKA_TOPIC}")
    print("Position de lecture : earliest (tous les messages retenus)")

    kafka_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_INTERNAL)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    replay_stream = (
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
        .withColumn("replay_timestamp", current_timestamp())
    )

    query = (
        replay_stream.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", KAPPA_REPLAY_CHECKPOINT)
        .trigger(availableNow=True)
        .start(REPLAY_PATH)
    )

    print(f"Destination Delta : {REPLAY_PATH}")
    print(f"Checkpoint        : {KAPPA_REPLAY_CHECKPOINT}")
    query.awaitTermination()

    replay_count = spark.read.format("delta").load(REPLAY_PATH).count()
    print("========================================")
    print(f"REPLAY KAPPA TERMINE ({replay_count} evenements)")
    print("========================================")
    spark.stop()


if __name__ == "__main__":
    main()
