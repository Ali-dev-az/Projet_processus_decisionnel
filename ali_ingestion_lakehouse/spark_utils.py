"""Shared PySpark session factory and telemetry schema helpers."""

from pyspark.sql import SparkSession  # type: ignore
from pyspark.sql.types import (  # type: ignore
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from schema_config import get_minio_config


def create_spark_session(app_name: str) -> SparkSession:
    """Build a SparkSession configured for Delta Lake and MinIO S3A."""
    minio = get_minio_config()
    spark = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.hadoop.fs.s3a.endpoint", minio["endpoint"])
        .config("spark.hadoop.fs.s3a.access.key", minio["access_key"])
        .config("spark.hadoop.fs.s3a.secret.key", minio["secret_key"])
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def get_kafka_telemetry_schema() -> StructType:
    """Return the exact 28-field JSON schema for iot.engines.telemetry."""
    fields = [
        StructField("unit_id", IntegerType(), True),
        StructField("time_cycles", IntegerType(), True),
    ]
    fields += [StructField(f"op_setting_{i}", DoubleType(), True) for i in range(1, 4)]
    fields += [StructField(f"s_{i}", DoubleType(), True) for i in range(1, 22)]
    fields += [
        StructField("event_timestamp", StringType(), True),
        StructField("source_name", StringType(), True),
    ]
    return StructType(fields)
