"""Shared schema, Delta paths, sensor bounds, and endpoint helpers for Ali's Lakehouse."""

import os
import socket

KAFKA_BOOTSTRAP_INTERNAL = "kafka:9092"
KAFKA_TOPIC = "iot.engines.telemetry"
MQTT_TOPIC = "sensors/engines/telemetry"

BRONZE_PATH = "s3a://lakehouse/bronze/engine_telemetry"
SILVER_PATH = "s3a://lakehouse/silver/engine_telemetry_clean"
QUARANTINE_PATH = "s3a://lakehouse/quarantine/engine_telemetry"
REPLAY_PATH = "s3a://lakehouse/replay/engine_telemetry"

BRONZE_CHECKPOINT = "/opt/spark/checkpoints/bronze"
KAPPA_REPLAY_CHECKPOINT = "/opt/spark/checkpoints/kappa_replay"

OP_SETTINGS = ["op_setting_1", "op_setting_2", "op_setting_3"]
CONSTANT_SENSORS = ["s_1", "s_5", "s_10", "s_16", "s_18", "s_19"]
ACTIVE_SENSORS = [
    "s_2", "s_3", "s_4", "s_6", "s_7",
    "s_8", "s_9", "s_11", "s_12", "s_13",
    "s_14", "s_15", "s_17", "s_20", "s_21",
]
ALL_SENSORS = [f"s_{i}" for i in range(1, 22)]

BRONZE_NUMERIC_COLUMNS = OP_SETTINGS + ALL_SENSORS
SILVER_NUMERIC_COLUMNS = OP_SETTINGS + ACTIVE_SENSORS

SILVER_COLUMNS = [
    "unit_id",
    "time_cycles",
    *OP_SETTINGS,
    *ACTIVE_SENSORS,
    "event_timestamp",
    "source_name",
]

# Physical bounds for the 15 active C-MAPSS FD001 sensors
SENSOR_BOUNDS = {
    "s_2": (500.0, 750.0),
    "s_3": (1300.0, 1800.0),
    "s_4": (1100.0, 1700.0),
    "s_6": (0.0, 100.0),
    "s_7": (100.0, 900.0),
    "s_8": (2000.0, 2700.0),
    "s_9": (7000.0, 11000.0),
    "s_11": (30.0, 70.0),
    "s_12": (100.0, 900.0),
    "s_13": (2000.0, 2700.0),
    "s_14": (7500.0, 9500.0),
    "s_15": (1.0, 20.0),
    "s_17": (250.0, 500.0),
    "s_20": (10.0, 80.0),
    "s_21": (5.0, 60.0),
}


def resolve_host(hostname: str, fallback: str = "localhost") -> str:
    """Return hostname if resolvable inside Docker network, else fallback."""
    try:
        socket.gethostbyname(hostname)
        return hostname
    except OSError:
        return fallback


def get_minio_config() -> dict:
    """Return MinIO/S3 connection settings usable from both host and containers."""
    endpoint = os.environ.get("MINIO_ENDPOINT")
    if not endpoint:
        host = resolve_host("minio", "localhost")
        endpoint = f"http://{host}:9000"
    access_key = os.environ.get(
        "MINIO_ROOT_USER", os.environ.get("AWS_ACCESS_KEY_ID", "minioadmin")
    )
    secret_key = os.environ.get(
        "MINIO_ROOT_PASSWORD", os.environ.get("AWS_SECRET_ACCESS_KEY", "minioadmin123")
    )
    return {
        "endpoint": endpoint,
        "access_key": access_key,
        "secret_key": secret_key,
    }


def s3a_to_s3_uri(s3a_uri: str) -> str:
    """Convert s3a:// URI to s3:// URI for deltalake-python."""
    return s3a_uri.replace("s3a://", "s3://", 1)
