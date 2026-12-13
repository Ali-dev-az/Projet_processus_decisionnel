"""Verify Bronze Delta table contents and schema."""

import sys
from pathlib import Path

PARENT_DIR = Path(__file__).resolve().parent.parent
if str(PARENT_DIR) not in sys.path:
    sys.path.insert(0, str(PARENT_DIR))

from schema_config import BRONZE_PATH  # noqa: E402
from spark_utils import create_spark_session  # noqa: E402


def main() -> None:
    spark = create_spark_session("Verify-Bronze")
    df = spark.read.format("delta").load(BRONZE_PATH)

    print("\n=== Nombre total d'evenements Bronze ===")
    print(df.count())

    print("\n=== Nombre de moteurs distincts ===")
    print(df.select("unit_id").distinct().count())

    print("\n=== Schema de la table Bronze ===")
    df.printSchema()

    print("\n=== Echantillon des evenements ===")
    df.select(
        "unit_id",
        "time_cycles",
        "source_name",
        "kafka_offset",
        "ingestion_timestamp",
    ).show(10, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
