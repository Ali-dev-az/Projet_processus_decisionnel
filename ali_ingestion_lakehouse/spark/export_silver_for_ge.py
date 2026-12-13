"""Optional helper exporting Silver Delta table to CSV for inspection."""

import sys
from pathlib import Path

PARENT_DIR = Path(__file__).resolve().parent.parent
if str(PARENT_DIR) not in sys.path:
    sys.path.insert(0, str(PARENT_DIR))

from schema_config import SILVER_PATH  # noqa: E402
from spark_utils import create_spark_session  # noqa: E402

EXPORT_PATH = "/opt/spark-apps/silver_validation_export"


def main() -> None:
    spark = create_spark_session("Export-Silver-For-Great-Expectations")
    print("Lecture complete de Silver...")
    df = spark.read.format("delta").load(SILVER_PATH)
    row_count = df.count()
    print(f"Nombre de lignes Silver exportees : {row_count}")

    (
        df.coalesce(1)
        .write
        .mode("overwrite")
        .option("header", "true")
        .csv(EXPORT_PATH)
    )
    print(f"Export termine : {EXPORT_PATH}")
    spark.stop()


if __name__ == "__main__":
    main()
