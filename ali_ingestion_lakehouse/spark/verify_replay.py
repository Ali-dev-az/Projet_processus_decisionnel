"""Verify Kappa Replay Delta table against Bronze Delta table."""

import sys
from pathlib import Path

PARENT_DIR = Path(__file__).resolve().parent.parent
if str(PARENT_DIR) not in sys.path:
    sys.path.insert(0, str(PARENT_DIR))

from schema_config import BRONZE_PATH, REPLAY_PATH  # noqa: E402
from spark_utils import create_spark_session  # noqa: E402


def main() -> None:
    spark = create_spark_session("Verify-Kappa-Replay")

    bronze_df = spark.read.format("delta").load(BRONZE_PATH)
    replay_df = spark.read.format("delta").load(REPLAY_PATH)

    bronze_count = bronze_df.count()
    replay_count = replay_df.count()

    print("\n========== VERIFICATION KAPPA ==========")
    print(f"Nombre de lignes Bronze : {bronze_count}")
    print(f"Nombre de lignes Replay : {replay_count}")

    print("\nApercu des evenements rejoues :")
    replay_df.select(
        "unit_id",
        "time_cycles",
        "kafka_offset",
        "kafka_partition",
        "replay_timestamp",
    ).show(10, truncate=False)

    print("\n========== COMPARAISON ==========")
    if replay_count >= bronze_count and replay_count > 0:
        print("SUCCESS : l'ensemble des evenements a ete rejoue depuis Kafka.")
    elif replay_count > 0:
        print("PARTIEL : des evenements ont ete rejoues, verifiez le checkpoint ou les offsets.")
    else:
        print("ATTENTION : aucune ligne dans la table Replay.")
        raise SystemExit(1)

    spark.stop()


if __name__ == "__main__":
    main()
