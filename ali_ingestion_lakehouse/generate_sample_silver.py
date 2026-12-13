"""Export a 100-row sample_silver.parquet file matching the Silver Delta contract."""

import sys
from pathlib import Path

from deltalake import DeltaTable

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from schema_config import (  # noqa: E402
    SILVER_COLUMNS,
    SILVER_PATH,
    get_minio_config,
    s3a_to_s3_uri,
)

PROJECT_ROOT = SCRIPT_DIR.parent
OUTPUT_PATH = PROJECT_ROOT / "data" / "samples" / "sample_silver.parquet"


def main() -> None:
    minio = get_minio_config()
    storage_options = {
        "AWS_ENDPOINT_URL": minio["endpoint"],
        "AWS_ACCESS_KEY_ID": minio["access_key"],
        "AWS_SECRET_ACCESS_KEY": minio["secret_key"],
        "AWS_ALLOW_HTTP": "true",
        "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
        "AWS_REGION": "us-east-1",
    }

    dt = DeltaTable(s3a_to_s3_uri(SILVER_PATH), storage_options=storage_options)
    df = dt.to_pandas()
    if df.empty:
        raise ValueError("La table Silver est vide, impossible de generer sample_silver.parquet.")

    df = (
        df[SILVER_COLUMNS]
        .sort_values(["unit_id", "time_cycles"])
        .head(100)
        .reset_index(drop=True)
    )
    df["unit_id"] = df["unit_id"].astype("int32")
    df["time_cycles"] = df["time_cycles"].astype("int32")

    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(OUTPUT_PATH, index=False)
    print(f"Echantillon Silver genere : {OUTPUT_PATH} ({len(df)} lignes, {len(df.columns)} colonnes)")


if __name__ == "__main__":
    main()
