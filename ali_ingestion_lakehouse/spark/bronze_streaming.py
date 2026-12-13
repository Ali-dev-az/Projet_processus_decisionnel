"""Thin wrapper delegating to ali_ingestion_lakehouse/bronze_streaming.py."""

import sys
from pathlib import Path

PARENT_DIR = Path(__file__).resolve().parent.parent
if str(PARENT_DIR) not in sys.path:
    sys.path.insert(0, str(PARENT_DIR))

from bronze_streaming import main  # noqa: E402

if __name__ == "__main__":
    main()
