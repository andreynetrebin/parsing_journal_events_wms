"""Publish the current DuckDB marts to ClickHouse without rebuilding DuckDB."""
from __future__ import annotations

import argparse
from dotenv import load_dotenv

load_dotenv()
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from clickhouse_mart import ClickHouseMartPublisher
from db import JournalDB, MartDB, get_db_paths


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Publish existing DuckDB WMS marts to the configured ClickHouse tables."
    )
    parser.add_argument(
        "--force-snapshot",
        action="store_true",
        help="Replace ClickHouse marts with a fresh full snapshot from the current DuckDB marts.",
    )
    args = parser.parse_args()

    paths = get_db_paths()
    publisher = ClickHouseMartPublisher()
    try:
        # Both DuckDB databases are opened read-only: this utility never imports,
        # cleans up, or rebuilds local data.
        with JournalDB(paths["raw"], read_only=True) as raw_db, \
                MartDB(paths["mart"], read_only=True) as mart_db:
            result = publisher.publish(
                mart_db.con,
                raw_db.con,
                force_snapshot=args.force_snapshot,
            )
    finally:
        publisher.close()

    print("ClickHouse publication completed:")
    for key, value in result.items():
        print(f"  {key}: {value}")


if __name__ == "__main__":
    main()
