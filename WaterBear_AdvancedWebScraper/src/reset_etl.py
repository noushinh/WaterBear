"""Reset ETL output tables using the SQL script in database/reset_etl_results.sql.

Run preview only:
    python -m src.reset_etl

Run actual reset:
    python -m src.reset_etl --execute
"""

from __future__ import annotations

import argparse
import re
from pathlib import Path
from typing import Dict, List

from src.db import get_db_manager


RESET_SQL_PATH = Path(__file__).resolve().parents[1] / "database" / "reset_etl_results.sql"


def _split_sql_batches(sql_text: str) -> List[str]:
    """Split SQL text on standalone GO batch separators."""
    parts = re.split(r"(?im)^\s*GO\s*$", sql_text)
    return [part.strip() for part in parts if part.strip()]


def _table_counts() -> Dict[str, int]:
    """Return row counts for ETL output tables."""
    db = get_db_manager()
    rows = db.execute_query(
        """
        SELECT
            COALESCE(
                (
                    SELECT SUM(p.rows)
                    FROM sys.partitions p
                    WHERE p.object_id = OBJECT_ID('dbo.ScreenshotCaptures')
                        AND p.index_id IN (0, 1)
                ),
                0
            ) AS screenshot_count,
            (SELECT COUNT(*) FROM dbo.RawResults) AS raw_count,
            (SELECT COUNT(*) FROM dbo.CleanResults) AS clean_count,
            (SELECT COUNT(*) FROM dbo.TermFrequencies) AS frequency_count
        """,
        fetch=True,
    )
    row = rows[0]
    return {
        "ScreenshotCaptures": int(row[0]),
        "RawResults": int(row[1]),
        "CleanResults": int(row[2]),
        "TermFrequencies": int(row[3]),
    }


def _print_counts(title: str, counts: Dict[str, int]) -> None:
    """Print table counts in a consistent format."""
    print(title)
    for key, value in counts.items():
        print(f"- {key}: {value}")


def run_reset(execute: bool) -> None:
    """Preview or execute ETL-table reset."""
    if not RESET_SQL_PATH.exists():
        raise FileNotFoundError(f"Missing reset script: {RESET_SQL_PATH}")

    before = _table_counts()
    _print_counts("[INFO] Current ETL table counts", before)

    if not execute:
        print("[INFO] Preview mode only. Re-run with --execute to apply reset.")
        return

    sql_text = RESET_SQL_PATH.read_text(encoding="utf-8")
    batches = _split_sql_batches(sql_text)

    db = get_db_manager()
    for batch in batches:
        db.execute_query(batch, fetch=False)

    after = _table_counts()
    _print_counts("[INFO] ETL table counts after reset", after)


def main() -> None:
    """CLI entrypoint for ETL reset utility."""
    parser = argparse.ArgumentParser(description="Reset ETL output tables in SQL Server.")
    parser.add_argument(
        "--execute",
        action="store_true",
        help="Apply the reset script. Without this flag, runs in preview mode.",
    )
    args = parser.parse_args()
    run_reset(execute=args.execute)


if __name__ == "__main__":
    main()