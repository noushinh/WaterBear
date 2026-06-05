"""Run one controlled Phase 3 pipeline pass and persist a markdown report.

Run:
    python -m tests.run_controlled_phase3
"""

from __future__ import annotations

import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Tuple

# Support both invocation styles:
# - python -m tests.run_controlled_phase3
# - python tests/run_controlled_phase3.py
PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.config import SEARCH_ENGINES
from src.db import get_db_manager
from src.pipeline import process_search_term


REPORT_PATH = Path("data_storage/phase3_controlled_run_report.md")


def _table_counts() -> Dict[str, int]:
    """Return row counts for key pipeline tables."""
    db = get_db_manager()
    rows = db.execute_query(
        """
        SELECT
            (SELECT COUNT(*) FROM dbo.RawResults) AS raw_count,
            (SELECT COUNT(*) FROM dbo.CleanResults) AS clean_count,
            (SELECT COUNT(*) FROM dbo.TermFrequencies) AS freq_count
        """,
        fetch=True,
    )
    row = rows[0]
    return {
        "RawResults": int(row[0]),
        "CleanResults": int(row[1]),
        "TermFrequencies": int(row[2]),
    }


def _top_frequencies_for_term(term_id: int, limit: int = 10) -> List[Tuple[str, int]]:
    """Fetch top ranked URLs for one term ID."""
    db = get_db_manager()
    rows = db.execute_query(
        """
        SELECT TOP (?) cr.clean_url, tf.frequency_count
        FROM dbo.TermFrequencies tf
        INNER JOIN dbo.CleanResults cr ON tf.clean_url_id = cr.id
        WHERE tf.term_id = ?
        ORDER BY tf.frequency_count DESC, cr.clean_url ASC
        """,
        [limit, term_id],
        fetch=True,
    )
    return [(str(r[0]), int(r[1])) for r in rows]


def run_controlled_phase3() -> Path:
    """Execute one controlled Phase 3 run and write a markdown report."""
    db = get_db_manager()
    terms = db.fetch_search_terms()
    if not terms:
        raise RuntimeError("No terms found in SearchTerms. Seed the database first.")

    target_term_id, target_term_text = terms[0]
    selected_engine = "bing"

    # Temporarily constrain the pipeline to one engine for a controlled run.
    original_engines = dict(SEARCH_ENGINES)
    SEARCH_ENGINES.clear()
    SEARCH_ENGINES[selected_engine] = original_engines[selected_engine]

    started_at = datetime.now(tz=timezone.utc)
    before_counts = _table_counts()

    try:
        process_search_term(term_id=target_term_id, term_text=target_term_text)
    finally:
        SEARCH_ENGINES.clear()
        SEARCH_ENGINES.update(original_engines)

    ended_at = datetime.now(tz=timezone.utc)
    after_counts = _table_counts()
    deltas = {
        key: after_counts[key] - before_counts[key]
        for key in before_counts
    }
    top_rows = _top_frequencies_for_term(term_id=target_term_id, limit=10)

    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    lines: List[str] = []
    lines.append("# Phase 3 Controlled Run Report")
    lines.append("")
    lines.append(f"- Run date (UTC): {started_at.isoformat()}")
    lines.append(f"- End date (UTC): {ended_at.isoformat()}")
    lines.append(f"- Search term ID: {target_term_id}")
    lines.append(f"- Search term text: {target_term_text}")
    lines.append(f"- Engine used: {selected_engine}")
    lines.append("")
    lines.append("## Row Counts Before")
    for key, value in before_counts.items():
        lines.append(f"- {key}: {value}")
    lines.append("")
    lines.append("## Row Counts After")
    for key, value in after_counts.items():
        lines.append(f"- {key}: {value}")
    lines.append("")
    lines.append("## Delta (After - Before)")
    for key, value in deltas.items():
        lines.append(f"- {key}: {value}")
    lines.append("")
    lines.append("## Top 10 URLs by Frequency for Target Term")
    if top_rows:
        for idx, (url, freq) in enumerate(top_rows, start=1):
            lines.append(f"{idx}. {url} (frequency={freq})")
    else:
        lines.append("- No TermFrequencies rows were produced for the target term.")

    REPORT_PATH.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return REPORT_PATH


if __name__ == "__main__":
    report = run_controlled_phase3()
    print(f"[PASS] Controlled Phase 3 run complete. Report: {report}")