"""Small smoke test for SQL Server connectivity and insert flow.

Run:
    python -m tests.smoke_test_db
"""

from __future__ import annotations

import sys
from datetime import datetime, timezone
from pathlib import Path

# Support both invocation styles:
# - python -m tests.smoke_test_db
# - python tests/smoke_test_db.py
PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
	sys.path.insert(0, str(PROJECT_ROOT))

from src.db import get_db_manager


def run_smoke_test() -> None:
	"""Validate DB connectivity and basic inserts through the project DB layer."""
	db = get_db_manager()

	# 1) Connectivity check.
	result = db.execute_query("SELECT 1", fetch=True)
	if not result or int(result[0][0]) != 1:
		raise RuntimeError("Connectivity check failed: SELECT 1 did not return 1")

	timestamp = datetime.now(tz=timezone.utc).strftime("%Y%m%d%H%M%S")
	test_term = f"SMOKE_TEST_TERM_{timestamp}"

	# 2) Insert a temporary SearchTerms row.
	insert_term_sql = """
		INSERT INTO dbo.SearchTerms (term_text, group_name)
		OUTPUT INSERTED.id
		VALUES (?, ?)
	"""
	term_rows = db.execute_query(insert_term_sql, [test_term, "SmokeTest"], fetch=True)
	term_id = int(term_rows[0][0])

	# 3) Insert dependent rows using db helper functions.
	raw_id = db.insert_raw_result(term_id=term_id, engine="smoke", raw_url="https://example.com")
	clean_id = db.insert_clean_result(raw_id=raw_id, clean_url="https://example.com", is_ocr_derived=False)
	db.insert_term_frequency(clean_url_id=clean_id, term_id=term_id, frequency_count=1)
	db.insert_screenshot_capture(
		term_id=term_id,
		engine="smoke",
		search_url="https://www.google.com/search?q=smoke",
		screenshot_path="data_storage/screenshots/smoke/test.png",
		ocr_text="https://example.com",
		ocr_url_count=1,
		pyshark_url_count=0,
		total_candidate_count=1,
	)

	# 4) Verify inserts exist.
	count_sql = """
		SELECT
			(SELECT COUNT(*) FROM dbo.ScreenshotCaptures WHERE term_id = ?) AS screenshot_count,
			(SELECT COUNT(*) FROM dbo.RawResults WHERE term_id = ?) AS raw_count,
			(SELECT COUNT(*) FROM dbo.CleanResults WHERE raw_id = ?) AS clean_count,
			(SELECT COUNT(*) FROM dbo.TermFrequencies WHERE term_id = ?) AS freq_count
	"""
	counts = db.execute_query(count_sql, [term_id, term_id, raw_id, term_id], fetch=True)[0]
	screenshot_count = int(counts[0])
	raw_count = int(counts[1])
	clean_count = int(counts[2])
	freq_count = int(counts[3])

	if screenshot_count < 1 or raw_count < 1 or clean_count < 1 or freq_count < 1:
		raise RuntimeError("Insert verification failed for one or more tables")

	# 5) Cleanup temporary rows.
	db.execute_query("DELETE FROM dbo.SearchTerms WHERE id = ?", [term_id], fetch=False)

	print("[PASS] DB smoke test succeeded: connectivity + inserts + cleanup.")


if __name__ == "__main__":
	run_smoke_test()