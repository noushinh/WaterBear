"""CLI runner for screenshot pipeline over saved search terms."""

from __future__ import annotations

import argparse
import os
from pathlib import Path
from typing import List, Tuple

from src.db import get_db_manager
from src.pipeline import process_search_term_screenshot


def _fetch_terms(only_missing: bool) -> List[Tuple[int, str]]:
	"""Fetch all terms or only terms without screenshot captures yet."""
	db = get_db_manager()

	if not only_missing:
		return db.fetch_search_terms()

	rows = db.execute_query(
		"""
			SELECT st.id, st.term_text
			FROM dbo.SearchTerms st
			LEFT JOIN dbo.ScreenshotCaptures sc ON sc.term_id = st.id
			GROUP BY st.id, st.term_text
			HAVING COUNT(sc.id) = 0
			ORDER BY st.id
		""",
		fetch=True,
	)
	return [(int(row[0]), str(row[1])) for row in rows]


def _build_parser() -> argparse.ArgumentParser:
	"""Build CLI argument parser."""
	parser = argparse.ArgumentParser(
		description="Run screenshot pipeline for saved search terms.",
	)
	parser.add_argument(
		"--only-missing",
		action="store_true",
		help="Run only terms with zero ScreenshotCaptures rows.",
	)
	parser.add_argument(
		"--limit",
		type=int,
		default=0,
		help="Process at most N terms (0 means no limit).",
	)
	parser.add_argument(
		"--disable-pyshark",
		action="store_true",
		help="Disable PyShark capture for this run.",
	)
	parser.add_argument(
		"--pyshark-interface",
		default=os.getenv("PYSHARK_INTERFACE", "").strip(),
		help="Optional packet-capture interface name (default from PYSHARK_INTERFACE).",
	)
	parser.add_argument(
		"--screenshot-root",
		default=str(Path("data_storage") / "screenshots"),
		help="Directory for screenshot artifacts.",
	)
	return parser


def main() -> int:
	"""Run screenshot pipeline for selected saved search terms."""
	args = _build_parser().parse_args()

	terms = _fetch_terms(only_missing=bool(args.only_missing))
	if args.limit and args.limit > 0:
		terms = terms[: args.limit]

	if not terms:
		label = "missing screenshot captures" if args.only_missing else "saved terms"
		print(f"[INFO] No {label} found to process.")
		return 0

	enable_pyshark = not bool(args.disable_pyshark)
	pyshark_interface = (args.pyshark_interface or "").strip() or None
	root = Path(args.screenshot_root)

	failures: List[Tuple[int, str, str]] = []
	for index, (term_id, term_text) in enumerate(terms, start=1):
		print(f"[INFO] Screenshot term {index}/{len(terms)} (id={term_id}): {term_text}")
		try:
			process_search_term_screenshot(
				term_id=term_id,
				term_text=term_text,
				screenshot_root=root,
				enable_pyshark=enable_pyshark,
				pyshark_interface=pyshark_interface,
				log_fn=print,
			)
		except Exception as exc:
			failures.append((term_id, term_text, str(exc)))
			print(f"[WARN] Screenshot term failed id={term_id}: {exc}")

	print(
		"[INFO] Screenshot saved-terms run complete: "
		f"processed={len(terms)} failures={len(failures)}"
	)

	if failures:
		for term_id, term_text, message in failures:
			print(f"[WARN] Failure detail id={term_id} term='{term_text}': {message}")
		return 1

	return 0


if __name__ == "__main__":
	raise SystemExit(main())
