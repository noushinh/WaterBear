"""Flask web interface for querying ranked URL results and triggering ETL pipeline."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import re
import threading
from typing import Any, Dict, List, Optional, Tuple


import os
import sys
import argparse
from flask import Flask, abort, render_template, request, jsonify, send_file

from src.db import get_db_manager
from src.pipeline import (
	REGULAR_SOURCE_WEIGHT,
	SCREENSHOT_REGULAR_MATCH_WEIGHT,
	SCREENSHOT_SOURCE_WEIGHT,
	process_search_term,
	process_search_term_screenshot,
)


app = Flask(__name__)
PROJECT_ROOT = Path(__file__).resolve().parents[2]


MIN_MEANINGFUL_WORDS = 4
PROJECT_GROUP_MARKER = "Student Groups"
PROJECT_ASSIGNMENT_TERMS = {
	"Childhood cancer morbidity rate ethnicity or race",
	"Childhood cancer early diagnosis methods",
	"Childhood cancer immunotherapy success rate",
	"Childhood cancer treatment best hospitals USA",
	"Childhood cancer treatment best hospitals Europe Asia Latin countries",
}

MEANINGFUL_WORD_STOPWORDS = {
	"and",
	"or",
	"not",
	"the",
	"a",
	"an",
	"to",
	"for",
	"with",
	"of",
	"in",
	"on",
	"at",
	"by",
	"from",
	"about",
	"into",
	"between",
	"without",
}

# URL cleaning helper constants (used by _classify_cleaning_exclusion)
TRACKING_KEYWORDS = [
	"utm_",
	"fbclid",
	"gclid",
	"utm_source",
	"utm_medium",
	"utm_campaign",
	"yclid",
]

INTERNAL_HOST_KEYWORDS = [
	"localhost",
	"127.0.0.1",
	"internal",
	"doubleclick.net",
	"google-analytics.com",
	"ads",
]

PIPELINE_STATE_LOCK = threading.Lock()
PIPELINE_STATE: Dict[str, object] = {
	"is_running": False,
	"trigger": "idle",
	"started_at": None,
	"finished_at": None,
	"total_terms": 0,
	"processed_terms": 0,
	"current_term": "",
	"failures": [],
	"summary": "No pipeline job has been started from the web UI yet.",
}

SCREENSHOT_STATE_LOCK = threading.Lock()
SCREENSHOT_STATE: Dict[str, object] = {
	"is_running": False,
	"trigger": "idle",
	"started_at": None,
	"finished_at": None,
	"total_terms": 0,
	"processed_terms": 0,
	"current_term": "",
	"failures": [],
	"summary": "No screenshot pipeline job has been started from the web UI yet.",
}

RESET_STATE_LOCK = threading.Lock()
RESET_STATE: Dict[str, object] = {
	"is_running": False,
	"total_steps": 4,
	"completed_steps": 0,
	"current_step": "",
	"started_at": None,
	"finished_at": None,
	"summary": "No reset job has been started yet.",
	"error": "",
}

PIPELINE_LOG_LOCK = threading.Lock()
PIPELINE_LOG_LINES: List[str] = []
PIPELINE_LOG_MAX_LINES = 1200

SCREENSHOT_LOG_LOCK = threading.Lock()
SCREENSHOT_LOG_LINES: List[str] = []
SCREENSHOT_LOG_MAX_LINES = 1200


def _set_pipeline_state(**updates: object) -> None:
	"""Update shared pipeline status in a thread-safe way."""
	with PIPELINE_STATE_LOCK:
		PIPELINE_STATE.update(updates)


def _get_pipeline_state() -> Dict[str, object]:
	"""Return a copy of the current pipeline status."""
	with PIPELINE_STATE_LOCK:
		return dict(PIPELINE_STATE)


def _set_screenshot_state(**updates: object) -> None:
	"""Update shared screenshot pipeline status in a thread-safe way."""
	with SCREENSHOT_STATE_LOCK:
		SCREENSHOT_STATE.update(updates)


def _get_screenshot_state() -> Dict[str, object]:
	"""Return a copy of the current screenshot pipeline status."""
	with SCREENSHOT_STATE_LOCK:
		return dict(SCREENSHOT_STATE)


def _set_reset_state(**updates: object) -> None:
	"""Update async reset status in a thread-safe way."""
	with RESET_STATE_LOCK:
		RESET_STATE.update(updates)


def _get_reset_state() -> Dict[str, object]:
	"""Return a copy of the current reset status."""
	with RESET_STATE_LOCK:
		return dict(RESET_STATE)


def _append_pipeline_log(line: str) -> None:
	"""Append one pipeline log line to in-memory buffer for live UI streaming."""
	value = (line or "").rstrip()
	if not value:
		return

	timestamp = datetime.now().strftime("%H:%M:%S")
	entry = f"[{timestamp}] {value}"

	with PIPELINE_LOG_LOCK:
		PIPELINE_LOG_LINES.append(entry)
		if len(PIPELINE_LOG_LINES) > PIPELINE_LOG_MAX_LINES:
			del PIPELINE_LOG_LINES[:-PIPELINE_LOG_MAX_LINES]


def _append_screenshot_log(line: str) -> None:
	"""Append one screenshot pipeline log line for live UI streaming."""
	value = (line or "").rstrip()
	if not value:
		return

	timestamp = datetime.now().strftime("%H:%M:%S")
	entry = f"[{timestamp}] {value}"

	with SCREENSHOT_LOG_LOCK:
		SCREENSHOT_LOG_LINES.append(entry)
		if len(SCREENSHOT_LOG_LINES) > SCREENSHOT_LOG_MAX_LINES:
			del SCREENSHOT_LOG_LINES[:-SCREENSHOT_LOG_MAX_LINES]


def _clear_pipeline_logs() -> None:
	"""Clear pipeline log buffer before starting a new run."""
	with PIPELINE_LOG_LOCK:
		PIPELINE_LOG_LINES.clear()


def _clear_screenshot_logs() -> None:
	"""Clear screenshot pipeline log buffer before a run."""
	with SCREENSHOT_LOG_LOCK:
		SCREENSHOT_LOG_LINES.clear()


def _get_pipeline_logs(limit: int = 240) -> List[str]:
	"""Get latest pipeline logs up to the requested limit."""
	safe_limit = max(20, min(1000, int(limit)))
	with PIPELINE_LOG_LOCK:
		return list(PIPELINE_LOG_LINES[-safe_limit:])


def _get_screenshot_logs(limit: int = 240) -> List[str]:
	"""Get latest screenshot pipeline logs up to the requested limit."""
	safe_limit = max(20, min(1000, int(limit)))
	with SCREENSHOT_LOG_LOCK:
		return list(SCREENSHOT_LOG_LINES[-safe_limit:])


# Track the last requested method/action per term while pipelines run so the
# UI shows the method the user selected (Standard vs Deep) and a proper
# running/completed/failed state independent of whether raw/screenshot rows
# already exist in the DB.
TERM_METHOD_LOCK = threading.Lock()
TERM_METHODS: Dict[int, Dict[str, object]] = {}


def _set_term_method(
	term_id: int,
	method: str,
	status: str,
	started_at: Optional[str] = None,
	finished_at: Optional[str] = None,
	error: Optional[str] = None,
) -> None:
	"""Store or update transient method/status info for a term (thread-safe)."""
	with TERM_METHOD_LOCK:
		TERM_METHODS[int(term_id)] = {
			"method": method,
			"status": status,
			"started_at": started_at,
			"finished_at": finished_at,
			"error": error,
		}


def _get_term_method(term_id: int) -> Optional[Dict[str, object]]:
	with TERM_METHOD_LOCK:
		info = TERM_METHODS.get(int(term_id))
		return dict(info) if info is not None else None


def _pipeline_log(line: str) -> None:
	"""Write pipeline lines to console and in-memory UI stream."""
	print(line)
	_append_pipeline_log(line)


def _screenshot_log(line: str) -> None:
	"""Write screenshot pipeline lines to console and in-memory UI stream."""
	print(line)
	_append_screenshot_log(line)


def _classify_cleaning_exclusion(raw_url: str) -> str:
	"""Return a human-readable reason when a raw URL is excluded by cleaning."""
	value = (raw_url or "").strip()
	lower = value.lower()

	if not value.startswith(("http://", "https://")):
		return "Excluded: not an absolute HTTP(S) URL"

	if any(marker in lower for marker in TRACKING_KEYWORDS):
		return "Excluded: tracking/advertising URL pattern"

	if any(marker in lower for marker in INTERNAL_HOST_KEYWORDS):
		return "Excluded: internal search-engine/link-wrapper URL"

	return "Excluded by URL normalization rules"


def _is_project_assignment_term(term_text: str, group_name: str | None) -> bool:
	"""Identify protected assignment terms that cannot be deleted via UI."""
	if term_text in PROJECT_ASSIGNMENT_TERMS:
		return True

	if group_name and PROJECT_GROUP_MARKER.lower() in group_name.lower():
		return True

	return False


def _has_active_jobs() -> bool:
	"""Return True when any long-running pipeline/reset job is active."""
	return (
		bool(_get_pipeline_state().get("is_running"))
		or bool(_get_screenshot_state().get("is_running"))
		or bool(_get_reset_state().get("is_running"))
	)


def _count_meaningful_words(term: str) -> int:
	"""Count meaningful words for assignment-style search-term validation."""
	tokens = re.findall(r"[a-zA-Z0-9]+", (term or "").lower())
	meaningful = [tok for tok in tokens if tok not in MEANINGFUL_WORD_STOPWORDS]
	return len(meaningful)


def _fetch_terms_for_pipeline_run(only_missing: bool, pipeline_mode: str = "regular") -> List[Tuple[int, str]]:
	"""Fetch terms to process in a bulk run.

	Args:
		only_missing: When true, include only terms with zero frequency rows.
		pipeline_mode: regular or screenshot mode.
	"""
	db = get_db_manager()

	if not only_missing:
		return db.fetch_search_terms()

	if pipeline_mode == "screenshot":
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

	rows = db.execute_query(
		"""
			SELECT st.id, st.term_text
			FROM dbo.SearchTerms st
			LEFT JOIN dbo.TermFrequencies tf ON tf.term_id = st.id
			GROUP BY st.id, st.term_text
			HAVING COUNT(tf.id) = 0
			ORDER BY st.id
		""",
		fetch=True,
	)

	return [(int(row[0]), str(row[1])) for row in rows]


def _run_pipeline_batch(terms: List[Tuple[int, str]], trigger: str) -> None:
	"""Process a list of terms and update shared status for the UI."""
	started_at = datetime.now(tz=timezone.utc).isoformat()
	_clear_pipeline_logs()
	_append_pipeline_log(f"[INFO] Pipeline started via trigger '{trigger}' for {len(terms)} term(s).")
	_set_pipeline_state(
		is_running=True,
		trigger=trigger,
		started_at=started_at,
		finished_at=None,
		total_terms=len(terms),
		processed_terms=0,
		current_term="",
		failures=[],
		summary=f"Running pipeline for {len(terms)} term(s)...",
	)

	failures: List[Dict[str, str]] = []

	for index, (term_id, term_text) in enumerate(terms, start=1):
		_set_pipeline_state(processed_terms=index - 1, current_term=term_text)
		_append_pipeline_log(f"[INFO] Processing term {index}/{len(terms)}: {term_text}")
		started: Optional[str] = None
		try:
			# Mark this term as running with the Standard method so the UI shows
			# the user's chosen method while work is in progress.
			started = datetime.now(tz=timezone.utc).isoformat()
			_set_term_method(term_id, "Standard (HTML)", "running", started_at=started)
			process_search_term(term_id=term_id, term_text=term_text, log_fn=_pipeline_log)
		except Exception as exc:
			failures.append({"term": term_text, "error": str(exc)[:220]})
			_append_pipeline_log(f"[WARN] Term failed '{term_text}': {exc}")
			# mark term as failed
			finished = datetime.now(tz=timezone.utc).isoformat()
			_set_term_method(term_id, "Standard (HTML)", "failed", started_at=started, finished_at=finished, error=str(exc)[:400])
		else:
			# success -- mark term as completed
			finished = datetime.now(tz=timezone.utc).isoformat()
			_set_term_method(term_id, "Standard (HTML)", "completed", started_at=started, finished_at=finished)

	finished_at = datetime.now(tz=timezone.utc).isoformat()
	summary = f"Pipeline completed: {len(terms)} term(s) processed, {len(failures)} failure(s)."
	_append_pipeline_log(f"[INFO] {summary}")
	_set_pipeline_state(
		is_running=False,
		trigger=trigger,
		finished_at=finished_at,
		total_terms=len(terms),
		processed_terms=len(terms),
		current_term="",
		failures=failures,
		summary=summary,
	)


def _run_screenshot_pipeline_batch(terms: List[Tuple[int, str]], trigger: str) -> None:
	"""Process screenshot capture pipeline for a list of terms."""
	started_at = datetime.now(tz=timezone.utc).isoformat()
	_clear_screenshot_logs()
	_append_screenshot_log(
		f"[INFO] Screenshot pipeline started via trigger '{trigger}' for {len(terms)} term(s)."
	)
	_set_screenshot_state(
		is_running=True,
		trigger=trigger,
		started_at=started_at,
		finished_at=None,
		total_terms=len(terms),
		processed_terms=0,
		current_term="",
		failures=[],
		summary=f"Running screenshot pipeline for {len(terms)} term(s)...",
	)

	failures: List[Dict[str, str]] = []
	for index, (term_id, term_text) in enumerate(terms, start=1):
		_set_screenshot_state(processed_terms=index - 1, current_term=term_text)
		_append_screenshot_log(f"[INFO] Screenshot term {index}/{len(terms)}: {term_text}")
		started: Optional[str] = None
		try:
			# Mark this term as running with the Deep (OCR) method so the UI shows
			# the user's chosen method while work is in progress.
			started = datetime.now(tz=timezone.utc).isoformat()
			_set_term_method(term_id, "Deep (OCR)", "running", started_at=started)
			process_search_term_screenshot(
				term_id=term_id,
				term_text=term_text,
				log_fn=_screenshot_log,
				enable_pyshark=True,
			)
		except Exception as exc:
			failures.append({"term": term_text, "error": str(exc)[:220]})
			_append_screenshot_log(f"[WARN] Screenshot term failed '{term_text}': {exc}")
			# mark term as failed
			finished = datetime.now(tz=timezone.utc).isoformat()
			_set_term_method(term_id, "Deep (OCR)", "failed", started_at=started, finished_at=finished, error=str(exc)[:400])
		else:
			finished = datetime.now(tz=timezone.utc).isoformat()
			_set_term_method(term_id, "Deep (OCR)", "completed", started_at=started, finished_at=finished)

	finished_at = datetime.now(tz=timezone.utc).isoformat()
	summary = (
		"Screenshot pipeline completed: "
		f"{len(terms)} term(s) processed, {len(failures)} failure(s)."
	)
	_append_screenshot_log(f"[INFO] {summary}")
	_set_screenshot_state(
		is_running=False,
		trigger=trigger,
		finished_at=finished_at,
		total_terms=len(terms),
		processed_terms=len(terms),
		current_term="",
		failures=failures,
		summary=summary,
	)


def _run_reset_job() -> None:
	"""Clear ETL output tables while exposing step-by-step progress."""
	started_at = datetime.now(tz=timezone.utc).isoformat()
	steps = [
		(
			"Deleting ScreenshotCaptures",
			"IF OBJECT_ID('dbo.ScreenshotCaptures', 'U') IS NOT NULL DELETE FROM dbo.ScreenshotCaptures",
		),
		("Deleting TermFrequencies", "DELETE FROM dbo.TermFrequencies"),
		("Deleting CleanResults", "DELETE FROM dbo.CleanResults"),
		("Deleting RawResults", "DELETE FROM dbo.RawResults"),
	]

	_set_reset_state(
		is_running=True,
		total_steps=len(steps),
		completed_steps=0,
		current_step="Preparing reset...",
		started_at=started_at,
		finished_at=None,
		summary="Reset in progress...",
		error="",
	)

	try:
		db = get_db_manager()
		for index, (label, query) in enumerate(steps, start=1):
			_set_reset_state(current_step=label, completed_steps=index - 1)
			db.execute_query(query, fetch=False)
			_set_reset_state(completed_steps=index)

		finished_at = datetime.now(tz=timezone.utc).isoformat()
		_set_reset_state(
			is_running=False,
			current_step="",
			finished_at=finished_at,
			summary="Reset completed successfully. ETL output tables are now empty.",
			error="",
		)
	except Exception as exc:
		finished_at = datetime.now(tz=timezone.utc).isoformat()
		_set_reset_state(
			is_running=False,
			finished_at=finished_at,
			summary="Reset failed.",
			error=str(exc),
		)


def _start_reset_job() -> Tuple[Dict[str, object], int]:
	"""Start an async reset job when no other long-running job is active."""
	if _has_active_jobs():
		return (
			{
				"success": False,
				"message": "Cannot reset while another pipeline/reset job is running.",
			},
			409,
		)

	thread = threading.Thread(target=_run_reset_job, daemon=True)
	thread.start()

	return (
		{
			"success": True,
			"message": "Reset started. Track progress in the reset status bar.",
		},
		202,
	)


@app.post('/start-reset-etl-clear-transients')
def start_reset_and_clear_transients():
    """Start reset and clear in-memory transient term method store."""
    # Clear transient store immediately so UI shows cleared state.
    with TERM_METHOD_LOCK:
        TERM_METHODS.clear()

    response, status_code = _start_reset_job()
    return jsonify(response), status_code


def query_ranked_results(search_term: str, limit: int = 50) -> List[Tuple[str, str, int, str, str]]:
	"""Return ranked URLs for terms matching user input.

	Args:
		search_term: User-entered term or partial term.
		limit: Max number of ranked rows to return.

	Returns:
		List of tuples: (term_text, clean_url, frequency_count, engine, pipeline_mode).
	"""
	db = get_db_manager()
	query = """
		SELECT TOP (?)
			st.term_text,
			cr.clean_url,
			tf.frequency_count,
			rr.engine,
			cr.pipeline_mode
		FROM dbo.TermFrequencies tf
		INNER JOIN dbo.CleanResults cr ON tf.clean_url_id = cr.id
		INNER JOIN dbo.RawResults rr ON cr.raw_id = rr.id
		INNER JOIN dbo.SearchTerms st ON tf.term_id = st.id
		WHERE st.term_text LIKE ?
		ORDER BY
			CASE WHEN LOWER(st.term_text) = LOWER(?) THEN 0 ELSE 1 END,
			CASE WHEN cr.pipeline_mode = 'regular' THEN 0 ELSE 1 END,
			tf.frequency_count DESC,
			cr.clean_url ASC
	"""
	rows = db.execute_query(query, [limit, f"%{search_term}%", search_term], fetch=True)
	return [
		(str(row[0]), str(row[1]), int(row[2]), str(row[3]), str(row[4]))
		for row in rows
	]


@app.get("/")
def index():
	"""Render the home search page."""
	db = get_db_manager()
	terms = db.get_all_search_terms_with_counts()

	saved_terms = [
		{
			"id": int(term_id),
			"term_text": str(term_text),
			"group_name": str(group_name),
			"result_count": int(result_count),
		}
		for term_id, term_text, group_name, result_count in terms
	]

	# Provide safe defaults for all dashboard variables
	pipeline_stats = {
		"status_count": 0,
		"clean_count": 0,
		"api_limit": 0,
	}
	error_logs = []
	dynamic_logs = []
	search_results = []

	# Provide initial pipeline states and recent logs for the dashboard
	pipeline_state = _get_pipeline_state()
	screenshot_state = _get_screenshot_state()
	pipeline_logs = _get_pipeline_logs(limit=240)
	screenshot_logs = _get_screenshot_logs(limit=240)

	# Build a term-status list combining saved terms and quick DB-derived metadata.
	# Each entry: id, name, status, type, engine, timestamp, results_link
	term_status: List[Dict[str, object]] = []
	for entry in saved_terms:
		term_id = int(entry["id"])
		term_text = str(entry["term_text"])
		result_count = int(entry.get("result_count", 0))

		# Query recent raw and screenshot rows for quick metadata (may be empty)
		raw_rows = db.get_raw_results_by_term(term_id=term_id)
		screenshot_rows = db.get_screenshot_captures(term_id=term_id)

		# Engine heuristics
		# Prefer any explicit method the user started for this term (transient),
		# otherwise fall back to heuristics based on DB rows.
		term_method_info = _get_term_method(term_id)
		engine = ""
		if term_method_info:
			engine = str(term_method_info.get("method"))
		elif screenshot_rows:
			engine = "Deep (OCR)"
		elif raw_rows:
			engine = "Standard (HTML)"

		# Type: project requirement vs user input
		term_type = "Project Req" if term_text in PROJECT_ASSIGNMENT_TERMS else "User Input"

		# Status heuristics: prefer transient method status if present; otherwise
		# infer from global pipeline state or DB rows.
		status = "Pending"
		if term_method_info and term_method_info.get("status"):
			status = str(term_method_info.get("status")).capitalize()
		else:
			failures = list(pipeline_state.get("failures") or []) if pipeline_state else []
			if any(isinstance(f, dict) and f.get("term") == term_text for f in failures):
				status = "Failed"
			elif pipeline_state and pipeline_state.get("is_running") and pipeline_state.get("current_term") == term_text:
				status = "Running"
			elif result_count > 0 or raw_rows or screenshot_rows:
				status = "Completed"
			else:
				status = "Pending"

		# Timestamp: prefer transient started/finished timestamps from term_method_info
		# otherwise pick the latest of screenshot captured_at or raw scraped_at when available
		latest_ts = None
		if term_method_info:
			# show finished timestamp when completed, otherwise show started timestamp
			if str(term_method_info.get("status")).lower() == "completed":
				latest_ts = term_method_info.get("finished_at")
			else:
				latest_ts = term_method_info.get("started_at")
		if not latest_ts:
			if screenshot_rows:
				latest_ts = screenshot_rows[0][5]  # captured_at (formatted string)
			if raw_rows:
				raw_ts = raw_rows[0][4]  # scraped_at (formatted string)
				if not latest_ts or (raw_ts and raw_ts > latest_ts):
					latest_ts = raw_ts

		term_status.append(
			{
				"id": term_id,
				"name": term_text,
				"status": status.lower(),
				"type": term_type,
				"engine": engine,
				"timestamp": latest_ts,
				"results_link": f"/raw-urls?term_id={term_id}",
				"results_count": result_count,
			}
		)

	return render_template(
		"index.html",
		min_meaningful_words=MIN_MEANINGFUL_WORDS,
		saved_terms=saved_terms,
		saved_term_texts=[entry["term_text"] for entry in saved_terms],
		pipeline_stats=pipeline_stats,
		error_logs=error_logs,
		dynamic_logs=dynamic_logs,
		term_status=term_status,
		search_results=search_results,
		pipeline_state=pipeline_state,
		screenshot_state=screenshot_state,
		pipeline_logs=pipeline_logs,
		screenshot_logs=screenshot_logs,
	)


@app.post("/results")
def results():
	"""Render ranked URL results for a submitted search term."""
	search_term = request.form.get("search_term", "").strip()
	max_results_raw = request.form.get("max_results", "50").strip()

	try:
		max_results = int(max_results_raw)
	except ValueError:
		max_results = 50

	max_results = max(30, min(100, max_results))

	if not search_term:
		return render_template(
			"results.html",
			search_term=search_term,
			max_results=max_results,
			rows=[],
			message="Please enter a search term.",
		)

	rows = query_ranked_results(search_term=search_term, limit=max_results)
	message = ""
	if not rows:
		db = get_db_manager()
		if db.search_term_exists(search_term):
			message = (
				"This term is saved but has no ranked rows yet. "
				"Run the regular or screenshot pipeline for saved terms, then refresh results."
			)
		else:
			message = (
				"No ranked URLs found. Save this term and run a pipeline first. "
				f"Use at least {MIN_MEANINGFUL_WORDS} meaningful words."
			)

	return render_template(
		"results.html",
		search_term=search_term,
		max_results=max_results,
		rows=rows,
		message=message,
	)


@app.post("/add-and-run-pipeline")
def add_and_run_pipeline():
	"""Add a new search term to the database and run the pipeline for it.

	Returns:
		JSON response with status and message.
	"""
	search_term = request.form.get("search_term", "").strip()

	if not search_term:
		return jsonify({"success": False, "message": "Search term cannot be empty."}), 400

	meaningful_word_count = _count_meaningful_words(search_term)
	if meaningful_word_count < MIN_MEANINGFUL_WORDS:
		return jsonify(
			{
				"success": False,
				"message": (
					f"Search term must contain at least {MIN_MEANINGFUL_WORDS} meaningful words "
					f"(detected {meaningful_word_count})."
				),
			}
		), 400

	if _has_active_jobs():
		return jsonify(
			{
				"success": False,
				"message": "Another pipeline/reset job is already running. Wait for completion, then try again.",
			}
		), 409

	db = get_db_manager()

	try:
		# Check if term already exists
		if db.search_term_exists(search_term):
			term_id = db.execute_query(
				"SELECT id FROM dbo.SearchTerms WHERE term_text = ?",
				[search_term],
				fetch=True,
			)[0][0]
			message = f"Search term already saved (ID: {term_id}). Running regular pipeline now..."
		else:
			# Insert new search term
			term_id = db.insert_search_term(term_text=search_term, group_name=None)
			message = f"Saved search term (ID: {term_id}) and started regular pipeline."

		# Run one-term pipeline in a background thread with shared status updates.
		# Record user's chosen method immediately so the UI reflects it.
		started_ts = datetime.now(tz=timezone.utc).isoformat()
		_set_term_method(term_id, "Standard (HTML)", "running", started_at=started_ts)

		thread = threading.Thread(
			target=_run_pipeline_batch,
			args=([(term_id, search_term)], "single-term"),
			daemon=True,
		)
		thread.start()

		return jsonify(
			{
				"success": True,
				"message": message,
				"term_id": term_id,
				"meaningful_words": meaningful_word_count,
			}
		), 202

	except Exception as e:
		return jsonify(
			{
				"success": False,
				"message": f"Error: {str(e)}",
			}
		), 500


@app.post("/add-and-run-screenshot-pipeline")
def add_and_run_screenshot_pipeline():
	"""Add a term if needed and run screenshot capture pipeline for that term."""
	search_term = request.form.get("search_term", "").strip()

	if not search_term:
		return jsonify({"success": False, "message": "Search term cannot be empty."}), 400

	meaningful_word_count = _count_meaningful_words(search_term)
	if meaningful_word_count < MIN_MEANINGFUL_WORDS:
		return jsonify(
			{
				"success": False,
				"message": (
					f"Search term must contain at least {MIN_MEANINGFUL_WORDS} meaningful words "
					f"(detected {meaningful_word_count})."
				),
			}
		), 400

	if _has_active_jobs():
		return jsonify(
			{
				"success": False,
				"message": "Another pipeline/reset job is already running. Wait for completion, then try again.",
			}
		), 409

	db = get_db_manager()

	try:
		if db.search_term_exists(search_term):
			term_id = db.execute_query(
				"SELECT id FROM dbo.SearchTerms WHERE term_text = ?",
				[search_term],
				fetch=True,
			)[0][0]
			message = f"Search term already saved (ID: {term_id}). Running screenshot pipeline now..."
		else:
			term_id = db.insert_search_term(term_text=search_term, group_name=None)
			message = f"Saved search term (ID: {term_id}) and started screenshot pipeline."

		thread = threading.Thread(
			target=_run_screenshot_pipeline_batch,
			args=([(term_id, search_term)], "single-term-screenshot"),
			daemon=True,
		)
		# Record user's chosen method immediately so the UI reflects it.
		started_ts = datetime.now(tz=timezone.utc).isoformat()
		_set_term_method(term_id, "Deep (OCR)", "running", started_at=started_ts)

		thread.start()

		return jsonify(
			{
				"success": True,
				"message": message,
				"term_id": term_id,
				"meaningful_words": meaningful_word_count,
			}
		), 202
	except Exception as exc:
		return jsonify({"success": False, "message": f"Error: {exc}"}), 500


@app.post("/add-search-term")
def add_search_term_only():
	"""Save a new search term without starting the pipeline."""
	search_term = request.form.get("search_term", "").strip()

	if not search_term:
		return jsonify({"success": False, "message": "Search term cannot be empty."}), 400

	meaningful_word_count = _count_meaningful_words(search_term)
	if meaningful_word_count < MIN_MEANINGFUL_WORDS:
		return jsonify(
			{
				"success": False,
				"message": (
					f"Search term must contain at least {MIN_MEANINGFUL_WORDS} meaningful words "
					f"(detected {meaningful_word_count})."
				),
			}
		), 400

	db = get_db_manager()

	try:
		if db.search_term_exists(search_term):
			term_id = db.execute_query(
				"SELECT id FROM dbo.SearchTerms WHERE term_text = ?",
				[search_term],
				fetch=True,
			)[0][0]
			return jsonify(
				{
					"success": True,
					"message": f"Search term already saved (ID: {term_id}).",
					"term_id": int(term_id),
					"already_exists": True,
				}
			), 200

		term_id = db.insert_search_term(term_text=search_term, group_name=None)
		return jsonify(
			{
				"success": True,
				"message": f"Saved new search term (ID: {term_id}).",
				"term_id": int(term_id),
				"already_exists": False,
			}
		), 201
	except Exception as exc:
		return jsonify({"success": False, "message": f"Error: {exc}"}), 500


@app.post("/run-saved-terms-pipeline")
def run_saved_terms_pipeline():
	"""Run pipeline for saved terms, optionally only terms with no ranked rows yet."""
	if _has_active_jobs():
		return jsonify(
			{
				"success": False,
				"message": "Another pipeline/reset job is already running.",
			}
		), 409

	only_missing_raw = request.form.get("only_missing", "true").strip().lower()
	only_missing = only_missing_raw not in {"0", "false", "no"}

	terms = _fetch_terms_for_pipeline_run(only_missing=only_missing, pipeline_mode="regular")
	if not terms:
		label = "with missing ranked rows" if only_missing else ""
		return jsonify(
			{
				"success": False,
				"message": f"No saved terms found {label}.".strip(),
			}
		), 400

	trigger = "saved-terms-missing-only" if only_missing else "saved-terms-all"
	thread = threading.Thread(
		target=_run_pipeline_batch,
		args=(terms, trigger),
		daemon=True,
	)
	thread.start()

	return jsonify(
		{
			"success": True,
			"message": f"Pipeline started for {len(terms)} saved term(s).",
			"queued_terms": len(terms),
			"only_missing": only_missing,
		}
	), 202


@app.post("/run-saved-terms-screenshot-pipeline")
def run_saved_terms_screenshot_pipeline():
	"""Run screenshot pipeline for saved terms, optionally only missing screenshot captures."""
	if _has_active_jobs():
		return jsonify(
			{
				"success": False,
				"message": "Another pipeline/reset job is already running.",
			}
		), 409

	only_missing_raw = request.form.get("only_missing", "true").strip().lower()
	only_missing = only_missing_raw not in {"0", "false", "no"}

	terms = _fetch_terms_for_pipeline_run(only_missing=only_missing, pipeline_mode="screenshot")
	if not terms:
		label = "with missing screenshot runs" if only_missing else ""
		return jsonify(
			{
				"success": False,
				"message": f"No saved terms found {label}.".strip(),
			}
		), 400

	trigger = "saved-terms-screenshot-missing-only" if only_missing else "saved-terms-screenshot-all"
	thread = threading.Thread(
		target=_run_screenshot_pipeline_batch,
		args=(terms, trigger),
		daemon=True,
	)
	thread.start()

	return jsonify(
		{
			"success": True,
			"message": f"Screenshot pipeline started for {len(terms)} saved term(s).",
			"queued_terms": len(terms),
			"only_missing": only_missing,
		}
	), 202


@app.get("/pipeline-status")
def pipeline_status():
	"""Return current async pipeline status for UI polling."""
	state = _get_pipeline_state()
	return jsonify(state), 200


@app.get("/api/ranked-results")
def api_ranked_results():
	"""Return top cleaned URLs ranked by frequency_count across all terms.

	Query params:
	- limit: number of rows to return (30, 50, or 100). Defaults to 30.
	"""
	limit_raw = request.args.get("limit", "30").strip()
	try:
		limit = int(limit_raw)
	except ValueError:
		limit = 30

	limit = max(30, min(100, limit))

	db = get_db_manager()
	try:
		# Fetch all cleaned rows with their frequency counts, then sort in Python
		clean_rows = db.get_clean_results_by_term()
		# Each row: (clean_id, raw_id, term_text, engine, clean_url, source_raw_url, scraped_at, frequency_count, pipeline_mode)
		sorted_rows = sorted(clean_rows, key=lambda r: int(r[7] or 0), reverse=True)
		top = sorted_rows[:limit]

		entries = [
			{
				"clean_id": int(r[0]),
				"term_text": r[2],
				"engine": r[3],
				"clean_url": r[4],
				"source_raw_url": r[5],
				"scraped_at": r[6],
				"frequency_count": int(r[7] or 0),
				"pipeline_mode": r[8],
			}
			for r in top
		]

		return jsonify({"rows": entries}), 200
	except Exception as exc:
		return jsonify({"rows": [], "error": str(exc)}), 500


@app.get("/pipeline-logs")
def pipeline_logs():
	"""Return recent pipeline log lines for live terminal-style rendering."""
	limit_raw = request.args.get("limit", "220").strip()
	try:
		limit = int(limit_raw)
	except ValueError:
		limit = 220

	return jsonify(
		{
			"lines": _get_pipeline_logs(limit=limit),
			"is_running": bool(_get_pipeline_state().get("is_running")),
		}
	), 200


@app.get("/screenshot-pipeline-status")
def screenshot_pipeline_status():
	"""Return current async screenshot pipeline status for UI polling."""
	state = _get_screenshot_state()
	return jsonify(state), 200


@app.get("/screenshot-pipeline-logs")
def screenshot_pipeline_logs():
	"""Return recent screenshot pipeline log lines for live rendering."""
	limit_raw = request.args.get("limit", "220").strip()
	try:
		limit = int(limit_raw)
	except ValueError:
		limit = 220

	return jsonify(
		{
			"lines": _get_screenshot_logs(limit=limit),
			"is_running": bool(_get_screenshot_state().get("is_running")),
		}
	), 200


@app.get("/reset-status")
def reset_status():
	"""Return current async reset status for UI polling."""
	state = _get_reset_state()
	return jsonify(state), 200


@app.post("/start-reset-etl")
def start_reset_etl():
	"""Start asynchronous reset of ETL tables."""
	response, status_code = _start_reset_job()
	return jsonify(response), status_code


@app.get("/search-terms")
def search_terms():
	"""Display all search terms currently in the database with result counts."""
	db = get_db_manager()
	terms = db.get_all_search_terms_with_counts()
	protected_term_ids = set()

	# Group terms by group_name
	grouped_terms = {}
	for term_id, term_text, group_name, count in terms:
		source_group_name = None if group_name == "Uncategorized" else group_name
		if _is_project_assignment_term(term_text, source_group_name):
			protected_term_ids.add(term_id)

		if group_name not in grouped_terms:
			grouped_terms[group_name] = []
		grouped_terms[group_name].append((term_id, term_text, count))

	return render_template(
		"search_terms.html",
		grouped_terms=grouped_terms,
		total_terms=len(terms),
		protected_term_ids=protected_term_ids,
	)


@app.post("/delete-saved-term")
def delete_saved_term():
	"""Delete one non-project saved search term by ID."""
	if _has_active_jobs():
		return jsonify(
			{
				"success": False,
				"message": "Cannot delete terms while pipeline/reset is running.",
			}
		), 409

	payload = request.get_json(silent=True) or request.form
	term_id_raw = payload.get("term_id") if payload else None

	try:
		term_id = int(str(term_id_raw))
	except (TypeError, ValueError):
		return jsonify({"success": False, "message": "A valid term_id is required."}), 400

	db = get_db_manager()
	term_row = db.get_search_term_by_id(term_id)
	if term_row is None:
		return jsonify({"success": False, "message": "Search term not found."}), 404

	_, term_text, group_name = term_row
	if _is_project_assignment_term(term_text, group_name):
		return jsonify(
			{
				"success": False,
				"message": "Project assignment terms are protected and cannot be deleted.",
			}
		), 403

	deleted = db.delete_search_term(term_id)
	if not deleted:
		return jsonify({"success": False, "message": "Search term was not deleted."}), 500

	return jsonify(
		{
			"success": True,
			"message": f"Deleted saved term: {term_text}",
			"deleted_term_id": term_id,
		}
	), 200


@app.post("/delete-non-project-terms")
def delete_non_project_terms():
	"""Delete all uncategorized non-project terms in one action."""
	if _has_active_jobs():
		return jsonify(
			{
				"success": False,
				"message": "Cannot delete terms while pipeline/reset is running.",
			}
		), 409

	db = get_db_manager()
	uncategorized_terms = db.get_uncategorized_search_terms()
	deletable_ids = [
		term_id
		for term_id, term_text, group_name in uncategorized_terms
		if not _is_project_assignment_term(term_text, group_name)
	]

	if not deletable_ids:
		return jsonify(
			{
				"success": False,
				"message": "No additional uncategorized terms are available to delete.",
			}
		), 400

	deleted_count = db.delete_search_terms_by_ids(deletable_ids)
	return jsonify(
		{
			"success": True,
			"message": f"Deleted {deleted_count} additional uncategorized term(s).",
			"deleted_count": deleted_count,
		}
	), 200


@app.post("/reset-database")
def reset_database():
	"""Backward-compatible alias for starting an async ETL reset job."""
	response, status_code = _start_reset_job()
	return jsonify(response), status_code


@app.get("/how-scoring-works")
def how_scoring_works():
	"""Display explanation of how frequency scoring is calculated."""
	scoring_info = {
		"title": "How Frequency Scoring Works",
		"description": (
			"Each URL is scored from on-page term frequency, then adjusted by source weighting "
			"(regular scraping is weighted higher than screenshot-only extraction)."
		),
		"scoring_algorithm": {
			"exact_phrase_weight": 10,
			"token_weight": 1,
			"explanation": (
				"Base score is (exact phrase matches × 10) + (individual word matches). "
				"Then a source multiplier is applied."
			),
			"source_weights": {
				"regular_pipeline_multiplier": REGULAR_SOURCE_WEIGHT,
				"screenshot_pipeline_multiplier": SCREENSHOT_SOURCE_WEIGHT,
				"screenshot_match_found_in_regular": SCREENSHOT_REGULAR_MATCH_WEIGHT,
			},
		},
		"stop_words": [
			"and", "or", "the", "for", "with", "into", "from", "that", "this", "rate"
		],
		"token_rules": {
			"minimum_length": "4 characters minimum per word",
			"stop_words": "Common words like 'the', 'and', 'or' are ignored",
			"case_insensitive": "Search is case-insensitive",
		},
		"example": {
			"search_term": "childhood cancer immunotherapy success rate",
			"page_content": "Childhood cancer immunotherapy showed high success rates...",
			"calculation": {
				"exact_phrase_count": 0,
				"exact_phrase_score": "0 × 10 = 0",
				"tokens": ["childhood", "cancer", "immunotherapy", "success"],
				"token_counts": {"childhood": 2, "cancer": 1, "immunotherapy": 1, "success": 2},
				"token_subtotal": "2 + 1 + 1 + 2 = 6",
				"final_score_regular": f"6 × {REGULAR_SOURCE_WEIGHT} = {int(round(6 * REGULAR_SOURCE_WEIGHT))}",
				"final_score_screenshot": (
					f"6 × {SCREENSHOT_SOURCE_WEIGHT} = {int(round(6 * SCREENSHOT_SOURCE_WEIGHT))}"
				),
			},
		},
		"ranking": "Pages are ranked highest to lowest by frequency score",
	}
	return render_template("scoring_explanation.html", scoring_info=scoring_info)


@app.get("/etl-pipeline-status")
def etl_pipeline_status():
	"""Display the ETL pipeline processing status and statistics."""
	db = get_db_manager()

	# Get cleaning statistics
	total_raw, total_clean, removed = db.get_clean_results_stats(pipeline_mode="regular")

	# Get cleaning details per term
	cleaning_details = db.get_cleaning_details(pipeline_mode="regular")
	engine_breakdown_rows = db.get_engine_contribution_by_term(pipeline_mode="regular")

	totals_by_term: Dict[int, Dict[str, int]] = {
		term_id: {"raw": raw_count, "clean": clean_count}
		for term_id, _, raw_count, clean_count in cleaning_details
	}

	engine_breakdown_by_term: Dict[int, List[Tuple[str, int, float, int, float]]] = {}
	for term_id, _term_text, engine, raw_count, clean_count in engine_breakdown_rows:
		if not engine:
			continue

		totals = totals_by_term.get(term_id, {"raw": 0, "clean": 0})
		raw_total = int(totals["raw"])
		clean_total = int(totals["clean"])
		raw_percentage = round((raw_count / raw_total) * 100, 1) if raw_total else 0.0
		clean_percentage = round((clean_count / clean_total) * 100, 1) if clean_total else 0.0

		engine_breakdown_by_term.setdefault(term_id, []).append(
			(
				engine,
				raw_count,
				raw_percentage,
				clean_count,
				clean_percentage,
			)
		)

	for term_id in list(engine_breakdown_by_term.keys()):
		engine_breakdown_by_term[term_id] = sorted(
			engine_breakdown_by_term[term_id],
			key=lambda item: (-item[1], item[0].lower()),
		)

	return render_template(
		"etl_pipeline_status.html",
		total_raw=total_raw,
		total_clean=total_clean,
		removed=removed,
		cleaning_details=cleaning_details,
		engine_breakdown_by_term=engine_breakdown_by_term,
	)


@app.get("/raw-urls")
def raw_urls():
	"""Display scraped URLs with Raw/Cleaned subcategories and cleaning audit details."""
	db = get_db_manager()
	view = request.args.get("view", "raw").strip().lower()
	if view not in {"raw", "cleaned", "screenshot"}:
		view = "raw"

	raw_results = db.get_raw_results_by_term(pipeline_mode="regular")
	clean_results = db.get_clean_results_by_term(pipeline_mode="regular")
	screenshot_clean_results = db.get_clean_results_by_term(pipeline_mode="screenshot")

	# Count by engine for both tabs.
	raw_engine_counts: Dict[str, int] = {}
	for _, _, engine, _, _, _ in raw_results:
		raw_engine_counts[engine] = raw_engine_counts.get(engine, 0) + 1

	clean_engine_counts: Dict[str, int] = {}
	for _, _, _, engine, _, _, _, _, _ in clean_results:
		clean_engine_counts[engine] = clean_engine_counts.get(engine, 0) + 1

	screenshot_engine_counts: Dict[str, int] = {}
	for _, _, _, engine, _, _, _, _, _ in screenshot_clean_results:
		screenshot_engine_counts[engine] = screenshot_engine_counts.get(engine, 0) + 1

	raw_total = len(raw_results)
	clean_total = len(clean_results)
	screenshot_total = len(screenshot_clean_results)

	raw_engine_contributions = [
		{
			"engine": engine,
			"count": count,
			"percentage": round((count / raw_total) * 100, 1) if raw_total else 0.0,
		}
		for engine, count in sorted(raw_engine_counts.items(), key=lambda item: (-item[1], item[0]))
	]

	clean_engine_contributions = [
		{
			"engine": engine,
			"count": count,
			"percentage": round((count / clean_total) * 100, 1) if clean_total else 0.0,
		}
		for engine, count in sorted(clean_engine_counts.items(), key=lambda item: (-item[1], item[0]))
	]

	screenshot_engine_contributions = [
		{
			"engine": engine,
			"count": count,
			"percentage": round((count / screenshot_total) * 100, 1) if screenshot_total else 0.0,
		}
		for engine, count in sorted(screenshot_engine_counts.items(), key=lambda item: (-item[1], item[0]))
	]

	included_raw_ids = {raw_id for _, raw_id, _, _, _, _, _, _, _ in clean_results}
	included_key_to_raw_id: Dict[Tuple[str, str, str], int] = {}

	for raw_id, term_text, engine, raw_url, _, _ in raw_results:
		if raw_id not in included_raw_ids:
			continue

		clean_candidate = prepare_clean_url(raw_url)
		if not clean_candidate:
			continue

		key = (term_text.lower(), engine.lower(), clean_candidate.lower())
		if key not in included_key_to_raw_id:
			included_key_to_raw_id[key] = raw_id

	raw_audit_rows: List[Dict[str, object]] = []
	for raw_id, term_text, engine, raw_url, date_scraped, _ in raw_results:
		clean_candidate = prepare_clean_url(raw_url)
		included = raw_id in included_raw_ids

		if included:
			reason = "Included in cleaned URLs"
		elif not clean_candidate:
			reason = _classify_cleaning_exclusion(raw_url)
		else:
			key = (term_text.lower(), engine.lower(), clean_candidate.lower())
			matched_raw_id = included_key_to_raw_id.get(key)
			if matched_raw_id is not None:
				reason = f"Excluded: duplicate normalized URL (kept raw_id {matched_raw_id})"
			else:
				reason = "Excluded by cleaning pipeline before insertion"

		raw_audit_rows.append(
			{
				"raw_id": raw_id,
				"term_text": term_text,
				"engine": engine,
				"raw_url": raw_url,
				"date_scraped": date_scraped,
				"included": included,
				"reason": reason,
			}
		)

	clean_rows = [
		{
			"clean_id": clean_id,
			"raw_id": raw_id,
			"term_text": term_text,
			"engine": engine,
			"clean_url": clean_url,
			"source_raw_url": source_raw_url,
			"date_scraped": scraped_at,
			"frequency_count": frequency_count,
		}
		for (
			clean_id,
			raw_id,
			term_text,
			engine,
			clean_url,
			source_raw_url,
			scraped_at,
			frequency_count,
			_,
		) in clean_results
	]

	screenshot_rows = [
		{
			"clean_id": clean_id,
			"raw_id": raw_id,
			"term_text": term_text,
			"engine": engine,
			"clean_url": clean_url,
			"source_raw_url": source_raw_url,
			"date_scraped": scraped_at,
			"frequency_count": frequency_count,
		}
		for (
			clean_id,
			raw_id,
			term_text,
			engine,
			clean_url,
			source_raw_url,
			scraped_at,
			frequency_count,
			_,
		) in screenshot_clean_results
	]

	return render_template(
		"raw_urls.html",
		view=view,
		raw_results=raw_audit_rows,
		clean_results=clean_rows,
		screenshot_results=screenshot_rows,
		total_urls=raw_total,
		total_clean_urls=clean_total,
		total_screenshot_urls=screenshot_total,
		raw_engine_contributions=raw_engine_contributions,
		clean_engine_contributions=clean_engine_contributions,
		screenshot_engine_contributions=screenshot_engine_contributions,
	)


@app.get("/term-audit")
def term_audit():
	"""Return JSON audit data for a single search term (used by the UI modal)."""
	term_id_raw = request.args.get("term_id")
	try:
		term_id = int(str(term_id_raw))
	except Exception:
		return jsonify({"success": False, "message": "Invalid term_id"}), 400

	db = get_db_manager()

	# Raw rows and cleaned rows for the term
	raw_rows = db.get_raw_results_by_term(term_id=term_id)
	clean_rows = db.get_clean_results_by_term(term_id=term_id)

	# Map raw_id -> cleaned info
	cleaned_by_raw: Dict[int, Dict[str, object]] = {}
	top_frequency = 0
	for (
		clean_id,
		raw_id,
		_term_text,
		engine,
		clean_url,
		source_raw_url,
		scraped_at,
		frequency_count,
		pipeline_mode,
	) in clean_rows:
		cleaned_by_raw[int(raw_id)] = {
			"clean_id": int(clean_id),
			"clean_url": str(clean_url),
			"frequency_count": int(frequency_count or 0),
			"pipeline_mode": str(pipeline_mode),
		}
		if frequency_count and int(frequency_count) > top_frequency:
			top_frequency = int(frequency_count)

	rows = []
	for raw_id, term_text, engine, raw_url, scraped_at, pipeline_mode in raw_rows:
		raw_id_i = int(raw_id)
		included = raw_id_i in cleaned_by_raw
		if included:
			clean_info = cleaned_by_raw[raw_id_i]
			clean_url = clean_info.get("clean_url")
			frequency = int(clean_info.get("frequency_count", 0))
			status = "Included"
			reason = "Included: retained during cleaning"
		else:
			clean_url = None
			frequency = 0
			status = "Excluded"
			reason = _classify_cleaning_exclusion(raw_url)

		rows.append(
			{
				"raw_id": raw_id_i,
				"raw_url": str(raw_url),
				"clean_url": clean_url,
				"engine": str(engine),
				"status": status,
				"reason": reason,
				"frequency_score": frequency,
				"scraped_at": str(scraped_at),
				"pipeline_mode": str(pipeline_mode),
			}
		)

	metadata = {
		"total_raw": len(raw_rows),
		"total_clean": len(clean_rows),
		"top_frequency_score": top_frequency,
	}

	return jsonify({"success": True, "metadata": metadata, "rows": rows}), 200


@app.get("/screenshot-library")
def screenshot_library():
	"""Display captured SERP screenshots and extraction metadata."""
	db = get_db_manager()
	rows = db.get_screenshot_captures(limit=500)

	library_rows = []
	for capture_id, term_text, engine, search_url, screenshot_path, captured_at, ocr_count, py_count, total_count in rows:
		path_obj = Path(screenshot_path)
		resolved = path_obj if path_obj.is_absolute() else (PROJECT_ROOT / path_obj)
		library_rows.append(
			{
				"capture_id": capture_id,
				"term_text": term_text,
				"engine": engine,
				"search_url": search_url,
				"screenshot_path": screenshot_path,
				"captured_at": captured_at,
				"ocr_count": ocr_count,
				"pyshark_count": py_count,
				"total_count": total_count,
				"image_exists": resolved.exists(),
			}
		)

	return render_template("screenshot_library.html", screenshot_rows=library_rows)


@app.get("/screenshot-image/<int:capture_id>")
def screenshot_image(capture_id: int):
	"""Serve one screenshot image by capture ID."""
	db = get_db_manager()
	path_value = db.get_screenshot_capture_path(capture_id)
	if not path_value:
		abort(404)

	path_obj = Path(path_value)
	resolved = path_obj if path_obj.is_absolute() else (PROJECT_ROOT / path_obj)
	if not resolved.exists() or not resolved.is_file():
		abort(404)

	return send_file(resolved)


if __name__ == "__main__":
		parser = argparse.ArgumentParser(description="Run the Flask web app.")
		parser.add_argument("--port", type=int, default=None, help="Port to run the server on.")
		args, unknown = parser.parse_known_args()

		# Priority: CLI arg > FLASK_RUN_PORT env > 5000
		port = args.port or int(os.environ.get("FLASK_RUN_PORT", 5000))

		app.run(host="127.0.0.1", port=port, debug=True)
