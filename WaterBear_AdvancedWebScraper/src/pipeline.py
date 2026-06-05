"""Main ETL pipeline for scraping, cleaning, and loading frequency results."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Callable, List

import requests
from bs4 import BeautifulSoup

from src.config import SEARCH_ENGINES
from src.db import get_db_manager
from src.scraper.cleaner import clean_urls, prepare_clean_url
from src.scraper.engine import SearchEngineScraper
from src.scraper.screenshot_capture import capture_search_results_screenshot


STOP_WORDS = {
	"and",
	"or",
	"the",
	"for",
	"with",
	"into",
	"from",
	"that",
	"this",
	"rate",
}

JINA_PROXY_PREFIX = "https://r.jina.ai/http://"
REGULAR_SOURCE_WEIGHT = 1.25
SCREENSHOT_SOURCE_WEIGHT = 0.78
SCREENSHOT_REGULAR_MATCH_WEIGHT = 1.1


def _build_jina_proxy_url(url: str) -> str:
	"""Wrap a URL with r.jina.ai for text fallback when direct fetch is blocked."""
	value = (url or "").strip()
	if value.startswith("https://"):
		value = value[len("https://"):]
	elif value.startswith("http://"):
		value = value[len("http://"):]
	return f"{JINA_PROXY_PREFIX}{value}"


def fetch_page_text(url: str, timeout: int = 15) -> str:
	"""Download a page and return visible text content.

	Uses lightweight retries with alternate browser headers and a text fallback
	for sites that frequently return 403/429 to direct scripted requests.
	"""
	header_profiles = [
		{
			"User-Agent": (
				"Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
				"AppleWebKit/537.36 (KHTML, like Gecko) "
				"Chrome/123.0.0.0 Safari/537.36"
			),
			"Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
			"Accept-Language": "en-US,en;q=0.9",
		},
		{
			"User-Agent": (
				"Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:124.0) "
				"Gecko/20100101 Firefox/124.0"
			),
			"Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
			"Accept-Language": "en-US,en;q=0.8",
			"Cache-Control": "no-cache",
		},
	]

	last_error: Exception | None = None

	for headers in header_profiles:
		try:
			response = requests.get(url, headers=headers, timeout=timeout)
			response.raise_for_status()
			soup = BeautifulSoup(response.text, "html.parser")
			text = soup.get_text(separator=" ", strip=True)
			if text:
				return text
		except Exception as exc:
			last_error = exc

	try:
		proxy_response = requests.get(
			_build_jina_proxy_url(url),
			headers={
				"User-Agent": "AdvancedWebScraper/1.0",
				"Accept": "text/plain, text/markdown;q=0.9,*/*;q=0.8",
			},
			timeout=timeout,
		)
		proxy_response.raise_for_status()
		text = (proxy_response.text or "").strip()
		if text:
			return text
	except Exception as exc:
		last_error = exc

	if last_error:
		raise last_error

	raise RuntimeError("Could not fetch page text.")


def count_term_frequency(
	text: str,
	term: str,
	pipeline_mode: str = "regular",
	matched_regular_url: bool = False,
) -> int:
	"""Compute ranking score using exact phrase and token-level matches.

	The exact phrase is heavily weighted when found. If exact phrase frequency is
	low, token counts still contribute to produce more useful ordering.
	"""
	if not term.strip():
		return 0

	text_lower = text.lower()
	term_lower = term.lower().strip()

	exact_count = text_lower.count(term_lower)
	tokens = [
		tok
		for tok in re.findall(r"[a-z0-9]+", term_lower)
		if len(tok) >= 4 and tok not in STOP_WORDS
	]

	if not tokens:
		base_score = exact_count
	else:
		token_count = sum(text_lower.count(tok) for tok in tokens)
		base_score = (exact_count * 10) + token_count

	if pipeline_mode == "screenshot":
		weight = SCREENSHOT_SOURCE_WEIGHT
		if matched_regular_url:
			weight = SCREENSHOT_REGULAR_MATCH_WEIGHT
	else:
		weight = REGULAR_SOURCE_WEIGHT

	return max(0, int(round(base_score * weight)))


def process_search_term(
	term_id: int,
	term_text: str,
	log_fn: Callable[[str], None] | None = None,
) -> None:
	"""Run scraper + transform + load workflow for one search term."""
	db = get_db_manager()
	engines: List[str] = list(SEARCH_ENGINES.keys())
	log = log_fn or print

	for engine_name in engines:
		try:
			scraper = SearchEngineScraper(
				search_term=term_text,
				engine_name=engine_name,
				log_fn=log,
			)
			raw_urls = scraper.fetch_raw_urls()
		except Exception as exc:
			log(f"[WARN] Skipping engine '{engine_name}' for term '{term_text}': {exc}")
			continue

		if not raw_urls:
			log(f"[INFO] Engine '{engine_name}' returned 0 raw URLs for term '{term_text}'.")
			continue

		cleaned_urls = clean_urls(raw_urls)
		cleaned_url_set = set(cleaned_urls)
		raw_id_by_clean_url: dict[str, int] = {}

		for raw_url in raw_urls:
			try:
				raw_id = db.insert_raw_result(
					term_id=term_id,
					engine=engine_name,
					raw_url=raw_url,
					pipeline_mode="regular",
				)
			except Exception as exc:
				log(f"[WARN] Could not insert raw URL '{raw_url}': {exc}")
				continue

			clean_candidate = prepare_clean_url(raw_url)
			if not clean_candidate:
				continue
			if clean_candidate not in cleaned_url_set:
				continue
			if clean_candidate not in raw_id_by_clean_url:
				raw_id_by_clean_url[clean_candidate] = raw_id

		for clean_url in cleaned_urls:
			raw_id = raw_id_by_clean_url.get(clean_url)
			if raw_id is None:
				continue

			try:
				clean_id = db.insert_clean_result(
					raw_id=raw_id,
					clean_url=clean_url,
					is_ocr_derived=False,
					pipeline_mode="regular",
				)
			except Exception as exc:
				log(f"[WARN] Could not insert clean URL '{clean_url}': {exc}")
				continue

			try:
				page_text = fetch_page_text(clean_url)
				frequency = count_term_frequency(
					page_text,
					term_text,
					pipeline_mode="regular",
				)
			except Exception as exc:
				log(f"[WARN] Could not fetch/count URL '{clean_url}': {exc}")
				frequency = 0

			try:
				db.insert_term_frequency(clean_url_id=clean_id, term_id=term_id, frequency_count=frequency)
			except Exception as exc:
				log(f"[WARN] Could not insert term frequency for '{clean_url}': {exc}")


def process_search_term_screenshot(
	term_id: int,
	term_text: str,
	log_fn: Callable[[str], None] | None = None,
	screenshot_root: str | Path = Path("data_storage") / "screenshots",
	enable_pyshark: bool = True,
	pyshark_interface: str | None = None,
) -> None:
	"""Run screenshot capture + OCR extraction workflow for one search term."""
	db = get_db_manager()
	engines: List[str] = list(SEARCH_ENGINES.keys())
	log = log_fn or print
	root_path = Path(screenshot_root)

	for engine_name in engines:
		try:
			capture = capture_search_results_screenshot(
				search_term=term_text,
				engine_name=engine_name,
				output_root=root_path,
				enable_pyshark=enable_pyshark,
				pyshark_interface=pyshark_interface,
				log_fn=log,
			)
		except Exception as exc:
			log(f"[WARN] Screenshot capture failed for engine '{engine_name}' term '{term_text}': {exc}")
			continue

		candidate_urls = capture.candidate_urls

		try:
			db.insert_screenshot_capture(
				term_id=term_id,
				engine=engine_name,
				search_url=capture.search_url,
				screenshot_path=capture.screenshot_path,
				ocr_text=capture.ocr_text,
				ocr_url_count=len(capture.ocr_urls),
				pyshark_url_count=len(capture.pyshark_urls),
				total_candidate_count=len(candidate_urls),
			)
		except Exception as exc:
			log(f"[WARN] Could not insert screenshot capture metadata: {exc}")

		if not candidate_urls:
			log(
				f"[INFO] Screenshot extraction for '{engine_name}' returned 0 candidate URLs "
				f"for term '{term_text}'."
			)
			continue

		cleaned_urls = clean_urls(candidate_urls)
		cleaned_url_set = set(cleaned_urls)
		raw_id_by_clean_url: dict[str, int] = {}

		for raw_url in candidate_urls:
			try:
				raw_id = db.insert_raw_result(
					term_id=term_id,
					engine=f"{engine_name}-screenshot",
					raw_url=raw_url,
					pipeline_mode="screenshot",
				)
			except Exception as exc:
				log(f"[WARN] Could not insert screenshot raw URL '{raw_url}': {exc}")
				continue

			clean_candidate = prepare_clean_url(raw_url)
			if not clean_candidate:
				continue
			if clean_candidate not in cleaned_url_set:
				continue
			if clean_candidate not in raw_id_by_clean_url:
				raw_id_by_clean_url[clean_candidate] = raw_id

		for clean_url in cleaned_urls:
			raw_id = raw_id_by_clean_url.get(clean_url)
			if raw_id is None:
				continue

			try:
				clean_id = db.insert_clean_result(
					raw_id=raw_id,
					clean_url=clean_url,
					is_ocr_derived=True,
					pipeline_mode="screenshot",
				)
			except Exception as exc:
				log(f"[WARN] Could not insert screenshot clean URL '{clean_url}': {exc}")
				continue

			try:
				page_text = fetch_page_text(clean_url)
				is_regular_match = db.clean_url_exists_for_term(
					term_id=term_id,
					clean_url=clean_url,
					pipeline_mode="regular",
				)
				frequency = count_term_frequency(
					page_text,
					term_text,
					pipeline_mode="screenshot",
					matched_regular_url=is_regular_match,
				)
			except Exception as exc:
				log(f"[WARN] Could not fetch/count screenshot URL '{clean_url}': {exc}")
				frequency = 0

			try:
				db.insert_term_frequency(clean_url_id=clean_id, term_id=term_id, frequency_count=frequency)
			except Exception as exc:
				log(f"[WARN] Could not insert screenshot term frequency for '{clean_url}': {exc}")


def run_pipeline(log_fn: Callable[[str], None] | None = None) -> None:
	"""Execute Phase 3 ETL pipeline for all configured search terms."""
	db = get_db_manager()
	search_terms = db.fetch_search_terms()
	log = log_fn or print

	if not search_terms:
		log("[INFO] No search terms found. Seed the database first.")
		return

	for term_id, term_text in search_terms:
		log(f"[INFO] Processing term #{term_id}: {term_text}")
		process_search_term(term_id=term_id, term_text=term_text, log_fn=log)

	log("[INFO] Pipeline run complete.")


if __name__ == "__main__":
	run_pipeline()
