"""Screenshot-based URL extraction with OCR and optional PyShark capture."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime, timezone
import os
from pathlib import Path
import re
import threading
import textwrap
import time
from typing import Callable, List
from urllib.parse import quote_plus

from bs4 import BeautifulSoup
from bs4.element import Tag
from PIL import Image, ImageDraw, ImageFont
import requests
from selenium import webdriver
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.chrome.service import Service
from webdriver_manager.chrome import ChromeDriverManager

try:
	import pyshark  # type: ignore
except Exception:  # pragma: no cover - optional dependency at runtime
	pyshark = None

from src.config import SEARCH_ENGINES
from src.scraper.engine import SearchEngineScraper
from src.scraper.ocr import extract_text_from_image, extract_urls_from_text


DEFAULT_SCREENSHOT_ROOT = Path("data_storage") / "screenshots"
DEFAULT_BROWSER_WAIT_SECONDS = 3.0
DEFAULT_PYSHARK_TIMEOUT_SECONDS = 6.0
CHROME_BINARY_ENV = os.getenv("CHROME_BINARY_PATH", "").strip()
CHROMEDRIVER_ENV = os.getenv("CHROMEDRIVER_PATH", "").strip()
CHROME_BINARY_CANDIDATES = (
	Path("/usr/bin/chromium"),
	Path("/usr/bin/chromium-browser"),
	Path("/usr/bin/google-chrome"),
	Path("/opt/google/chrome/chrome"),
	Path("C:/Program Files/Google/Chrome/Application/chrome.exe"),
	Path("C:/Program Files (x86)/Google/Chrome/Application/chrome.exe"),
)
CHROMEDRIVER_CANDIDATES = (
	Path("/usr/bin/chromedriver"),
	Path("/usr/local/bin/chromedriver"),
	Path("C:/WebDriver/bin/chromedriver.exe"),
)


def _resolve_existing_path(raw_path: str) -> Path | None:
	"""Return a Path when the input is non-empty and exists on disk."""
	if not raw_path:
		return None

	path_obj = Path(raw_path)
	if path_obj.exists():
		return path_obj

	return None


@dataclass
class ScreenshotCaptureResult:
	"""Container for one screenshot-capture extraction pass."""

	engine: str
	search_url: str
	screenshot_path: str
	ocr_text: str
	ocr_urls: List[str]
	html_urls: List[str]
	pyshark_urls: List[str]

	@property
	def candidate_urls(self) -> List[str]:
		"""Combined deduplicated URL candidates from OCR/HTML/PyShark."""
		seen = set()
		combined: List[str] = []
		for value in self.ocr_urls + self.html_urls + self.pyshark_urls:
			if value in seen:
				continue
			seen.add(value)
			combined.append(value)
		return combined


def _slugify(value: str, max_len: int = 72) -> str:
	"""Create a filesystem-safe slug from term text."""
	text = (value or "").strip().lower()
	text = re.sub(r"[^a-z0-9]+", "-", text).strip("-")
	if not text:
		return "term"
	return text[:max_len].rstrip("-")


def _build_search_url(engine_name: str, search_term: str) -> str:
	"""Build a deterministic SERP URL for screenshot capture."""
	base = SEARCH_ENGINES[engine_name]
	query_url = base.format(query=quote_plus(search_term))

	if engine_name == "google":
		return f"{query_url}&num=20&hl=en&gl=us&pws=0&filter=0"
	if engine_name == "bing":
		return f"{query_url}&count=20"
	if engine_name == "yahoo":
		return f"{query_url}&n=20"
	return query_url


def _build_browser() -> webdriver.Chrome:
	"""Create a Chrome webdriver configured for deterministic screenshots."""
	options = Options()
	options.add_argument("--headless=new")
	options.add_argument("--disable-gpu")
	options.add_argument("--window-size=1920,2600")
	options.add_argument("--no-sandbox")
	options.add_argument("--disable-dev-shm-usage")
	options.add_argument("--disable-blink-features=AutomationControlled")

	binary_path = _resolve_existing_path(CHROME_BINARY_ENV)
	if binary_path is None:
		for candidate in CHROME_BINARY_CANDIDATES:
			if candidate.exists():
				binary_path = candidate
				break

	if binary_path is not None:
		options.binary_location = str(binary_path)

	driver_path = _resolve_existing_path(CHROMEDRIVER_ENV)
	if driver_path is None:
		for candidate in CHROMEDRIVER_CANDIDATES:
			if candidate.exists():
				driver_path = candidate
				break

	if driver_path is not None:
		service = Service(str(driver_path))
		return webdriver.Chrome(service=service, options=options)

	service = Service(ChromeDriverManager().install())
	return webdriver.Chrome(service=service, options=options)


def _capture_snapshot_via_http(
	search_url: str,
	screenshot_file: Path,
	log_fn: Callable[[str], None],
) -> str:
	"""Fallback screenshot capture by rendering fetched SERP text into an image."""
	response = requests.get(
		search_url,
		headers={
			"User-Agent": (
				"Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
				"AppleWebKit/537.36 (KHTML, like Gecko) "
				"Chrome/123.0.0.0 Safari/537.36"
			),
			"Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
			"Accept-Language": "en-US,en;q=0.9",
		},
		timeout=20,
	)
	response.raise_for_status()

	html = response.text or ""
	soup = BeautifulSoup(html, "html.parser")

	title = "SERP Snapshot"
	if soup.title and soup.title.string:
		title = soup.title.string.strip() or title

	lines: List[str] = [f"{title}", f"Source: {search_url}", ""]
	anchor_count = 0
	for anchor in soup.find_all("a", href=True):
		if not isinstance(anchor, Tag):
			continue
		href = str(anchor.get("href") or "").strip()
		if not href:
			continue
		label = " ".join((anchor.get_text(" ", strip=True) or "").split())
		if label:
			lines.append(f"{label} -> {href}")
		else:
			lines.append(href)
		anchor_count += 1
		if anchor_count >= 120:
			break

	if anchor_count == 0:
		body_text = " ".join((soup.get_text(" ", strip=True) or "").split())
		if body_text:
			lines.append(body_text[:7000])

	wrapped: List[str] = []
	for line in lines:
		if not line:
			wrapped.append("")
			continue
		chunks = textwrap.wrap(line, width=145)
		if not chunks:
			wrapped.append(line)
			continue
		wrapped.extend(chunks)

	font = ImageFont.load_default()
	line_height = 16
	width = 1920
	height = min(5000, max(1000, 30 + (len(wrapped) + 2) * line_height))
	image = Image.new("RGB", (width, height), color="white")
	draw = ImageDraw.Draw(image)

	max_lines = (height - 30) // line_height
	for idx, line in enumerate(wrapped[:max_lines]):
		draw.text((14, 14 + idx * line_height), line, fill="black", font=font)

	screenshot_file.parent.mkdir(parents=True, exist_ok=True)
	image.save(screenshot_file)
	log_fn(f"[INFO] HTTP fallback snapshot saved: {screenshot_file}")
	return html


def _normalize_candidates(
	search_term: str,
	engine_name: str,
	candidates: List[str],
	log_fn: Callable[[str], None],
) -> List[str]:
	"""Normalize/validate candidate URLs through existing engine cleaner logic."""
	normalized: List[str] = []
	seen = set()
	parser = SearchEngineScraper(search_term=search_term, engine_name=engine_name, log_fn=log_fn)

	for raw in candidates:
		candidate = parser._normalize_href(str(raw or "").strip())
		if not candidate:
			continue
		if not parser._is_valid_result_url(candidate):
			continue
		if candidate in seen:
			continue
		seen.add(candidate)
		normalized.append(candidate)

	return normalized


def _extract_urls_from_html(
	search_term: str,
	engine_name: str,
	page_source: str,
	log_fn: Callable[[str], None],
) -> List[str]:
	"""Extract URL candidates from rendered SERP HTML."""
	if not page_source:
		return []

	soup = BeautifulSoup(page_source, "html.parser")
	hrefs: List[str] = []
	for anchor in soup.find_all("a", href=True):
		if not isinstance(anchor, Tag):
			continue
		href = str(anchor.get("href") or "").strip()
		if not href:
			continue
		hrefs.append(href)

	return _normalize_candidates(search_term, engine_name, hrefs, log_fn)


def _sniff_pyshark_urls(
	output_urls: List[str],
	seconds: float,
	interface_name: str | None,
	log_fn: Callable[[str], None],
) -> None:
	"""Capture network metadata during screenshot fetch and derive URL-like values."""
	if pyshark is None:
		return

	capture = None
	loop = None
	try:
		loop = asyncio.new_event_loop()
		asyncio.set_event_loop(loop)

		if interface_name:
			capture = pyshark.LiveCapture(interface=interface_name)
		else:
			capture = pyshark.LiveCapture()

		capture.sniff(timeout=max(1.0, seconds))

		seen = set()
		for packet in capture:
			# Best effort: collect full HTTP URIs when visible.
			if hasattr(packet, "http") and hasattr(packet.http, "request_full_uri"):
				candidate = str(packet.http.request_full_uri).strip()
				if candidate.startswith(("http://", "https://")) and candidate not in seen:
					seen.add(candidate)
					output_urls.append(candidate)

			# HTTPS traffic usually only reveals hostname (SNI), still useful.
			if hasattr(packet, "tls") and hasattr(packet.tls, "handshake_extensions_server_name"):
				host = str(packet.tls.handshake_extensions_server_name).strip().lower()
				if host and host not in seen:
					seen.add(host)
					output_urls.append(f"https://{host}")
	except Exception as exc:
		log_fn(f"[WARN] PyShark capture unavailable: {exc}")
	finally:
		try:
			asyncio.set_event_loop(None)
		except Exception:
			pass

		if loop is not None:
			try:
				loop.close()
			except Exception:
				pass

		if capture is not None:
			try:
				capture.close()
			except Exception:
				pass


def capture_search_results_screenshot(
	search_term: str,
	engine_name: str,
	output_root: Path | None = None,
	wait_seconds: float = DEFAULT_BROWSER_WAIT_SECONDS,
	enable_pyshark: bool = True,
	pyshark_timeout_seconds: float = DEFAULT_PYSHARK_TIMEOUT_SECONDS,
	pyshark_interface: str | None = None,
	log_fn: Callable[[str], None] | None = None,
) -> ScreenshotCaptureResult:
	"""Capture one SERP screenshot and extract URL candidates using OCR and HTML."""
	log = log_fn or print
	engine_key = (engine_name or "").strip().lower()
	if engine_key not in SEARCH_ENGINES:
		raise ValueError(f"Unsupported engine: {engine_name}")

	storage_root = output_root or DEFAULT_SCREENSHOT_ROOT
	term_dir = storage_root / _slugify(search_term)
	term_dir.mkdir(parents=True, exist_ok=True)

	timestamp = datetime.now(tz=timezone.utc).strftime("%Y%m%d_%H%M%S_%f")
	screenshot_file = term_dir / f"{engine_key}_{timestamp}.png"
	search_url = _build_search_url(engine_key, search_term)

	log(f"[INFO] Screenshot pipeline loading {engine_key} SERP...")
	pyshark_candidates: List[str] = []
	pyshark_thread: threading.Thread | None = None

	if enable_pyshark and pyshark is not None:
		pyshark_thread = threading.Thread(
			target=_sniff_pyshark_urls,
			args=(pyshark_candidates, pyshark_timeout_seconds, pyshark_interface, log),
			daemon=True,
		)
		pyshark_thread.start()

	driver = None
	page_source = ""
	try:
		driver = _build_browser()
		driver.get(search_url)
		time.sleep(max(1.0, wait_seconds))
		driver.save_screenshot(str(screenshot_file))
		page_source = driver.page_source or ""
	except Exception as exc:
		log(f"[WARN] Browser screenshot failed for {engine_key}, switching to HTTP fallback: {exc}")
		try:
			page_source = _capture_snapshot_via_http(search_url, screenshot_file, log)
		except Exception as fallback_exc:
			raise RuntimeError(
				f"Could not capture SERP screenshot for {engine_key}. "
				f"Browser error: {exc}; HTTP fallback error: {fallback_exc}"
			) from fallback_exc
	finally:
		if driver is not None:
			try:
				driver.quit()
			except Exception:
				pass

	if pyshark_thread is not None and pyshark_thread.is_alive():
		pyshark_thread.join(timeout=max(2.0, pyshark_timeout_seconds + 1.0))

	ocr_text = ""
	ocr_urls: List[str] = []
	try:
		ocr_text = extract_text_from_image(str(screenshot_file))
		ocr_urls = _normalize_candidates(
			search_term,
			engine_key,
			extract_urls_from_text(ocr_text),
			log,
		)
	except Exception as exc:
		log(f"[WARN] OCR unavailable for {engine_key}; continuing without OCR URLs: {exc}")

	html_urls = _extract_urls_from_html(search_term, engine_key, page_source, log)
	pyshark_urls = _normalize_candidates(search_term, engine_key, pyshark_candidates, log)

	if not html_urls:
		try:
			supplemental_urls = SearchEngineScraper(
				search_term=search_term,
				engine_name=engine_key,
				log_fn=log,
			).fetch_raw_urls()
			html_urls = _normalize_candidates(search_term, engine_key, supplemental_urls, log)
			if html_urls:
				log(
					f"[INFO] Supplemental extractor recovered {len(html_urls)} URLs for {engine_key}."
				)
		except Exception as exc:
			log(f"[WARN] Supplemental URL extraction failed for {engine_key}: {exc}")

	log(
		"[INFO] Screenshot extraction "
		f"({engine_key}) OCR={len(ocr_urls)} HTML={len(html_urls)} PyShark={len(pyshark_urls)}"
	)

	return ScreenshotCaptureResult(
		engine=engine_key,
		search_url=search_url,
		screenshot_path=str(screenshot_file).replace("\\", "/"),
		ocr_text=ocr_text,
		ocr_urls=ocr_urls,
		html_urls=html_urls,
		pyshark_urls=pyshark_urls,
	)
