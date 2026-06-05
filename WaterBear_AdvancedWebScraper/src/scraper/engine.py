"""Search engine scraping module for extracting SERP URLs."""

from __future__ import annotations

import base64
import time
import random
import re
from typing import Callable, List
from urllib.parse import parse_qs, quote_plus, unquote, urlparse

import requests
from bs4 import BeautifulSoup
from bs4.element import Tag

from src.config import SEARCH_ENGINES


JINA_PROXY_PREFIX = "https://r.jina.ai/http://"
GOOGLE_BLOCK_MARKERS = (
	"enablejs",
	"our systems have detected unusual traffic",
	"/sorry/index",
	"Target URL returned error 429",
)


class SearchEngineScraper:
	"""Fetch and parse search results for a single query and engine."""

	def __init__(
		self,
		search_term: str,
		engine_name: str,
		timeout: int = 15,
		log_fn: Callable[[str], None] | None = None,
	) -> None:
		"""Initialize the scraper.

		Args:
			search_term: Query text submitted to the search engine.
			engine_name: Engine key present in src.config.SEARCH_ENGINES.
			timeout: Request timeout in seconds.
		"""
		engine_key = engine_name.lower()
		if engine_key not in SEARCH_ENGINES:
			raise ValueError(f"Unsupported engine: {engine_name}")

		self.search_term = search_term
		self.engine_name = engine_key
		self.timeout = timeout
		self._log: Callable[[str], None] = log_fn or print

	def _build_search_url(self, start: int = 0) -> str:
		"""Construct and return a search URL for the configured engine.

		Args:
			start: Pagination parameter (number of results to skip).
		"""
		base = SEARCH_ENGINES[self.engine_name]
		query_url = base.format(query=quote_plus(self.search_term))

		# Add pagination for engines that support it
		if self.engine_name == "google":
			# gbv=1 requests text-style SERPs which are easier to parse and often
			# less likely to return JS-only shells.
			return f"{query_url}&num=10&hl=en&gl=us&pws=0&filter=0&gbv=1&start={start}"
		elif self.engine_name == "bing":
			# Bing uses 'first' parameter for pagination
			return f"{query_url}&first={start}"
		elif self.engine_name == "yahoo":
			# Yahoo uses 'b' as 1-based row offset for pagination
			return f"{query_url}&b={start}"
		else:
			# DuckDuckGo doesn't support pagination in this way
			return query_url

	def fetch_raw_urls(self) -> List[str]:
		"""Fetch the SERP HTML and return extracted URL candidates."""
		headers = self._get_realistic_headers()
		all_urls: List[str] = []
		session = requests.Session()

		# Fetch multiple pages of results
		start_positions = self._get_start_positions()

		for position in start_positions:
			try:
				url = self._build_search_url(start=position)
				self._log(f"[DEBUG] Fetching {self.engine_name}: {url[:80]}...")

				response = session.get(url, headers=headers, timeout=self.timeout)
				response.raise_for_status()

				soup = BeautifulSoup(response.text, "html.parser")
				page_urls = self._extract_urls_from_soup(soup)

				# Google can still return anti-bot content even with gbv=1.
				if self.engine_name == "google" and len(page_urls) == 0:
					if self._is_google_block_page(response.text):
						self._log("[WARN] Google served an anti-bot page; trying text-mode fallback for this page.")
						page_urls = self._fetch_google_text_mode_page(
							session=session,
							position=position,
							headers=headers,
						)

				found_count = len(page_urls)
				self._log(f"[DEBUG] {self.engine_name} page {position}: Found {found_count} URLs")

				if found_count > 0:
					all_urls.extend(page_urls)
				elif found_count == 0 and position > 0:
					# No URLs on this page, stop pagination
					break

				# Random delay between page fetches to avoid detection
				if position != start_positions[-1] and found_count > 0:
					time.sleep(random.uniform(1.2, 2.4))

			except requests.exceptions.RequestException as e:
				self._log(f"[WARN] {self.engine_name} request failed at position {position}: {e}")
				break
			except Exception as e:
				self._log(f"[WARN] Error processing {self.engine_name}: {e}")
				break

		# Fallback for engines that frequently return anti-bot pages in request mode.
		if len(all_urls) < 5 and self.engine_name in {"google", "duckduckgo", "yahoo"}:
			fallback_urls = self._fetch_urls_via_jina_proxy(session=session)
			if fallback_urls:
				for url in fallback_urls:
					if url not in all_urls:
						all_urls.append(url)

		self._log(f"[RESULT] {self.engine_name}: Total URLs collected = {len(all_urls)}")
		return all_urls

	def _get_realistic_headers(self) -> dict:
		"""Return realistic browser headers to avoid bot detection."""
		return {
			"User-Agent": (
				"Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
				"AppleWebKit/537.36 (KHTML, like Gecko) "
				"Chrome/120.0.0.0 Safari/537.36 Edg/120.0.0.0"
			),
			"Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
			"Accept-Language": "en-US,en;q=0.9",
			"Cache-Control": "no-cache",
			"Pragma": "no-cache",
			"DNT": "1",
		}

	def _is_google_block_page(self, html: str) -> bool:
		"""Detect common anti-bot markers in Google HTML responses."""
		if not html:
			return False

		response_lower = html.lower()
		return any(marker in response_lower for marker in GOOGLE_BLOCK_MARKERS)

	def _build_google_text_mode_url(self, start: int) -> str:
		"""Build a robust text-mode Google URL used when primary extraction fails."""
		return (
			"https://www.google.com/search"
			f"?q={quote_plus(self.search_term)}"
			f"&num=10&hl=en&gl=us&pws=0&filter=0&gbv=1&start={start}"
		)

	def _fetch_google_text_mode_page(
		self,
		session: requests.Session,
		position: int,
		headers: dict,
	) -> List[str]:
		"""Fallback for one Google page using explicit text-mode request."""
		try:
			fallback_url = self._build_google_text_mode_url(start=position)
			self._log(f"[DEBUG] Google text-mode fallback: {fallback_url[:80]}...")
			response = session.get(fallback_url, headers=headers, timeout=self.timeout)
			response.raise_for_status()

			if self._is_google_block_page(response.text):
				self._log("[WARN] Google text-mode fallback still returned anti-bot content.")
				return []

			soup = BeautifulSoup(response.text, "html.parser")
			return self._extract_urls_from_soup(soup)
		except requests.exceptions.RequestException as exc:
			self._log(f"[WARN] Google text-mode fallback failed at position {position}: {exc}")
			return []

	def _get_start_positions(self) -> List[int]:
		"""Get pagination start positions for this search engine."""
		if self.engine_name == "google":
			# Google uses start parameter: 0, 10, 20, 30...
			return [0, 10, 20, 30, 40, 50]
		elif self.engine_name == "bing":
			# Bing uses first parameter: 1, 11, 21, 31...
			return [1, 11, 21, 31, 41, 51]
		elif self.engine_name == "yahoo":
			# Yahoo uses b parameter: 1, 11, 21, 31...
			return [1, 11, 21, 31, 41, 51]
		else:  # duckduckgo
			# DuckDuckGo doesn't support pagination well, just fetch once
			return [0]

	def _extract_urls_from_soup(self, soup: BeautifulSoup) -> List[str]:
		"""Extract URL-like links from an engine-specific SERP markup."""
		raw_urls: List[str] = []
		seen_urls = set()

		# Engine-specific extraction strategies
		if self.engine_name == "duckduckgo":
			raw_urls = self._extract_duckduckgo_urls(soup, seen_urls)
		elif self.engine_name in ["bing", "google", "yahoo"]:
			# Generic extraction for Bing and Google
			raw_urls = self._extract_generic_urls(soup, seen_urls)

		# raw_urls and seen_urls are now populated (extraction methods add to both)
		return raw_urls

	def _extract_duckduckgo_urls(self, soup: BeautifulSoup, seen: set) -> List[str]:
		"""Extract URLs from DuckDuckGo results."""
		urls: List[str] = []

		# DuckDuckGo variants use different classes; try several known selectors.
		candidate_selectors = [
			"a.result__a",
			"a.result__url",
			"h2 a",
		]

		for selector in candidate_selectors:
			for link in soup.select(selector):
				href = str(link.get("href") or "").strip()
				if not href:
					continue

				url = self._normalize_href(href)
				if url and url not in seen and self._is_valid_result_url(url):
					urls.append(url)
					seen.add(url)

		if urls:
			return urls

		# Fallback to generic extraction when DuckDuckGo markup differs.
		return self._extract_generic_urls(soup, seen)

	def _extract_generic_urls(self, soup: BeautifulSoup, seen: set) -> List[str]:
		"""Generic extraction for Bing and Google."""
		urls: List[str] = []

		# For Bing: Look for /ck/a redirect links
		# For Google: Look for regular result links

		for anchor in soup.find_all("a", href=True):
			if not isinstance(anchor, Tag):
				continue

			href = str(anchor.get("href") or "").strip()

			# Skip navigation links
			if href.startswith(("#", "javascript:", "/search", "/advanced")):
				continue

			url = self._normalize_href(href)

			if url and url not in seen and self._is_valid_result_url(url):
				urls.append(url)
				seen.add(url)

		return urls

	def _is_valid_result_url(self, url: str) -> bool:
		"""Check if URL is a valid search result (not navigation/ads/etc)."""
		if not url.startswith(("http://", "https://")):
			return False

		try:
			parsed = urlparse(url)
			domain = parsed.netloc.lower()

			# Exclude internal engine pages and CDNs
			excluded_keywords = {
				"google.com",
				"bing.com",
				"duckduckgo.com",
				"yahoo.com",
				"accounts.google",
				"policies.google",
				"support.google",
				"translate.google",
				"maps.google",
				"mail.google",
				"drive.google",
				"youtube.com",
				"reddit.com/r/announcements",  # Include reddit but exclude announcementsish pages
				"facebook.com/policies",
				"twitter.com/tos",
				"gstatic.com",
				"doubleclick.net",
			}

			for keyword in excluded_keywords:
				if keyword in domain:
					return False

			# Must have a reasonable domain
			if len(domain) < 5 or "." not in domain:
				return False

			# Check if it contains common junk patterns
			path = parsed.path.lower()
			junk_patterns = ["/search", "/advanced_search", "/preferences", "/feedback"]
			for pattern in junk_patterns:
				if pattern in path:
					return False

			return True

		except Exception:
			return False

	def _normalize_href(self, href: str) -> str:
		"""Normalize raw href values into absolute http(s) URLs when possible."""
		if not href:
			return ""

		if href.startswith("//"):
			href = f"https:{href}"

		# Handle Google's /url? redirects
		if href.startswith("/url?"):
			parsed = urlparse(href)
			q = parse_qs(parsed.query)
			candidate = q.get("q", [""])[0]
			if candidate.startswith(("http://", "https://")):
				return candidate

		# Handle DuckDuckGo's /l/ redirects
		if href.startswith("/l/"):
			parsed = urlparse(href)
			q = parse_qs(parsed.query)
			candidate = unquote(q.get("uddg", [""])[0])
			if candidate.startswith(("http://", "https://")):
				return candidate

		# Handle direct DuckDuckGo URLs
		if href.startswith(("http://", "https://")):
			parsed = urlparse(href)

			# DuckDuckGo redirect links
			if "duckduckgo.com" in (parsed.netloc or "") and parsed.path.startswith("/l/"):
				q = parse_qs(parsed.query)
				candidate = unquote(q.get("uddg", [""])[0])
				if candidate.startswith(("http://", "https://")):
					return candidate

			# Bing click tracking - u parameter
			if "bing.com" in (parsed.netloc or "") and parsed.path.startswith("/ck/a"):
				q = parse_qs(parsed.query)

				# Try 'u' parameter first
				if "u" in q:
					candidate = self._decode_bing_u_param(q.get("u", [""])[0])
					if candidate.startswith(("http://", "https://")):
						return candidate

				# Try 'p' parameter (newer Bing)
				if "p" in q:
					candidate = self._decode_bing_p_param(q.get("p", [""])[0])
					if candidate.startswith(("http://", "https://")):
						return candidate

			# Google redirect pattern when absolute URL is returned.
			if "google." in (parsed.netloc or "") and parsed.path == "/url":
				q = parse_qs(parsed.query)
				candidate = q.get("q", [""])[0]
				if candidate.startswith(("http://", "https://")):
					return candidate

			# Yahoo result redirect wrapper format: /RU=<encoded target>/RK=...
			if "r.search.yahoo.com" in (parsed.netloc or ""):
				candidate = self._decode_yahoo_ru_path(parsed.path)
				if candidate.startswith(("http://", "https://")):
					return candidate

			return href

		return ""

	def _decode_yahoo_ru_path(self, path: str) -> str:
		"""Decode Yahoo redirect path segments into destination URLs."""
		if not path:
			return ""

		match = re.search(r"/RU=([^/]+)/", path)
		if not match:
			return ""

		candidate = match.group(1)
		for _ in range(2):
			candidate = unquote(candidate)

		candidate = candidate.strip()
		if candidate.startswith(("http://", "https://")):
			return candidate

		return ""

	def _build_jina_proxy_url(self, source_url: str) -> str:
		"""Wrap a source URL with r.jina.ai to fetch text-friendly SERP content."""
		value = source_url.strip()
		if value.startswith("https://"):
			value = value[len("https://"):]
		elif value.startswith("http://"):
			value = value[len("http://"):]

		return f"{JINA_PROXY_PREFIX}{value}"

	def _extract_urls_from_markdown_text(self, text: str) -> List[str]:
		"""Extract URLs from markdown/text payloads returned by the fallback proxy."""
		if not text:
			return []

		urls: List[str] = []

		markdown_links = re.findall(r"\[[^\]]+\]\((https?://[^)\s]+)\)", text)
		plain_links = re.findall(r"https?://[^\s<>'\"]+", text)

		for candidate in markdown_links + plain_links:
			cleaned = candidate.rstrip(".,:;)]}")
			urls.append(cleaned)

		return urls

	def _fetch_urls_via_jina_proxy(self, session: requests.Session | None = None) -> List[str]:
		"""Fallback URL extraction using textified SERP pages from r.jina.ai."""
		results: List[str] = []
		seen = set()
		http = session or requests.Session()

		# r.jina.ai blocks browser-like user-agent headers in this environment.
		proxy_headers = {
			"User-Agent": "AdvancedWebScraper/1.0",
			"Accept": "text/plain, text/markdown;q=0.9,*/*;q=0.8",
		}

		for position in self._get_start_positions()[:3]:
			try:
				source_url = self._build_search_url(start=position)
				proxy_url = self._build_jina_proxy_url(source_url)
				response = http.get(proxy_url, headers=proxy_headers, timeout=self.timeout)
				response.raise_for_status()

				text_body = response.text or ""

				if self.engine_name == "google" and "Target URL returned error 429" in text_body:
					# Google can block server-to-server queries; keep data quality high.
					self._log("[WARN] Google fallback returned 429 via proxy; skipping low-quality fallback data.")
					break

				candidate_urls = self._extract_urls_from_markdown_text(text_body)
				if not candidate_urls and position > 0:
					break

				for raw_href in candidate_urls:
					normalized = self._normalize_href(raw_href)
					if not normalized:
						continue
					if normalized in seen:
						continue
					if not self._is_valid_result_url(normalized):
						continue

					seen.add(normalized)
					results.append(normalized)

				time.sleep(random.uniform(1.0, 2.0))
			except Exception as exc:
				self._log(f"[WARN] {self.engine_name} fallback extraction failed at position {position}: {exc}")
				if position > 0:
					break

		if results:
			self._log(f"[DEBUG] {self.engine_name} fallback yielded {len(results)} URL candidates")

		return results

	def _decode_bing_u_param(self, encoded_value: str) -> str:
		"""Decode Bing redirect 'u' parameter into destination URL when possible."""
		if not encoded_value:
			return ""

		payload = encoded_value
		if payload.startswith("a1"):
			payload = payload[2:]

		padding = "=" * ((4 - (len(payload) % 4)) % 4)
		try:
			decoded_bytes = base64.urlsafe_b64decode(payload + padding)
			decoded = decoded_bytes.decode("utf-8", errors="ignore")
		except Exception:
			return ""

		decoded = decoded.strip()
		if decoded.startswith(("http://", "https://")):
			return decoded

		return ""

	def _decode_bing_p_param(self, encoded_value: str) -> str:
		"""Decode Bing's 'p' parameter (base64 encoded destination URL)."""
		if not encoded_value:
			return ""

		try:
			# Add padding if needed
			padding = "=" * ((4 - (len(encoded_value) % 4)) % 4)
			decoded_bytes = base64.b64decode(encoded_value + padding)
			decoded = decoded_bytes.decode("utf-8", errors="ignore").strip()

			# Extract URL (format is usually like "http://..." at the beginning)
			if decoded.startswith(("http://", "https://")):
				# Sometimes there's extra data after the URL, extract just the URL
				for sep in ["\x00", "\n", " ", "|"]:
					if sep in decoded:
						decoded = decoded.split(sep)[0]
				return decoded

			return ""
		except Exception:
			return ""
