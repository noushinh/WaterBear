"""URL cleaning and normalization helpers for scraped results."""

from __future__ import annotations

from typing import Iterable, List
from urllib.parse import urlparse, urlunparse


TRACKING_KEYWORDS = (
	"googleadservices",
	"doubleclick",
	"adservice",
	"utm_",
	"gclid=",
	"fbclid=",
)

INTERNAL_HOST_KEYWORDS = (
	"bing.com",
	"duckduckgo.com",
	"google.com",
	"yahoo.com",
	"microsoft.com/fwlink",
	"r.jina.ai",
)


def _canonicalize_url(url: str) -> str:
	"""Normalize URL text to reduce duplicates caused by formatting differences."""
	parsed = urlparse(url)
	normalized = parsed._replace(fragment="")
	value = urlunparse(normalized)
	if value.endswith("/") and parsed.query == "":
		return value[:-1]
	return value


def prepare_clean_url(url: str) -> str:
	"""Normalize and validate one URL based on cleaning rules.

	Returns an empty string when the candidate should be discarded.
	"""
	candidate = _canonicalize_url((url or "").strip())
	lowered = candidate.lower()

	if not candidate.startswith(("http://", "https://")):
		return ""
	if any(marker in lowered for marker in TRACKING_KEYWORDS):
		return ""
	if any(marker in lowered for marker in INTERNAL_HOST_KEYWORDS):
		return ""

	return candidate


def filter_tracking_urls(urls: Iterable[str]) -> List[str]:
	"""Remove obvious ad/tracking URLs from an iterable of links."""
	cleaned: List[str] = []
	for url in urls:
		candidate = prepare_clean_url(url)
		if not candidate:
			continue
		cleaned.append(candidate)
	return cleaned


def remove_duplicate_urls(urls: Iterable[str]) -> List[str]:
	"""Deduplicate while preserving first-seen ordering."""
	seen = set()
	unique: List[str] = []
	for url in urls:
		if url in seen:
			continue
		seen.add(url)
		unique.append(url)
	return unique


def clean_urls(urls: Iterable[str]) -> List[str]:
	"""Apply project cleaning rules to a list of scraped URLs."""
	return remove_duplicate_urls(filter_tracking_urls(urls))
