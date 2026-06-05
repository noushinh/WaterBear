"""OCR utilities for extracting URL-like tokens from screenshots."""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import List

import pytesseract
from PIL import Image


URL_PATTERN = re.compile(r"https?://[^\s)\]>'\"]+", re.IGNORECASE)
TESSERACT_CMD = os.getenv("TESSERACT_CMD", "").strip()

if TESSERACT_CMD:
	pytesseract.pytesseract.tesseract_cmd = TESSERACT_CMD


def extract_text_from_image(image_path: str) -> str:
	"""Extract OCR text from an image file."""
	path = Path(image_path)
	if not path.exists():
		raise FileNotFoundError(f"Image not found: {image_path}")

	with Image.open(path) as img:
		return pytesseract.image_to_string(img)


def extract_urls_from_text(text: str) -> List[str]:
	"""Extract URL-like strings from raw OCR text."""
	if not text:
		return []

	results: List[str] = []
	seen = set()
	for match in URL_PATTERN.findall(text):
		candidate = (match or "").strip().rstrip(".,:;)]}")
		if not candidate:
			continue
		if candidate in seen:
			continue
		seen.add(candidate)
		results.append(candidate)

	return results


def extract_urls_from_image(image_path: str) -> List[str]:
	"""Extract URL-like strings from an image file using OCR.

	Args:
		image_path: Path to a screenshot inside data_storage or elsewhere.

	Returns:
		A list of discovered URL-like strings.
	"""
	text = extract_text_from_image(image_path)
	return extract_urls_from_text(text)
