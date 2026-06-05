"""Centralized project configuration.

Loads environment variables and defines runtime constants used across the
application (database settings and supported search engines).
"""

from __future__ import annotations

import os
from typing import Dict

from dotenv import load_dotenv

load_dotenv()


DB_CONFIG: Dict[str, str] = {
	"server": os.getenv("DB_SERVER", "localhost,2025"),
	"database": os.getenv("DB_NAME", "MY_CUSTOM_BOT"),
	"username": os.getenv("DB_USER", "sa"),
	"password": os.getenv("DB_PASSWORD", ""),
}


SEARCH_ENGINES: Dict[str, str] = {
	"google": "https://www.google.com/search?q={query}",
	"bing": "https://www.bing.com/search?q={query}",
	"duckduckgo": "https://html.duckduckgo.com/html/?q={query}",
	"yahoo": "https://search.yahoo.com/search?p={query}",
}


def build_connection_string() -> str:
	"""Build a pyodbc connection string for SQL Server.

	Returns:
		A SQL Server ODBC connection string.
	"""
	return (
		"DRIVER={ODBC Driver 18 for SQL Server};"
		f"SERVER={DB_CONFIG['server']};"
		f"DATABASE={DB_CONFIG['database']};"
		f"UID={DB_CONFIG['username']};"
		f"PWD={DB_CONFIG['password']};"
		"Encrypt=yes;TrustServerCertificate=yes;"
	)
