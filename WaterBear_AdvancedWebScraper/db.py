"""Database access helpers for SQL Server via pyodbc."""

from __future__ import annotations

from contextlib import contextmanager
import threading
from typing import Any, Iterable, Iterator, List, Sequence, Tuple

import pyodbc

from src.config import build_connection_string


class DatabaseManager:
	"""Connection manager and helper methods for SQL Server operations."""

	_schema_lock = threading.Lock()
	_schema_extensions_ready = False

	def __init__(self, autocommit: bool = False) -> None:
		"""Initialize the database manager.

		Args:
			autocommit: Whether each statement should commit automatically.
		"""
		self._connection_string = build_connection_string()
		self._autocommit = autocommit
		self._ensure_schema_extensions()

	def _ensure_schema_extensions(self) -> None:
		"""Apply additive schema extensions needed by newer app features.

		The checks are idempotent and only run once per Python process.
		"""
		with type(self)._schema_lock:
			if type(self)._schema_extensions_ready:
				return

			statements = [
				"""
				IF OBJECT_ID('dbo.RawResults', 'U') IS NOT NULL
				AND COL_LENGTH('dbo.RawResults', 'pipeline_mode') IS NULL
				BEGIN
					ALTER TABLE dbo.RawResults
					ADD pipeline_mode NVARCHAR(20) NOT NULL
						CONSTRAINT DF_RawResults_pipeline_mode DEFAULT 'regular' WITH VALUES;
				END
				""",
				"""
				IF OBJECT_ID('dbo.CleanResults', 'U') IS NOT NULL
				AND COL_LENGTH('dbo.CleanResults', 'pipeline_mode') IS NULL
				BEGIN
					ALTER TABLE dbo.CleanResults
					ADD pipeline_mode NVARCHAR(20) NOT NULL
						CONSTRAINT DF_CleanResults_pipeline_mode DEFAULT 'regular' WITH VALUES;
				END
				""",
				"""
				IF OBJECT_ID('dbo.SearchTerms', 'U') IS NOT NULL
				AND OBJECT_ID('dbo.ScreenshotCaptures', 'U') IS NULL
				BEGIN
					CREATE TABLE dbo.ScreenshotCaptures (
						id INT IDENTITY(1,1) PRIMARY KEY,
						term_id INT NOT NULL,
						engine NVARCHAR(50) NOT NULL,
						search_url NVARCHAR(2048) NOT NULL,
						screenshot_path NVARCHAR(1024) NOT NULL,
						ocr_text NVARCHAR(MAX) NULL,
						ocr_url_count INT NOT NULL DEFAULT 0,
						pyshark_url_count INT NOT NULL DEFAULT 0,
						total_candidate_count INT NOT NULL DEFAULT 0,
						captured_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
						CONSTRAINT FK_ScreenshotCaptures_SearchTerms
							FOREIGN KEY (term_id) REFERENCES dbo.SearchTerms(id) ON DELETE CASCADE
					);
				END
				""",
				"""
				IF OBJECT_ID('dbo.ScreenshotCaptures', 'U') IS NOT NULL
				AND NOT EXISTS (
					SELECT 1
					FROM sys.indexes
					WHERE object_id = OBJECT_ID('dbo.ScreenshotCaptures')
						AND name = 'IX_ScreenshotCaptures_TermEngine'
				)
				BEGIN
					CREATE INDEX IX_ScreenshotCaptures_TermEngine
					ON dbo.ScreenshotCaptures(term_id, engine, captured_at DESC);
				END
				""",
			]

			try:
				with self.get_cursor() as cursor:
					for statement in statements:
						cursor.execute(statement)
			except Exception:
				# Base tables might not exist yet if schema.sql has not run.
				return

			type(self)._schema_extensions_ready = True

	def connect(self) -> pyodbc.Connection:
		"""Open and return a new database connection."""
		return pyodbc.connect(self._connection_string, autocommit=self._autocommit)

	@contextmanager
	def get_cursor(self) -> Iterator[pyodbc.Cursor]:
		"""Yield a cursor and safely commit/rollback around operations."""
		connection = self.connect()
		cursor = connection.cursor()
		try:
			yield cursor
			if not self._autocommit:
				connection.commit()
		except Exception:
			if not self._autocommit:
				connection.rollback()
			raise
		finally:
			cursor.close()
			connection.close()

	def execute_query(
		self,
		query: str,
		params: Sequence[Any] | None = None,
		fetch: bool = False,
	) -> List[Tuple[Any, ...]]:
		"""Execute a SQL statement.

		Args:
			query: SQL query string with optional positional placeholders.
			params: Positional parameters for the SQL statement.
			fetch: When True, returns query rows.

		Returns:
			List of rows as tuples when fetch=True, otherwise an empty list.
		"""
		with self.get_cursor() as cursor:
			cursor.execute(query, params or [])
			if fetch:
				return cursor.fetchall()
			return []

	def executemany(self, query: str, rows: Iterable[Sequence[Any]]) -> None:
		"""Run a parameterized query over multiple rows."""
		with self.get_cursor() as cursor:
			cursor.fast_executemany = True
			cursor.executemany(query, rows)

	def batch_insert_raw_urls(self, term_id: int, engine: str, urls: Iterable[str]) -> None:
		"""Batch insert scraped raw URLs for a search term and engine.

		Args:
			term_id: ID from SearchTerms.
			engine: Search engine label (e.g., google, bing).
			urls: URL list extracted from a SERP.
		"""
		rows = [(term_id, engine, url) for url in urls]
		if not rows:
			return

		query = """
			INSERT INTO RawResults (term_id, engine, raw_url)
			VALUES (?, ?, ?)
		"""
		self.executemany(query, rows)

	def fetch_search_terms(self) -> List[Tuple[int, str]]:
		"""Fetch all configured search terms from the database."""
		rows = self.execute_query(
			"SELECT id, term_text FROM dbo.SearchTerms ORDER BY id",
			fetch=True,
		)
		return [(int(row[0]), str(row[1])) for row in rows]

	def insert_raw_result(
		self,
		term_id: int,
		engine: str,
		raw_url: str,
		pipeline_mode: str = "regular",
	) -> int:
		"""Insert a single raw URL and return its row ID."""
		query = """
			INSERT INTO dbo.RawResults (term_id, engine, pipeline_mode, raw_url)
			OUTPUT INSERTED.id
			VALUES (?, ?, ?, ?)
		"""
		rows = self.execute_query(query, [term_id, engine, pipeline_mode, raw_url], fetch=True)
		return int(rows[0][0])

	def insert_clean_result(
		self,
		raw_id: int,
		clean_url: str,
		is_ocr_derived: bool = False,
		pipeline_mode: str = "regular",
	) -> int:
		"""Insert a cleaned URL and return its row ID."""
		query = """
			INSERT INTO dbo.CleanResults (raw_id, pipeline_mode, clean_url, is_ocr_derived)
			OUTPUT INSERTED.id
			VALUES (?, ?, ?, ?)
		"""
		rows = self.execute_query(
			query,
			[raw_id, pipeline_mode, clean_url, int(is_ocr_derived)],
			fetch=True,
		)
		return int(rows[0][0])

	def insert_term_frequency(self, clean_url_id: int, term_id: int, frequency_count: int) -> None:
		"""Insert one term-frequency measurement for a URL and term pair."""
		query = """
			INSERT INTO dbo.TermFrequencies (clean_url_id, term_id, frequency_count)
			VALUES (?, ?, ?)
		"""
		self.execute_query(query, [clean_url_id, term_id, frequency_count], fetch=False)

	def insert_screenshot_capture(
		self,
		term_id: int,
		engine: str,
		search_url: str,
		screenshot_path: str,
		ocr_text: str,
		ocr_url_count: int,
		pyshark_url_count: int,
		total_candidate_count: int,
	) -> int:
		"""Insert one screenshot capture metadata row and return its ID."""
		query = """
			INSERT INTO dbo.ScreenshotCaptures (
				term_id,
				engine,
				search_url,
				screenshot_path,
				ocr_text,
				ocr_url_count,
				pyshark_url_count,
				total_candidate_count
			)
			OUTPUT INSERTED.id
			VALUES (?, ?, ?, ?, ?, ?, ?, ?)
		"""
		rows = self.execute_query(
			query,
			[
				term_id,
				engine,
				search_url,
				screenshot_path,
				ocr_text,
				int(ocr_url_count),
				int(pyshark_url_count),
				int(total_candidate_count),
			],
			fetch=True,
		)
		return int(rows[0][0])

	def get_screenshot_captures(
		self,
		limit: int = 250,
		term_id: int | None = None,
	) -> List[Tuple[int, str, str, str, str, str, int, int, int]]:
		"""Return screenshot-capture rows for gallery rendering."""
		safe_limit = max(20, min(1000, int(limit)))

		if term_id is None:
			query = """
				SELECT TOP (?)
					sc.id,
					st.term_text,
					sc.engine,
					sc.search_url,
					sc.screenshot_path,
					FORMAT(sc.captured_at, 'yyyy-MM-dd HH:mm:ss') as captured_at,
					sc.ocr_url_count,
					sc.pyshark_url_count,
					sc.total_candidate_count
				FROM dbo.ScreenshotCaptures sc
				INNER JOIN dbo.SearchTerms st ON st.id = sc.term_id
				ORDER BY sc.captured_at DESC
			"""
			rows = self.execute_query(query, [safe_limit], fetch=True)
		else:
			query = """
				SELECT TOP (?)
					sc.id,
					st.term_text,
					sc.engine,
					sc.search_url,
					sc.screenshot_path,
					FORMAT(sc.captured_at, 'yyyy-MM-dd HH:mm:ss') as captured_at,
					sc.ocr_url_count,
					sc.pyshark_url_count,
					sc.total_candidate_count
				FROM dbo.ScreenshotCaptures sc
				INNER JOIN dbo.SearchTerms st ON st.id = sc.term_id
				WHERE sc.term_id = ?
				ORDER BY sc.captured_at DESC
			"""
			rows = self.execute_query(query, [safe_limit, term_id], fetch=True)

		return [
			(
				int(row[0]),
				str(row[1]),
				str(row[2]),
				str(row[3]),
				str(row[4]),
				str(row[5]),
				int(row[6]),
				int(row[7]),
				int(row[8]),
			)
			for row in rows
		]

	def get_screenshot_capture_path(self, capture_id: int) -> str | None:
		"""Return screenshot image path for a capture row, if present."""
		rows = self.execute_query(
			"SELECT screenshot_path FROM dbo.ScreenshotCaptures WHERE id = ?",
			[capture_id],
			fetch=True,
		)
		if not rows:
			return None
		return str(rows[0][0]) if rows[0][0] else None

	def clean_url_exists_for_term(
		self,
		term_id: int,
		clean_url: str,
		pipeline_mode: str | None = None,
	) -> bool:
		"""Check if a cleaned URL already exists for a term in a given pipeline mode."""
		params: List[Any] = [term_id, clean_url.strip().lower()]
		mode_filter = ""
		if pipeline_mode:
			mode_filter = "AND cr.pipeline_mode = ?"
			params.append(pipeline_mode)

		query = f"""
			SELECT COUNT(*)
			FROM dbo.CleanResults cr
			INNER JOIN dbo.RawResults rr ON rr.id = cr.raw_id
			WHERE rr.term_id = ?
				AND LOWER(cr.clean_url) = ?
				{mode_filter}
		"""
		rows = self.execute_query(query, params, fetch=True)
		return int(rows[0][0]) > 0

	def insert_search_term(self, term_text: str, group_name: str | None = None) -> int:
		"""Insert a new search term and return its ID.

		Args:
			term_text: The search term text to add.
			group_name: Optional group name for categorization.

		Returns:
			The ID of the newly inserted search term.
		"""
		query = """
			INSERT INTO dbo.SearchTerms (term_text, group_name)
			OUTPUT INSERTED.id
			VALUES (?, ?)
		"""
		rows = self.execute_query(query, [term_text, group_name], fetch=True)
		return int(rows[0][0])

	def search_term_exists(self, term_text: str) -> bool:
		"""Check if a search term already exists in the database.

		Args:
			term_text: The search term to check.

		Returns:
			True if the term exists, False otherwise.
		"""
		query = "SELECT COUNT(*) FROM dbo.SearchTerms WHERE term_text = ?"
		rows = self.execute_query(query, [term_text], fetch=True)
		return int(rows[0][0]) > 0

	def get_all_search_terms_with_counts(self) -> List[Tuple[int, str, str, int]]:
		"""Fetch all search terms with their result counts.

		Returns:
			List of tuples: (term_id, term_text, group_name, result_count)
		"""
		query = """
			SELECT
				st.id,
				st.term_text,
				st.group_name,
				COUNT(DISTINCT tf.id) as result_count
			FROM dbo.SearchTerms st
			LEFT JOIN dbo.TermFrequencies tf ON st.id = tf.term_id
			GROUP BY st.id, st.term_text, st.group_name
			ORDER BY st.id
		"""
		rows = self.execute_query(query, fetch=True)
		return [
			(int(row[0]), str(row[1]), str(row[2]) if row[2] else "Uncategorized", int(row[3]))
			for row in rows
		]

	def clear_etl_results(self) -> None:
		"""Clear ETL output tables while preserving search terms.

		Clears:
		- ScreenshotCaptures
		- TermFrequencies
		- CleanResults
		- RawResults
		"""
		queries = [
			"IF OBJECT_ID('dbo.ScreenshotCaptures', 'U') IS NOT NULL DELETE FROM dbo.ScreenshotCaptures",
			"DELETE FROM dbo.TermFrequencies",
			"DELETE FROM dbo.CleanResults",
			"DELETE FROM dbo.RawResults",
		]
		for query in queries:
			self.execute_query(query, fetch=False)

	def get_raw_results_by_term(
		self,
		term_id: int | None = None,
		pipeline_mode: str | None = None,
	) -> List[Tuple[int, str, str, str, str, str]]:
		"""Fetch raw URL results, optionally filtered by term.

		Returns:
			List of tuples: (raw_id, term_text, engine, raw_url, date_scraped, pipeline_mode)
		"""
		filters: List[str] = []
		params: List[Any] = []

		if term_id is not None:
			filters.append("rr.term_id = ?")
			params.append(term_id)

		if pipeline_mode:
			filters.append("rr.pipeline_mode = ?")
			params.append(pipeline_mode)

		where_clause = ""
		if filters:
			where_clause = "WHERE " + " AND ".join(filters)

		query = f"""
			SELECT
				rr.id,
				st.term_text,
				rr.engine,
				rr.raw_url,
				FORMAT(rr.scraped_at, 'yyyy-MM-dd HH:mm:ss') as scraped_at,
				rr.pipeline_mode
			FROM dbo.RawResults rr
			INNER JOIN dbo.SearchTerms st ON rr.term_id = st.id
			{where_clause}
			ORDER BY rr.scraped_at DESC
		"""
		rows = self.execute_query(query, params, fetch=True)

		return [
			(
				int(row[0]),
				str(row[1]),
				str(row[2]),
				str(row[3]),
				str(row[4]),
				str(row[5]),
			)
			for row in rows
		]

	def get_clean_results_by_term(
		self,
		term_id: int | None = None,
		pipeline_mode: str | None = None,
	) -> List[Tuple[int, int, str, str, str, str, str, int, str]]:
		"""Fetch cleaned URLs with source raw row details.

		Returns:
			List of tuples:
			(clean_id, raw_id, term_text, engine, clean_url, source_raw_url, scraped_at, frequency_count, pipeline_mode)
		"""
		filters: List[str] = []
		params: List[Any] = []

		if term_id is not None:
			filters.append("rr.term_id = ?")
			params.append(term_id)

		if pipeline_mode:
			filters.append("cr.pipeline_mode = ?")
			params.append(pipeline_mode)

		where_clause = ""
		if filters:
			where_clause = "WHERE " + " AND ".join(filters)

		query = f"""
			SELECT
				cr.id,
				rr.id,
				st.term_text,
				rr.engine,
				cr.clean_url,
				rr.raw_url,
				FORMAT(rr.scraped_at, 'yyyy-MM-dd HH:mm:ss') as scraped_at,
				ISNULL(MAX(tf.frequency_count), 0) as frequency_count,
				cr.pipeline_mode
			FROM dbo.CleanResults cr
			INNER JOIN dbo.RawResults rr ON cr.raw_id = rr.id
			INNER JOIN dbo.SearchTerms st ON rr.term_id = st.id
			LEFT JOIN dbo.TermFrequencies tf ON tf.clean_url_id = cr.id AND tf.term_id = st.id
			{where_clause}
			GROUP BY
				cr.id,
				rr.id,
				st.term_text,
				rr.engine,
				cr.clean_url,
				rr.raw_url,
				rr.scraped_at,
				cr.pipeline_mode
			ORDER BY rr.scraped_at DESC
		"""
		rows = self.execute_query(query, params, fetch=True)

		return [
			(
				int(row[0]),
				int(row[1]),
				str(row[2]),
				str(row[3]),
				str(row[4]),
				str(row[5]),
				str(row[6]),
				int(row[7]),
				str(row[8]),
			)
			for row in rows
		]

	def get_clean_results_stats(self, pipeline_mode: str | None = None) -> Tuple[int, int, int]:
		"""Get statistics on URL cleaning process.

		Returns:
			Tuple: (total_raw_urls, total_clean_urls, duplicates_removed)
		"""
		params: List[Any] = []
		mode_filter = ""
		if pipeline_mode:
			mode_filter = "WHERE rr.pipeline_mode = ?"
			params.append(pipeline_mode)

		query = f"""
			SELECT
				COUNT(DISTINCT rr.id) as raw_count,
				COUNT(DISTINCT cr.id) as clean_count,
				COUNT(DISTINCT rr.id) - COUNT(DISTINCT cr.id) as removed_count
			FROM dbo.RawResults rr
			LEFT JOIN dbo.CleanResults cr ON rr.id = cr.raw_id
			{mode_filter}
		"""
		rows = self.execute_query(query, params, fetch=True)
		if rows:
			return (int(rows[0][0]), int(rows[0][1]), int(rows[0][2]))
		return (0, 0, 0)

	def get_cleaning_details(self, pipeline_mode: str | None = None) -> List[Tuple[int, str, int, int]]:
		"""Get breakdown of URLs by cleaning status per term.

		Returns:
			List of tuples: (term_id, term_text, raw_urls, clean_urls)
		"""
		params: List[Any] = []
		mode_filter = ""
		if pipeline_mode:
			mode_filter = "AND rr.pipeline_mode = ?"
			params.append(pipeline_mode)

		query = f"""
			SELECT
				st.id,
				st.term_text,
				COUNT(DISTINCT rr.id) as raw_count,
				COUNT(DISTINCT cr.id) as clean_count
			FROM dbo.SearchTerms st
			LEFT JOIN dbo.RawResults rr ON st.id = rr.term_id {mode_filter}
			LEFT JOIN dbo.CleanResults cr ON rr.id = cr.raw_id
			GROUP BY st.id, st.term_text
			ORDER BY st.id
		"""
		rows = self.execute_query(query, params, fetch=True)
		return [(int(row[0]), str(row[1]), int(row[2]), int(row[3])) for row in rows]

	def get_engine_contribution_by_term(
		self,
		pipeline_mode: str | None = None,
	) -> List[Tuple[int, str, str, int, int]]:
		"""Return per-term engine contributions for raw and clean URL counts.

		Returns:
			List of tuples: (term_id, term_text, engine, raw_count, clean_count)
		"""
		params: List[Any] = []
		mode_filter = ""
		if pipeline_mode:
			mode_filter = "AND rr.pipeline_mode = ?"
			params.append(pipeline_mode)

		query = f"""
			SELECT
				st.id,
				st.term_text,
				rr.engine,
				COUNT(DISTINCT rr.id) as raw_count,
				COUNT(DISTINCT cr.id) as clean_count
			FROM dbo.SearchTerms st
			LEFT JOIN dbo.RawResults rr ON st.id = rr.term_id {mode_filter}
			LEFT JOIN dbo.CleanResults cr ON rr.id = cr.raw_id
			GROUP BY st.id, st.term_text, rr.engine
			ORDER BY st.id, rr.engine
		"""
		rows = self.execute_query(query, params, fetch=True)
		return [
			(
				int(row[0]),
				str(row[1]),
				str(row[2]) if row[2] is not None else "",
				int(row[3]),
				int(row[4]),
			)
			for row in rows
		]

	def get_search_term_by_id(self, term_id: int) -> Tuple[int, str, str | None] | None:
		"""Fetch one search term by primary key.

		Returns:
			Tuple (id, term_text, group_name) or None when not found.
		"""
		rows = self.execute_query(
			"SELECT id, term_text, group_name FROM dbo.SearchTerms WHERE id = ?",
			[term_id],
			fetch=True,
		)
		if not rows:
			return None

		row = rows[0]
		group_name = str(row[2]) if row[2] is not None else None
		return (int(row[0]), str(row[1]), group_name)

	def delete_search_term(self, term_id: int) -> bool:
		"""Delete one search term and all cascading ETL rows.

		Returns:
			True if a row was deleted, False otherwise.
		"""
		with self.get_cursor() as cursor:
			cursor.execute("DELETE FROM dbo.SearchTerms WHERE id = ?", [term_id])
			return int(cursor.rowcount or 0) > 0

	def get_uncategorized_search_terms(self) -> List[Tuple[int, str, str | None]]:
		"""Return uncategorized search terms as (id, term_text, group_name)."""
		rows = self.execute_query(
			"""
				SELECT id, term_text, group_name
				FROM dbo.SearchTerms
				WHERE group_name IS NULL
				ORDER BY id
			""",
			fetch=True,
		)
		result: List[Tuple[int, str, str | None]] = []
		for row in rows:
			group_name = str(row[2]) if row[2] is not None else None
			result.append((int(row[0]), str(row[1]), group_name))
		return result

	def delete_search_terms_by_ids(self, term_ids: Sequence[int]) -> int:
		"""Delete multiple search terms by ID and return delete count."""
		unique_ids = sorted({int(value) for value in term_ids})
		if not unique_ids:
			return 0

		placeholders = ", ".join(["?" for _ in unique_ids])
		query = f"DELETE FROM dbo.SearchTerms WHERE id IN ({placeholders})"

		with self.get_cursor() as cursor:
			cursor.execute(query, unique_ids)
			return int(cursor.rowcount or 0)


def get_db_manager(autocommit: bool = False) -> DatabaseManager:
	"""Create and return a configured database manager instance."""
	return DatabaseManager(autocommit=autocommit)
