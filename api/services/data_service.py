"""
services/data_service.py — Business logic for reading from the data lake.

In a Spring app this would be a @Service class with @Repository injection.
Here we use FastAPI's Depends() pattern for dependency injection.

Why read Parquet directly in FastAPI instead of using a database?
  For a learning project, this shows the full pipeline: data lives in the
  data lake (MinIO/Parquet) and the API reads it there.
  In production you'd typically load curated data into a warehouse
  (Postgres, DuckDB, BigQuery) for faster queries.

  For now we use DuckDB — an in-process analytical database that reads
  Parquet files directly with SQL. No server needed, no schema setup.
  It's perfect for reading data lake files in an API context.
  Think of it as "SQLite but for analytics / Parquet files".
"""

import logging
import os
from typing import Optional

import duckdb
import boto3
from botocore.config import Config
from schemas.article import ArticleResponse

logger = logging.getLogger(__name__)


class DataService:
    """
    Service for querying curated news data from MinIO via DuckDB.

    DuckDB can read Parquet files directly from S3/MinIO using its
    httpfs extension. It handles predicate pushdown automatically —
    if you filter by date, DuckDB only reads matching Parquet files.
    """

    def __init__(self):
        self.curated_bucket = os.environ.get("MINIO_BUCKET_CURATED", "news-curated")
        self.minio_endpoint  = os.environ.get("MINIO_ENDPOINT",    "minio:9000")
        self.access_key      = os.environ.get("MINIO_ACCESS_KEY",  "minioadmin")
        self.secret_key      = os.environ.get("MINIO_SECRET_KEY",  "minioadmin123")
        self._conn = self._init_duckdb()

    def _init_duckdb(self) -> duckdb.DuckDBPyConnection:
        """
        Initialises DuckDB with S3/MinIO credentials.

        duckdb.connect() creates an in-memory database (":memory:").
        DuckDB also supports file-based DBs: duckdb.connect("my.db")
        but in-memory is fine for a stateless API.

        INSTALL / LOAD httpfs:
          DuckDB extensions are like plugins.
          httpfs adds support for reading remote files (S3, HTTP, GCS).
          install = download from registry (once)
          load    = activate for this session
        """
        conn = duckdb.connect(":memory:")
        conn.execute("LOAD httpfs;")

        # DuckDB 1.x uses CREATE SECRET for S3 credentials.
        # This replaces the old SET s3_* syntax from 0.x.
        # CREATE OR REPLACE means it's safe to call multiple times.
        conn.execute(f"""
            CREATE OR REPLACE SECRET minio_secret (
                TYPE s3,
                KEY_ID '{self.access_key}',
                SECRET '{self.secret_key}',
                ENDPOINT '{self.minio_endpoint}',
                USE_SSL false,
                URL_STYLE 'path'
            );
        """)

        logger.info("DuckDB initialised with MinIO connection")
        return conn

    def _parquet_glob(self, date: Optional[str] = None, source: Optional[str] = None) -> str:
        """
        Builds the S3 glob path for Parquet files.

        Parquet partition layout (created by PySpark .partitionBy()):
          s3://news-curated/curated/news/ingestion_date=2024-01-15/source=detik/data.parquet

        DuckDB reads Hive partitioning automatically:
          read_parquet('s3://.../**/*.parquet', hive_partitioning=true)
          adds "ingestion_date" and "source" as columns from the folder names.
        """
        base = f"s3://{self.curated_bucket}/curated/news"

        if date and source:
            path = f"{base}/ingestion_date={date}/source={source}/*.parquet"
        elif date:
            path = f"{base}/ingestion_date={date}/**/*.parquet"
        elif source:
            path = f"{base}/**/source={source}/*.parquet"
        else:
            path = f"{base}/**/*.parquet"

        return path

    def _query(self, sql: str, params: list = None) -> list[dict]:
        """
        Executes a DuckDB SQL query and returns results as list of dicts.

        Uses fetchall() + description to avoid a pandas/numpy dependency.
        cursor.description gives column names; zip() pairs them with row values.
        """
        try:
            cursor = self._conn.execute(sql, params or [])
            columns = [col[0] for col in cursor.description]
            rows = cursor.fetchall()
            return [dict(zip(columns, row)) for row in rows]
        except Exception as e:
            logger.error(f"DuckDB query failed: {e}\nSQL: {sql}")
            return []

    def get_articles(
        self,
        source:  Optional[str] = None,
        section: Optional[str] = None,
        date:    Optional[str] = None,
        limit:   int = 50,
        offset:  int = 0,
    ) -> list[dict]:
        """Queries articles with optional filters."""
        path = self._parquet_glob(date=date, source=source)

        # Build WHERE clauses dynamically
        # Using ? placeholders for parameterised queries (prevents SQL injection,
        # same principle as PreparedStatement in JDBC)
        conditions = []
        params = []

        if source:
            conditions.append("source = ?")
            params.append(source)
        if section:
            conditions.append("section = ?")
            params.append(section)

        where_clause = f"WHERE {' AND '.join(conditions)}" if conditions else ""

        sql = f"""
            SELECT url, title, source, section, author, published_at,
                   tags, word_count, length_category,
                   CAST(ingestion_date AS VARCHAR) as ingestion_date
            FROM read_parquet('{path}', hive_partitioning=true)
            {where_clause}
            ORDER BY ingestion_date DESC
            LIMIT {limit} OFFSET {offset}
        """
        return self._query(sql, params)

    def search_articles(
        self,
        query:  str,
        source: Optional[str] = None,
        limit:  int = 20,
    ) -> list[dict]:
        """Full-text search using DuckDB's ILIKE (case-insensitive LIKE)."""
        path = self._parquet_glob(source=source)
        search_term = f"%{query}%"

        sql = f"""
            SELECT url, title, source, section, author, published_at,
                   word_count, length_category,
                   CAST(ingestion_date AS VARCHAR) as ingestion_date
            FROM read_parquet('{path}', hive_partitioning=true)
            WHERE title ILIKE ? OR body ILIKE ?
            ORDER BY ingestion_date DESC
            LIMIT {limit}
        """
        return self._query(sql, [search_term, search_term])

    def get_article_by_id(self, article_id: str) -> Optional[dict]:
        """Gets a single article by URL (used as unique ID)."""
        path = self._parquet_glob()
        results = self._query(
            f"SELECT * FROM read_parquet('{path}', hive_partitioning=true) WHERE url = ?",
            [article_id]
        )
        return results[0] if results else None

    def get_sources_summary(self) -> list[dict]:
        """Returns article counts per source."""
        path = self._parquet_glob()
        return self._query(f"""
            SELECT source,
                   COUNT(*) as article_count,
                   AVG(word_count) as avg_word_count,
                   CAST(MAX(ingestion_date) AS VARCHAR) as latest_date
            FROM read_parquet('{path}', hive_partitioning=true)
            GROUP BY source
            ORDER BY article_count DESC
        """)

    def get_daily_stats(self, date: Optional[str] = None) -> list[dict]:
        """Returns per-day article counts."""
        path = self._parquet_glob(date=date)
        return self._query(f"""
            SELECT CAST(ingestion_date AS VARCHAR) as ingestion_date,
                   source, COUNT(*) as article_count
            FROM read_parquet('{path}', hive_partitioning=true)
            GROUP BY ingestion_date, source
            ORDER BY ingestion_date DESC, source
        """)

    def get_section_stats(self) -> list[dict]:
        """Returns article counts per section."""
        path = self._parquet_glob()
        return self._query(f"""
            SELECT section, source, COUNT(*) as article_count
            FROM read_parquet('{path}', hive_partitioning=true)
            GROUP BY section, source
            ORDER BY article_count DESC
        """)


# ── Dependency factory ────────────────────────────────────────────────
# This function is used with FastAPI's Depends() for dependency injection.
# FastAPI calls this function to create/retrieve the service instance.
# In production you'd use a singleton pattern or a connection pool.

_service_instance: Optional[DataService] = None


def get_data_service() -> DataService:
    """
    Dependency factory for DataService.

    Simple singleton: create once, reuse on every request.
    FastAPI's Depends() will call this for every endpoint that declares
    service: DataService = Depends(get_data_service)
    """
    global _service_instance
    if _service_instance is None:
        _service_instance = DataService()
    return _service_instance
