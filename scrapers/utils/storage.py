"""
storage.py — MinIO (data lake) read/write utilities.

MinIO speaks the S3 API, so we use boto3 — Amazon's official Python SDK.
This is one of the key advantages of MinIO: zero code changes when you
migrate to real AWS S3 later. Just change the endpoint_url.

What this file teaches:
  - boto3 client vs resource (client = low-level, resource = higher-level ORM)
  - JSON → bytes → S3 object (S3 stores bytes, not Python objects)
  - Parquet files with PyArrow (columnar storage format)
  - Context managers for connection lifecycle

boto3 mental model (compare to Spring):
  boto3.client()   → like a raw JDBC connection / RestTemplate
  boto3.resource() → like a JPA Repository (higher-level abstraction)
  We use client here for explicit control.
"""

import json
import logging
import os
from datetime import datetime
from io import BytesIO
from typing import Optional

import boto3
from botocore.exceptions import ClientError
from botocore.config import Config

logger = logging.getLogger(__name__)


def get_minio_client() -> boto3.client:
    """
    Creates and returns a boto3 S3 client configured for MinIO.

    boto3.client() parameters:
      service_name:      AWS service name. "s3" works for MinIO too.
      endpoint_url:      Override AWS endpoint with MinIO's URL.
                         This is the key setting that makes boto3 talk to MinIO.
      aws_access_key_id: MinIO's root user (equivalent to AWS access key)
      aws_secret_access_key: MinIO's root password
      config:            Extra settings. signature_version="s3v4" is required
                         for MinIO — it's the current S3 authentication protocol.

    Why read from env vars?
      Credentials should NEVER be hardcoded. os.environ.get() reads from the
      environment, which Docker Compose injects from your .env file.
      Default values ("minioadmin") are only for local development.
    """
    return boto3.client(
        service_name="s3",
        endpoint_url=f"http://{os.environ.get('MINIO_ENDPOINT', 'localhost:9000')}",
        aws_access_key_id=os.environ.get("MINIO_ACCESS_KEY", "minioadmin"),
        aws_secret_access_key=os.environ.get("MINIO_SECRET_KEY", "minioadmin123"),
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",  # MinIO doesn't enforce regions but boto3 requires one
    )


def upload_json(
    data: list[dict],
    bucket: str,
    key: str,
    client: Optional[boto3.client] = None
) -> str:
    """
    Serialises a list of dicts to JSON and uploads to MinIO.

    S3 stores objects, not files. An "object" is just:
      key   → the path/filename (e.g. "raw/news/2024-01-15/detik_batch_1.json")
      value → bytes (the actual data)

    Args:
        data:   list of article dicts
        bucket: e.g. "news-raw"
        key:    object key, e.g. "detik/2024-01-15/batch_001.json"

    Returns:
        The full s3a path (used by Spark to read the file)

    Why BytesIO?
      boto3.put_object() expects bytes or a file-like object.
      BytesIO wraps bytes in a file-like interface (has .read(), .seek(), etc.)
      json.dumps() → str → .encode("utf-8") → bytes → BytesIO
    """
    if client is None:
        client = get_minio_client()

    # Serialise: Python list[dict] → JSON string → UTF-8 bytes
    json_bytes = json.dumps(data, ensure_ascii=False, indent=2).encode("utf-8")
    # ensure_ascii=False preserves Indonesian characters (é, ñ, etc.)

    buffer = BytesIO(json_bytes)

    client.put_object(
        Bucket=bucket,
        Key=key,
        Body=buffer,
        ContentType="application/json",
    )

    s3_path = f"s3a://{bucket}/{key}"
    logger.info(f"Uploaded {len(data)} records to {s3_path} ({len(json_bytes):,} bytes)")
    return s3_path


def upload_json_lines(
    data: list[dict],
    bucket: str,
    key: str,
    client: Optional[boto3.client] = None
) -> str:
    """
    Uploads data as JSON Lines format (one JSON object per line).

    JSONL vs JSON array:
      JSON array:   [ {...}, {...}, {...} ]          ← entire file is one JSON value
      JSON Lines:   {...}\n{...}\n{...}              ← one record per line

    Why JSONL for data pipelines?
      - Streamable: you can process line by line without loading the whole file
      - Appendable: append new records without rewriting the whole file
      - Spark reads JSONL natively: spark.read.json("path/") auto-detects JSONL
      - Easier to grep/debug individual records

    Spark reads both formats, but JSONL is the industry standard for raw ingestion.
    """
    if client is None:
        client = get_minio_client()

    lines = [json.dumps(record, ensure_ascii=False) for record in data]
    jsonl_bytes = "\n".join(lines).encode("utf-8")

    client.put_object(
        Bucket=bucket,
        Key=key,
        Body=BytesIO(jsonl_bytes),
        ContentType="application/x-ndjson",  # MIME type for JSONL/NDJSON
    )

    s3_path = f"s3a://{bucket}/{key}"
    logger.info(f"Uploaded {len(data)} JSONL records to {s3_path}")
    return s3_path


def download_json(bucket: str, key: str, client=None) -> list[dict]:
    """
    Downloads and deserialises a JSON object from MinIO.

    get_object() returns a dict with metadata and a streaming Body.
    Body is a StreamingBody — you must call .read() to get the bytes.
    """
    if client is None:
        client = get_minio_client()

    response = client.get_object(Bucket=bucket, Key=key)
    raw_bytes = response["Body"].read()
    return json.loads(raw_bytes.decode("utf-8"))


def list_objects(bucket: str, prefix: str = "", client=None) -> list[str]:
    """
    Lists all object keys in a bucket with an optional prefix filter.

    S3/MinIO doesn't have "folders" — it's a flat key-value store.
    Prefixes simulate folder structure: "raw/news/2024-01-15/" is just
    a prefix that many keys happen to start with.

    list_objects_v2() is paginated — it returns max 1000 objects per call.
    The paginator handles multiple pages automatically.
    """
    if client is None:
        client = get_minio_client()

    paginator = client.get_paginator("list_objects_v2")
    pages = paginator.paginate(Bucket=bucket, Prefix=prefix)

    keys = []
    for page in pages:
        # "Contents" key only exists if the bucket has objects
        for obj in page.get("Contents", []):
            keys.append(obj["Key"])

    return keys


def object_exists(bucket: str, key: str, client=None) -> bool:
    """
    Checks if an object exists without downloading it.

    head_object() fetches metadata only (no body) — fast and cheap.
    It raises ClientError with code "404" if not found.
    """
    if client is None:
        client = get_minio_client()

    try:
        client.head_object(Bucket=bucket, Key=key)
        return True
    except ClientError as e:
        if e.response["Error"]["Code"] == "404":
            return False
        raise  # Re-raise unexpected errors (permissions, etc.)


def build_raw_key(source: str, ingestion_date: str, batch_id: str) -> str:
    """
    Builds a consistent S3 key (path) for raw data.

    Convention: raw/{source}/{YYYY-MM-DD}/{batch_id}.jsonl
    Example:    raw/detik/2024-01-15/batch_001.jsonl

    Why this structure?
      - Partitioned by source: easy to reprocess one source
      - Partitioned by date: efficient range queries in Spark
      - Spark can read entire "partitions": spark.read.json("raw/detik/2024-01-15/")
    """
    return f"raw/{source}/{ingestion_date}/{batch_id}.jsonl"


def build_curated_key(source: str, ingestion_date: str) -> str:
    """Builds the key for curated (post-Spark) data in Parquet format."""
    return f"curated/news/ingestion_date={ingestion_date}/source={source}/data.parquet"
