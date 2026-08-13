"""
transform_news.py — PySpark transformation job.

This script is submitted to the Spark cluster by Airflow's SparkSubmitOperator.
It runs INSIDE the Spark environment (not in the Airflow worker container).

How spark-submit works:
  spark-submit [config options] transform_news.py --date 2024-01-15 ...
  1. Spark master receives the submission
  2. Allocates an executor (worker process) on a worker node
  3. Copies this script to the worker and runs it
  4. The SparkSession connects back to the master to coordinate distributed work

Spark execution model (key concept):
  Your Python code (the "driver") describes WHAT to compute using DataFrames.
  Spark translates that into a physical execution plan.
  The actual computation is distributed across worker nodes ("executors").
  The driver never touches the actual data rows — executors do.

  Java/Spring analogy: think of the driver as an orchestration service
  that issues commands, and executors as worker services that process data.
  The DataFrame API is the command language.

Lazy evaluation (very important):
  Operations like .filter(), .withColumn(), .join() don't execute immediately.
  They build a logical plan (DAG of transformations).
  Execution only happens on "actions": .write(), .count(), .show(), .collect()
  This lets Spark's Catalyst optimizer reorder and merge operations for efficiency.
  Similar to how JPA builds a query lazily and only executes on .getResultList()
"""

import argparse
import logging
import os
import sys

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, ArrayType, TimestampType, IntegerType
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s"
)
logger = logging.getLogger(__name__)


# ── Schema definition ─────────────────────────────────────────────────

# Defining an explicit schema serves two purposes:
#   1. Performance: Spark doesn't need to scan the data to infer types
#   2. Correctness: rejects data that doesn't match expected structure
#
# StructType = table schema
# StructField = column definition (name, type, nullable)
# This is equivalent to defining a JPA entity class with field types.

RAW_SCHEMA = StructType([
    StructField("url",            StringType(),          nullable=False),
    StructField("title",          StringType(),          nullable=False),
    StructField("body",           StringType(),          nullable=True),
    StructField("source",         StringType(),          nullable=False),
    StructField("section",        StringType(),          nullable=True),
    StructField("published_at",   StringType(),          nullable=True),
    StructField("author",         StringType(),          nullable=True),
    StructField("tags",           ArrayType(StringType()), nullable=True),
    StructField("image_url",      StringType(),          nullable=True),
    StructField("scraped_at",     StringType(),          nullable=True),
    StructField("ingestion_date", StringType(),          nullable=True),
])


# ── SparkSession factory ──────────────────────────────────────────────

def create_spark_session(app_name: str = "NewsTransformation") -> SparkSession:
    """
    Creates (or retrieves existing) SparkSession.

    SparkSession is the entry point to Spark. Think of it like the
    ApplicationContext in Spring — it bootstraps everything.

    .builder: factory/builder pattern (identical concept to Java builders)
    .appName(): sets the name shown in Spark UI
    .getOrCreate(): returns existing session if one exists in this JVM,
                    otherwise creates new one. Safe to call multiple times.

    When submitted via spark-submit, Spark injects the master URL and
    cluster config automatically. The .master() call here is only for
    local development (spark://localhost:7077 or local[*]).
    """
    builder = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        # local[*]: run Spark in-process using all available CPU cores.
        # spark-submit's --master flag overrides this if a cluster is configured.
        # S3A configuration — how Spark reads/writes from MinIO
        # These mirror the spark.conf settings in the Airflow DAG
        .config("spark.hadoop.fs.s3a.endpoint",
                f"http://{os.environ.get('MINIO_ENDPOINT', 'minio:9000')}")
        .config("spark.hadoop.fs.s3a.access.key",
                os.environ.get("MINIO_ACCESS_KEY", "minioadmin"))
        .config("spark.hadoop.fs.s3a.secret.key",
                os.environ.get("MINIO_SECRET_KEY", "minioadmin123"))
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl",
                "org.apache.hadoop.fs.s3a.S3AFileSystem")
        # Reduce log verbosity (Spark is chatty by default)
        .config("spark.sql.adaptive.enabled", "true")
        # Adaptive Query Execution: Spark re-optimizes the plan at runtime
        # based on actual partition statistics. Generally leave this on.
    )

    return builder.getOrCreate()


# ── Transformation functions ──────────────────────────────────────────
# Each function takes a DataFrame and returns a transformed DataFrame.
# They're pure functions (no side effects) — easy to test and chain.
# This is the functional pipeline pattern.

def read_raw_data(spark: SparkSession, raw_bucket: str, date: str) -> DataFrame:
    """
    Reads all JSONL files from the raw zone for the given date.

    The path "s3a://news-raw/raw/*/date=2024-01-15/" uses a wildcard *
    to read all sources (detik, kompas, tempo) in one call.

    spark.read.json():
      - Reads JSONL format (one JSON object per line) by default
      - Can also read JSON arrays with multiLine option
      - schema= parameter enforces our defined schema
      - If schema is omitted, Spark infers it (slower, less reliable)
    """
    import boto3
    from botocore.config import Config

    # Check MinIO first — spark.read.json() on a missing path throws a cryptic
    # AnalysisException. A preflight check gives a clear error message instead.
    minio_endpoint = os.environ.get("MINIO_ENDPOINT", "minio:9000")
    s3 = boto3.client(
        "s3",
        endpoint_url=f"http://{minio_endpoint}",
        aws_access_key_id=os.environ.get("MINIO_ACCESS_KEY", "minioadmin"),
        aws_secret_access_key=os.environ.get("MINIO_SECRET_KEY", "minioadmin123"),
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )
    prefix = f"raw/"
    response = s3.list_objects_v2(Bucket=raw_bucket, Prefix=f"raw/", MaxKeys=1)
    if response.get("KeyCount", 0) == 0:
        logger.warning(f"No raw files found in s3://{raw_bucket}/raw/ — returning empty DataFrame")
        return spark.createDataFrame([], RAW_SCHEMA)

    # Glob pattern: s3a://bucket/raw/<any-source>/<date>/*.jsonl
    path = f"s3a://{raw_bucket}/raw/*/{date}/*.jsonl"
    logger.info(f"Reading raw data from: {path}")

    try:
        df = spark.read.json(path, schema=RAW_SCHEMA)
        count = df.count()
        # .count() is an ACTION — this is when Spark actually reads and counts the data
        logger.info(f"Read {count:,} raw records")
        return df
    except Exception as e:
        logger.warning(f"Could not read raw data for date {date}: {e}")
        logger.warning("Returning empty DataFrame — nothing to transform")
        return spark.createDataFrame([], RAW_SCHEMA)


def clean_and_validate(df: DataFrame) -> DataFrame:
    """
    Cleans and validates the raw data.

    DataFrame transformations are METHOD CHAINING — each returns a new DataFrame.
    The original df is IMMUTABLE — Spark DataFrames never mutate in place.
    (Like Java Streams or Kotlin sequences)

    F.col("column_name"): creates a Column reference
      Equivalent to df["column_name"] but works inside expressions.

    F.trim(): removes leading/trailing whitespace
    F.regexp_replace(): regex substitution
    F.when().otherwise(): like SQL CASE WHEN ... THEN ... ELSE ... END
    F.size(): returns length of array column
    F.length(): returns length of string column
    """
    logger.info("Cleaning and validating data...")

    return (
        df
        # ── Remove exact duplicates ──
        .dropDuplicates(["url"])
        # Spark compares all values of the specified columns.
        # Same URL scraped twice = keep only one row.

        # ── Filter out rows that are clearly broken ──
        .filter(F.col("url").isNotNull())
        .filter(F.col("title").isNotNull())
        .filter(F.col("title") != "")
        .filter(F.col("body").isNotNull())
        .filter(F.length(F.col("body")) > 100)
        # Articles shorter than 100 chars are likely stub pages or errors

        # ── Clean string columns ──
        .withColumn("title", F.trim(F.col("title")))
        .withColumn("body",  F.trim(F.col("body")))
        # .withColumn(name, expression): adds or replaces a column
        # Returns a NEW DataFrame with the modification — does NOT mutate df

        # ── Remove HTML entities that sometimes slip through ──
        .withColumn("body", F.regexp_replace(F.col("body"), r"&amp;",  "&"))
        .withColumn("body", F.regexp_replace(F.col("body"), r"&nbsp;", " "))
        .withColumn("body", F.regexp_replace(F.col("body"), r"&lt;",   "<"))
        .withColumn("body", F.regexp_replace(F.col("body"), r"&gt;",   ">"))
        # regexp_replace(column, pattern, replacement) — standard regex

        # ── Normalise source values ──
        .withColumn("source", F.lower(F.trim(F.col("source"))))
        .withColumn("section", F.lower(F.coalesce(F.col("section"), F.lit("general"))))
        # F.coalesce(a, b): returns first non-null value. Like SQL COALESCE.
        # F.lit("general"): creates a literal constant column (like SQL 'general')
    )


def enrich(df: DataFrame) -> DataFrame:
    """
    Adds derived/computed columns to the cleaned data.

    These enriched fields make the data much more useful for analytics
    without requiring re-scraping.
    """
    logger.info("Enriching data with derived columns...")

    return (
        df
        # ── Word count ──
        .withColumn(
            "word_count",
            F.size(F.split(F.col("body"), r"\s+"))
            # F.split(column, pattern): splits string into array by regex
            # F.size(array_column): returns array length
            # Result: number of words in the article body
        )

        # ── Tag count ──
        .withColumn(
            "tag_count",
            F.when(F.col("tags").isNull(), F.lit(0))
             .otherwise(F.size(F.col("tags")))
        )

        # ── Body character count ──
        .withColumn("body_length", F.length(F.col("body")))

        # ── Article "length category" ──
        .withColumn(
            "length_category",
            F.when(F.col("word_count") < 200,  F.lit("short"))
             .when(F.col("word_count") < 600,  F.lit("medium"))
             .when(F.col("word_count") < 1200, F.lit("long"))
             .otherwise(F.lit("very_long"))
            # F.when().when().otherwise() chains like:
            # if word_count < 200: "short"
            # elif word_count < 600: "medium"
            # elif word_count < 1200: "long"
            # else: "very_long"
        )

        # ── Has author flag ──
        .withColumn(
            "has_author",
            F.col("author").isNotNull() & (F.length(F.col("author")) > 0)
        )

        # ── Processing timestamp ──
        .withColumn("processed_at", F.current_timestamp())
        # current_timestamp() returns the time Spark executes this, not scrape time
    )


def write_curated(df: DataFrame, curated_bucket: str, date: str) -> None:
    """
    Writes the transformed DataFrame to the curated zone in Parquet format.

    Why Parquet (not JSON or CSV)?
      - Columnar storage: only reads columns you need (huge for analytics)
      - Built-in compression: typically 5-10x smaller than JSON
      - Typed: schema embedded in file, no type guessing
      - Splittable: Spark can read different parts in parallel
      - Native support in Spark, Pandas, DuckDB, Athena, BigQuery

    .partitionBy("source"):
      Splits data into separate folders by source value.
      On disk: curated/news/ingestion_date=2024-01-15/source=detik/
               curated/news/ingestion_date=2024-01-15/source=kompas/
      Benefit: queries filtering by source skip entire partitions (partition pruning)

    .mode("overwrite"):
      If the partition already exists, replace it.
      This makes the job IDEMPOTENT — safe to rerun without duplicates.
      Compare to .mode("append") which would add rows, creating duplicates on rerun.
    """
    output_path = f"s3a://{curated_bucket}/curated/news/ingestion_date={date}"
    logger.info(f"Writing curated data to: {output_path}")

    # Select only columns we want in the curated layer
    # (drop raw scraping metadata that's no longer needed)
    curated_df = df.select(
        "url", "title", "body", "source", "section",
        "published_at", "author", "tags",
        "word_count", "tag_count", "body_length", "length_category",
        "has_author", "processed_at", "ingestion_date"
    )

    (
        curated_df.write
        .mode("overwrite")
        .partitionBy("source")
        # Partition by source so the API can read one source efficiently
        .parquet(output_path)
    )

    logger.info("Write complete")


def compute_summary_stats(df: DataFrame, date: str) -> None:
    """
    Computes and logs aggregate statistics for monitoring.

    These stats go to the logs (visible in Airflow task logs).
    In production, you'd also write them to a metrics table or Prometheus.

    .groupBy().agg():
      Like SQL GROUP BY with aggregate functions.
      F.count()  = COUNT(*)
      F.avg()    = AVG(col)
      F.sum()    = SUM(col)
      F.min/max() = MIN/MAX(col)
    """
    logger.info("Computing summary statistics...")

    stats = (
        df.groupBy("source", "section")
        .agg(
            F.count("*").alias("article_count"),
            F.avg("word_count").alias("avg_word_count"),
            F.min("word_count").alias("min_word_count"),
            F.max("word_count").alias("max_word_count"),
        )
        .orderBy("source", "section")
    )

    # .show() is an action that prints to stdout (appears in Spark logs)
    # truncate=False: don't truncate long column values
    stats.show(truncate=False)


# ── Entry point ───────────────────────────────────────────────────────

def main():
    """
    Main entry point called by spark-submit.

    argparse: Python's standard CLI argument parser.
    Similar to Spring Boot's @Value("${app.date}") but for CLI args.
    """
    parser = argparse.ArgumentParser(description="News transformation job")
    parser.add_argument("--date",           required=True,  help="Processing date YYYY-MM-DD")
    parser.add_argument("--raw-bucket",     default="news-raw",     help="MinIO raw bucket name")
    parser.add_argument("--curated-bucket", default="news-curated", help="MinIO curated bucket name")
    args = parser.parse_args()

    logger.info(f"Starting transformation for date={args.date}")

    # Create SparkSession
    spark = create_spark_session()
    # Log Spark version for debugging
    logger.info(f"Spark version: {spark.version}")

    try:
        # ── Pipeline ──
        # These calls chain together, each returning a new DataFrame.
        # Nothing actually executes until write_curated() triggers the action.

        raw_df = read_raw_data(spark, args.raw_bucket, args.date)

        if raw_df.rdd.isEmpty():
            logger.warning("No data to process — skipping transform and write steps")
            return

        cleaned_df  = clean_and_validate(raw_df)
        enriched_df = enrich(cleaned_df)

        # Cache the enriched DataFrame since we use it twice
        # (once for writing, once for stats computation)
        # Without cache, Spark would recompute from scratch for each action.
        enriched_df.cache()

        # Actions (these trigger actual computation):
        write_curated(enriched_df, args.curated_bucket, args.date)
        compute_summary_stats(enriched_df, args.date)

        enriched_df.unpersist()  # Release cached memory

        logger.info("Transformation job completed successfully")

    except Exception as e:
        logger.error(f"Transformation failed: {e}", exc_info=True)
        sys.exit(1)  # Non-zero exit code signals failure to Airflow
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
