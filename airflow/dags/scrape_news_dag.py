"""
scrape_news_dag.py — Main Airflow DAG for the Indonesian News Pipeline.

This file is the heart of the orchestration layer.

How Airflow discovers DAGs:
  The Airflow Scheduler scans the dags/ folder every N seconds (configurable).
  Any Python file that contains a DAG object at module level is picked up.
  That means: just dropping this file into dags/ is enough — no registration needed.
  This is different from Spring @Bean — there's no explicit wiring.

DAG execution model (important to understand):
  1. Scheduler reads this file → finds the DAG object
  2. Scheduler checks: is a run due? (based on schedule_interval + last run)
  3. If yes → creates a DagRun, creates TaskInstances for each task
  4. Scheduler pushes ready tasks to the Celery queue (Redis)
  5. Worker container picks up tasks from queue → executes them
  6. Task results/states written back to Postgres metadata DB
  7. Webserver reads from Postgres to render the UI

XCom (Cross-Communication):
  Tasks can pass small values to each other via XCom.
  task_instance.xcom_push(key, value) → stores in Postgres
  task_instance.xcom_pull(task_ids, key) → retrieves from Postgres
  We use XCom to pass scrape stats between tasks.
  ⚠ XCom is for small metadata (counts, paths), NOT large data (article lists).
  Large data goes directly to MinIO.
"""

import json
import logging
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.utils.dates import days_ago

# Import our scrapers — works because PYTHONPATH includes /opt/airflow/scrapers
# (set in docker-compose.yml environment section)
from sources.detik import DetikScraper
from sources.kompas import KompasScraper
from sources.tempo import TempoScraper
from utils.storage import upload_json_lines, build_raw_key, get_minio_client

logger = logging.getLogger(__name__)

# ── DAG-level constants ───────────────────────────────────────────────

RAW_BUCKET = os.environ.get("MINIO_BUCKET_RAW", "news-raw")
CURATED_BUCKET = os.environ.get("MINIO_BUCKET_CURATED", "news-curated")

# ── Default arguments ─────────────────────────────────────────────────

default_args = {
    "owner": "data-team",
    "depends_on_past": False,
    # depends_on_past=True: task won't run if the SAME task in the PREVIOUS
    # DAG run failed. Useful for incremental jobs. False = run independently.

    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    # exponential_backoff: retry waits grow: 5min → 10min → 20min
    # Prevents hammering a temporarily down service
}


# ── Task functions ────────────────────────────────────────────────────
# Each function below becomes a PythonOperator task.
# The **context parameter receives Airflow's runtime context dict,
# which includes: ti (TaskInstance), ds (date string), dag_run, etc.
# This is Airflow's dependency injection — similar to Spring's @Autowired
# but passed as function arguments rather than field injection.

def scrape_source(source_name: str, scraper_class, **context) -> dict:
    """
    Generic scrape function — runs one scraper and saves results to MinIO.

    Why generic? We have 3 scrapers (Detik, Kompas, Tempo) but the logic
    is identical. We parameterise with source_name + scraper_class.
    Each source gets its own task but shares this function body.

    Returns a stats dict that gets pushed to XCom automatically.
    (PythonOperator pushes the return value to XCom as "return_value")

    context["ds"]:
      Airflow's logical date for this DAG run, as "YYYY-MM-DD" string.
      For a run scheduled at 2024-01-15 06:00 UTC, ds = "2024-01-15".
      CRITICAL: This is the logical date, not the actual execution time.
      If Airflow is backfilling missed runs, ds could be a past date.
      Always use ds for file naming — it makes reruns idempotent.
    """
    ds = context["ds"]  # "2024-01-15"
    ti = context["ti"]  # TaskInstance — used for XCom

    logger.info(f"Starting {source_name} scrape for date {ds}")

    # Instantiate the scraper with polite defaults
    scraper = scraper_class(
        request_delay=float(os.environ.get("SCRAPER_REQUEST_DELAY", "2")),
        timeout=int(os.environ.get("SCRAPER_TIMEOUT", "15")),
    )

    # Run the scrape — returns list of dicts
    articles = scraper.scrape_all()

    if not articles:
        logger.warning(f"No articles scraped from {source_name}")
        return {"source": source_name, "count": 0, "path": None}

    # Build the storage key: raw/detik/2024-01-15/batch_001.jsonl
    key = build_raw_key(
        source=source_name,
        ingestion_date=ds,
        batch_id="batch_001"
    )

    # Upload to MinIO
    client = get_minio_client()
    s3_path = upload_json_lines(articles, bucket=RAW_BUCKET, key=key, client=client)

    stats = {
        "source": source_name,
        "count": len(articles),
        "path": s3_path,
        "date": ds,
    }

    logger.info(f"Scrape complete: {stats}")
    return stats
    # This dict is automatically pushed to XCom as "return_value"
    # by PythonOperator. The validate task pulls it from here.


def validate_raw_data(**context):
    """
    Validates that scraping produced usable data before triggering Spark.

    This is a quality gate — if all scrapers failed, we should fail the
    pipeline loudly rather than run Spark on empty data.

    XCom pull pattern:
      xcom_pull(task_ids="task_name", key="return_value")
      → retrieves what that task returned

      xcom_pull(task_ids=["task_a", "task_b"])  ← list of task IDs
      → returns list of their return values
    """
    ti = context["ti"]

    # Pull results from all three scrape tasks
    scrape_results = ti.xcom_pull(
        task_ids=["scrape_detik", "scrape_kompas", "scrape_tempo"]
    )
    # scrape_results is a list: [detik_stats, kompas_stats, tempo_stats]
    # Some may be None if the task failed (XCom returns None on task failure)

    total_articles = 0
    failed_sources = []

    for result in scrape_results:
        if result is None:
            failed_sources.append("unknown (task failed)")
        elif result["count"] == 0:
            failed_sources.append(result["source"])
        else:
            total_articles += result["count"]

    logger.info(f"Validation: {total_articles} total articles collected")

    if failed_sources:
        logger.warning(f"Sources with issues: {failed_sources}")

    if total_articles == 0:
        # Raising an exception fails the task and stops downstream tasks
        raise ValueError(
            "No articles collected from any source. "
            "Check scraper logs and network connectivity."
        )

    logger.info(f"Validation passed: {total_articles} articles ready for Spark")
    return {"total_articles": total_articles, "date": context["ds"]}


def notify_completion(**context):
    """
    Final task: logs pipeline completion stats.

    In production, this would send a Slack message, email, or update
    a monitoring dashboard. For now it's a structured log entry.
    """
    ti = context["ti"]
    ds = context["ds"]

    # Pull the validation stats
    validation_stats = ti.xcom_pull(task_ids="validate_raw_data")

    logger.info(
        f"Pipeline completed successfully for {ds}. "
        f"Stats: {json.dumps(validation_stats)}"
    )


# ── DAG definition ────────────────────────────────────────────────────

with DAG(
    dag_id="indonesian_news_pipeline",

    description="Scrapes Indonesian news sites daily and processes with Spark",

    default_args=default_args,

    start_date=days_ago(1),
    # days_ago(1): start yesterday. Combined with catchup=False, this means
    # "start running from now, with yesterday as the first logical date"

    schedule_interval="0 2 * * *",
    # Cron: "0 2 * * *" = every day at 02:00 UTC = 09:00 WIB
    # Cron format: minute hour day_of_month month day_of_week
    # Use https://crontab.guru/ to build/verify cron expressions

    catchup=False,
    # catchup=False: don't run missed executions when the DAG is first enabled.
    # catchup=True would backfill all missed runs since start_date — dangerous
    # for scrapers (would hammer the news sites).

    tags=["news", "scraping", "indonesia"],
    # Tags are just labels visible in the Airflow UI for filtering DAGs

    max_active_runs=1,
    # Only allow one run of this DAG at a time.
    # Prevents two runs overlapping and writing to the same MinIO paths.

) as dag:

    # ── Task: Pipeline start marker ──
    start = EmptyOperator(task_id="start")
    # EmptyOperator: does nothing. Used as a visual anchor in the DAG graph.
    # In older Airflow versions this was called DummyOperator.

    # ── Tasks: Scrape each source ──
    # We use op_kwargs to pass source-specific parameters to the shared function.
    # op_kwargs: dict of keyword arguments passed to python_callable
    # This is like configuring a Spring bean with @Value properties.

    scrape_detik = PythonOperator(
        task_id="scrape_detik",
        python_callable=scrape_source,
        op_kwargs={
            "source_name": "detik",
            "scraper_class": DetikScraper,
        },
        # execution_timeout: if this task takes longer than 30 min, kill it
        execution_timeout=timedelta(minutes=30),
    )

    scrape_kompas = PythonOperator(
        task_id="scrape_kompas",
        python_callable=scrape_source,
        op_kwargs={
            "source_name": "kompas",
            "scraper_class": KompasScraper,
        },
        execution_timeout=timedelta(minutes=30),
    )

    scrape_tempo = PythonOperator(
        task_id="scrape_tempo",
        python_callable=scrape_source,
        op_kwargs={
            "source_name": "tempo",
            "scraper_class": TempoScraper,
        },
        execution_timeout=timedelta(minutes=30),
    )

    # ── Task: Validate ──
    validate = PythonOperator(
        task_id="validate_raw_data",
        python_callable=validate_raw_data,
        trigger_rule="all_done",
        # trigger_rule="all_done": run this task even if some upstream tasks failed.
        # Default is "all_success" (only runs if ALL upstream tasks succeeded).
        # We want validation to run even if one scraper fails — so we can report
        # partial success rather than skipping validation entirely.
        #
        # Other useful trigger rules:
        #   "one_success"    → run if at least one upstream succeeded
        #   "none_failed"    → run if no upstream tasks failed (skipped is OK)
        #   "all_failed"     → run only if all upstream failed (alerting use case)
    )

    # ── Task: Spark transformation ──
    transform = SparkSubmitOperator(
        task_id="spark_transform",
        application="/opt/airflow/spark_jobs/transform_news.py",
        # Path inside the container (mounted from ./spark_jobs/)

        conn_id="spark_default",
        # conn_id refers to a Connection defined in Airflow's UI or env vars.
        # Go to: Airflow UI → Admin → Connections → spark_default
        # Set: Connection Type=Spark, Host=spark://spark-master, Port=7077

        application_args=[
            "--date", "{{ ds }}",
            # {{ ds }} is a Jinja template — Airflow resolves it to the run date
            # at execution time. So this becomes: --date 2024-01-15
            "--raw-bucket", RAW_BUCKET,
            "--curated-bucket", CURATED_BUCKET,
        ],

        # Spark configuration: passed as --conf to spark-submit
        conf={
            # S3A filesystem configuration for MinIO
            # spark.hadoop.fs.s3a.* = Hadoop S3A connector settings
            "spark.hadoop.fs.s3a.endpoint": "http://minio:9000",
            "spark.hadoop.fs.s3a.access.key": os.environ.get("MINIO_ACCESS_KEY", "minioadmin"),
            "spark.hadoop.fs.s3a.secret.key": os.environ.get("MINIO_SECRET_KEY", "minioadmin123"),
            "spark.hadoop.fs.s3a.path.style.access": "true",
            # path.style.access=true: uses http://host/bucket/key format
            # vs virtual-hosted style: http://bucket.host/key
            # MinIO requires path style. AWS S3 prefers virtual-hosted.
            "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        },

        # Packages to download from Maven Central
        # hadoop-aws provides the S3A filesystem connector
        # aws-java-sdk-bundle provides the AWS SDK that S3A depends on
        packages="org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262",

        execution_timeout=timedelta(minutes=60),
    )

    # ── Task: Notify completion ──
    notify = PythonOperator(
        task_id="notify_completion",
        python_callable=notify_completion,
    )

    end = EmptyOperator(task_id="end")

    # ── Task dependencies (the DAG graph) ──
    #
    # Visual representation:
    #
    #                  ┌─ scrape_detik ──┐
    #  start ──────────┤─ scrape_kompas ─├── validate ── transform ── notify ── end
    #                  └─ scrape_tempo ──┘
    #
    # The three scrape tasks run IN PARALLEL (no dependency between them).
    # validate waits for ALL three to finish (trigger_rule="all_done").
    # Everything after validate is sequential.

    # >> sets downstream: left task runs before right task
    # [list] fans out: start fans into all three scrape tasks simultaneously
    start >> [scrape_detik, scrape_kompas, scrape_tempo]
    [scrape_detik, scrape_kompas, scrape_tempo] >> validate
    validate >> transform >> notify >> end
