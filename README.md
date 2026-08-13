# Indonesian News Data Pipeline

A learning project for building a production-grade data pipeline using
Apache Airflow + PySpark + MinIO, scraping Indonesian news sites (Detik, Kompas, Tempo).

## Architecture

```
News Sites (Detik, Kompas, Tempo)
        │
        ▼
┌─────────────────┐
│  Scrapers       │  Python + BeautifulSoup
│  (ingestion)    │  Runs as Airflow tasks
└────────┬────────┘
         │ JSONL files
         ▼
┌─────────────────┐
│  MinIO          │  S3-compatible local data lake
│  (raw zone)     │  s3a://news-raw/raw/{source}/{date}/
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│  Apache Airflow │  Orchestration (DAGs, scheduling, retry)
│  (scheduler)    │  http://localhost:8080
└────────┬────────┘
         │ SparkSubmitOperator
         ▼
┌─────────────────┐
│  PySpark        │  Transformation (clean, enrich, aggregate)
│  (transform)    │  Reads raw JSONL → writes curated Parquet
└────────┬────────┘
         │ Parquet files
         ▼
┌─────────────────┐
│  MinIO          │  Curated zone
│  (curated zone) │  s3a://news-curated/curated/news/
└────────┬────────┘
         │
         ├──────────────────────┐
         ▼                      ▼
┌─────────────────┐    ┌─────────────────┐
│  FastAPI        │    │  BI Tools       │
│  + DuckDB       │    │  (Superset /    │
│  http://:8000   │    │   Metabase)     │
└─────────────────┘    └─────────────────┘
```

## Services & Ports

| Service            | URL                    | Credentials         |
|--------------------|------------------------|---------------------|
| Airflow UI         | http://localhost:8080  | admin / admin       |
| MinIO Console      | http://localhost:9001  | minioadmin / minioadmin123 |
| MinIO S3 API       | http://localhost:9000  | —                   |
| Spark Master UI    | http://localhost:8181  | —                   |
| FastAPI Swagger    | http://localhost:8000/docs | —               |

---

## Quick Start (WSL + Docker)

### 1. Prerequisites

```bash
# Make sure Docker is running in Windows and accessible from WSL
docker --version     # should show Docker version
docker compose version  # should show v2.x

# Clone / copy this project into your WSL home directory
# Working in WSL's native filesystem (/home/user/) is much faster than
# working in /mnt/c/ (Windows filesystem mounted into WSL)
cd ~
# copy the project here
cd indonesian-news-pipeline
```

### 2. Initial setup

```bash
# Create your .env file from the example
cp .env.example .env

# Set your WSL user ID (important — Airflow file permissions depend on this)
echo "AIRFLOW_UID=$(id -u)" >> .env

# Verify it looks right
cat .env
```

### 3. Start infrastructure (MinIO + Postgres + Redis)

Start the infrastructure layer first, then Airflow on top.
This way you can verify each layer works before adding complexity.

```bash
# Start only the infrastructure services
docker compose up -d postgres redis minio

# Wait ~10 seconds, then verify they're healthy
docker compose ps

# Create MinIO buckets
docker compose up minio-init

# Open MinIO console to verify buckets exist:
# http://localhost:9001  (minioadmin / minioadmin123)
```

### 4. Start Airflow

```bash
# One-time: initialise the Airflow metadata database and create admin user
docker compose up airflow-init

# Wait for it to complete (it exits when done — check with: docker compose ps)

# Start Airflow services
docker compose up -d airflow-webserver airflow-scheduler airflow-worker

# Wait ~30 seconds for startup, then check:
docker compose ps

# Open Airflow UI: http://localhost:8080 (admin / admin)
```

### 5. Configure the Spark connection in Airflow

The SparkSubmitOperator needs to know where the Spark master is.
You configure this in the Airflow UI (not in code, so credentials aren't in git).

```
1. Go to http://localhost:8080
2. Admin → Connections → + Add Connection
3. Fill in:
   Connection Id:   spark_default
   Connection Type: Spark
   Host:            spark://spark-master
   Port:            7077
4. Save
```

### 6. Start Spark

```bash
docker compose up -d spark-master spark-worker
# Spark UI: http://localhost:8181
```

### 7. Start the FastAPI service

```bash
docker compose up -d api
# API docs: http://localhost:8000/docs
```

### 8. Run the pipeline

#### Option A: Manual trigger from Airflow UI
```
1. http://localhost:8080
2. Find "indonesian_news_pipeline" DAG
3. Toggle the DAG ON (the blue/grey switch)
4. Click the "play" button → Trigger DAG
5. Watch the task graph: Tasks turn green as they complete
```

#### Option B: Trigger via Airflow CLI
```bash
docker compose exec airflow-scheduler \
  airflow dags trigger indonesian_news_pipeline
```

#### Option C: Run a scraper directly (for testing)
```bash
docker compose exec airflow-worker python3 -c "
import sys
sys.path.insert(0, '/opt/airflow/scrapers')
from sources.detik import DetikScraper
scraper = DetikScraper(request_delay=1)
urls = scraper.get_article_urls()
print(f'Found {len(urls)} URLs')
print(urls[:3])
"
```

---

## Project Structure

```
indonesian-news-pipeline/
│
├── docker-compose.yml          ← All services defined here
├── .env.example                ← Copy to .env and fill in
│
├── scrapers/                   ← Python scraping package
│   ├── __init__.py
│   ├── sources/
│   │   ├── detik.py            ← Detik.com scraper
│   │   ├── kompas.py           ← Kompas.com scraper
│   │   └── tempo.py            ← Tempo.co scraper
│   └── utils/
│       ├── base_scraper.py     ← Abstract base class (shared logic)
│       └── storage.py          ← MinIO read/write utilities
│
├── airflow/
│   └── dags/
│       └── scrape_news_dag.py  ← Main pipeline DAG
│
├── spark_jobs/
│   └── transform_news.py       ← PySpark transformation job
│
├── api/                        ← FastAPI backend
│   ├── main.py                 ← App factory + middleware
│   ├── routers/
│   │   ├── articles.py         ← Article endpoints
│   │   ├── sources.py          ← Source summary endpoints
│   │   └── stats.py            ← Stats/analytics endpoints
│   ├── schemas/
│   │   └── article.py          ← Pydantic response models
│   ├── services/
│   │   └── data_service.py     ← DuckDB queries (data lake reads)
│   ├── requirements.txt
│   └── Dockerfile
│
└── tests/
    ├── scrapers/
    ├── spark/
    └── api/
```

---

## Data Lake Structure (MinIO)

```
news-raw/                           ← Raw zone (immutable)
  raw/
    detik/
      2024-01-15/
        batch_001.jsonl             ← One JSONL per scrape run
    kompas/
      2024-01-15/
        batch_001.jsonl
    tempo/
      2024-01-15/
        batch_001.jsonl

news-curated/                       ← Curated zone (Spark output)
  curated/
    news/
      ingestion_date=2024-01-15/    ← Hive partition
        source=detik/               ← Sub-partition
          data.parquet
        source=kompas/
          data.parquet
        source=tempo/
          data.parquet
```

---

## Understanding Key Concepts

### Why Airflow instead of a cron job?

A cron job runs a script. Airflow runs a *pipeline*:
- Each step is a separate task with its own retry, timeout, and logs
- Tasks run in parallel where possible (the 3 scrapers run simultaneously)
- Failed tasks don't affect other branches; you retry just the failed task
- The UI shows you exactly what failed and why, with full logs
- You can backfill: run the pipeline for past dates if you add a new source

### Why PySpark instead of Pandas?

For learning: Spark teaches distributed thinking that scales to TB/PB.
Practical differences:
- Spark is lazy (builds a plan, executes once) — Pandas is eager (runs immediately)
- Spark DataFrames are immutable — Pandas are mutable
- Spark runs on a cluster — Pandas runs on one machine
- Spark reads Parquet/S3 natively — Pandas needs more setup

For this data size (thousands of articles), Pandas would be faster.
Spark becomes necessary at millions+ of records.

### Why Parquet instead of JSON/CSV?

Columnar format — if you query only "title" and "source", Spark only
reads those two columns from disk, skipping "body" entirely.
JSON/CSV are row-based — you'd read everything just to get two columns.
This is a 10-100x performance difference at scale.

### Why MinIO instead of real S3/ADLS?

MinIO is API-compatible with S3. All your boto3 and Spark S3A code
works identically. When you're ready to move to cloud, change only:
- endpoint_url in boto3
- spark.hadoop.fs.s3a.endpoint in Spark config
- The bucket names

No application code changes needed.

---

## Common Issues (WSL + Docker)

**Airflow tasks fail with permission errors on logs:**
```bash
mkdir -p ./airflow/logs && chmod 777 ./airflow/logs
```

**MinIO not accessible:**
```bash
# Check MinIO health
curl http://localhost:9000/minio/health/live

# Check logs
docker compose logs minio
```

**Spark job fails to connect to MinIO:**
```
The S3A connector needs hadoop-aws JAR. The SparkSubmitOperator
passes --packages which downloads it automatically. If offline,
pre-download and place in Spark's jars folder.
```

**"ModuleNotFoundError: No module named 'sources'":**
```
Check that PYTHONPATH includes /opt/airflow/scrapers in docker-compose.yml
environment section under x-airflow-common.
```

---

## Next Steps

Once this pipeline runs:

1. **Add more sources:** Copy `detik.py` as a template, override `SOURCE_NAME`,
   `BASE_URL`, `SECTIONS`, and the two abstract methods.

2. **Add e-commerce scraping:** Tokopedia/Shopee use JavaScript rendering.
   Add Playwright to the Airflow image and create a `PlaywrightScraper`
   base class that extends `BaseScraper` but overrides `_get()`.

3. **Add a BI dashboard:** Connect Apache Superset to MinIO via DuckDB,
   or export Parquet to Postgres for Metabase.

4. **Migrate to cloud:** Replace MinIO endpoint with real ADLS/S3/GCS.
   Only the endpoint and credentials change — all pipeline code stays identical.

5. **Add data quality checks:** Install `great_expectations` and add a
   validation task between the Spark transform and the notify task.
