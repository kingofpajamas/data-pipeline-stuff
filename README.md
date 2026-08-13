# 🗞️ Indonesian News Data Pipeline

An end-to-end data pipeline project that scrapes Indonesian news sites, stores raw data in a local data lake, transforms it with PySpark, and serves analytics via a REST API.

Built to practice **production-grade data engineering patterns**: orchestration, distributed processing, lakehouse architecture, and API serving layers.

**Sources:** Detik · Kompas · Tempo

---

## 🏗️ Architecture

```
News Sites (Detik, Kompas, Tempo)
        │
        ▼
┌─────────────────┐
│  Scrapers       │  Python + BeautifulSoup
│  (ingestion)    │  Runs as parallel Airflow tasks
└────────┬────────┘
         │ JSONL files
         ▼
┌─────────────────┐
│  MinIO          │  S3-compatible local data lake
│  (Bronze zone)  │  s3a://news-raw/raw/{source}/{date}/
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
         │ Parquet files (partitioned by date + source)
         ▼
┌─────────────────┐
│  MinIO          │  Curated zone (Silver)
│  (Silver zone)  │  s3a://news-curated/curated/news/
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

### Why This Architecture?

| Decision | Reason |
|---|---|
| **Airflow over cron** | Task-level retry, parallel execution, backfill support, full audit log |
| **PySpark over Pandas** | Distributed processing mindset; identical code migrates to cloud Spark clusters |
| **Parquet over JSON/CSV** | Columnar format — 10-100x faster for analytical queries at scale |
| **MinIO over real S3** | S3-API compatible locally; only endpoint config changes when migrating to ADLS/S3/GCS |

---

## 🔑 Key Engineering Patterns

- **Medallion-style layering** — raw JSONL (Bronze) → curated Parquet (Silver) with clear separation of concerns
- **Hive-style partitioning** — `ingestion_date=YYYY-MM-DD/source=detik/` enables partition pruning on large datasets
- **Parallel ingestion** — three scrapers run simultaneously as independent Airflow tasks; one failure doesn't block others
- **Idempotent design** — re-running a DAG for the same date overwrites the same partition safely
- **Decoupled serving** — FastAPI + DuckDB reads directly from Parquet files without a separate database server

---

## 🧰 Tech Stack

| Layer | Technology |
|---|---|
| Orchestration | Apache Airflow 2.x |
| Processing | Apache Spark / PySpark |
| Storage | MinIO (S3-compatible) |
| Serving | FastAPI + DuckDB |
| Scraping | Python + BeautifulSoup |
| Format | JSONL (raw) → Parquet (curated) |
| Infrastructure | Docker + Docker Compose |

---

## Services & Ports

| Service | URL | Credentials |
|---|---|---|
| Airflow UI | http://localhost:8080 | admin / admin |
| MinIO Console | http://localhost:9001 | minioadmin / minioadmin123 |
| MinIO S3 API | http://localhost:9000 | — |
| Spark Master UI | http://localhost:8181 | — |
| FastAPI Swagger | http://localhost:8000/docs | — |

---

## 🚀 Quick Start (WSL + Docker)

### 1. Prerequisites

```bash
docker --version        # Docker must be running
docker compose version  # Should show v2.x
cd ~
cd indonesian-news-pipeline
```

### 2. Initial Setup

```bash
cp .env.example .env
echo "AIRFLOW_UID=$(id -u)" >> .env
cat .env
```

### 3. Start Infrastructure

```bash
docker compose up -d postgres redis minio
docker compose up minio-init
# Verify: http://localhost:9001
```

### 4. Start Airflow

```bash
docker compose up airflow-init
docker compose up -d airflow-webserver airflow-scheduler airflow-worker
# UI: http://localhost:8080 (admin / admin)
```

### 5. Configure Spark Connection in Airflow

```
Admin → Connections → Add Connection
Connection Id:   spark_default
Connection Type: Spark
Host:            spark://spark-master
Port:            7077
```

### 6. Start Spark & API

```bash
docker compose up -d spark-master spark-worker
docker compose up -d api
```

### 7. Run the Pipeline

**Via Airflow UI:**
```
1. http://localhost:8080
2. Find "indonesian_news_pipeline" DAG
3. Toggle ON → Click Play → Trigger DAG
4. Watch tasks turn green as they complete
```

**Via CLI:**
```bash
docker compose exec airflow-scheduler \
  airflow dags trigger indonesian_news_pipeline
```

**Test a scraper directly:**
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

## 📁 Project Structure

```
indonesian-news-pipeline/
│
├── docker-compose.yml
├── .env.example
│
├── scrapers/
│   ├── sources/
│   │   ├── detik.py
│   │   ├── kompas.py
│   │   └── tempo.py
│   └── utils/
│       ├── base_scraper.py      ← Abstract base class (shared logic)
│       └── storage.py           ← MinIO read/write utilities
│
├── airflow/
│   └── dags/
│       └── scrape_news_dag.py   ← Main pipeline DAG
│
├── spark_jobs/
│   └── transform_news.py        ← PySpark transformation job
│
├── api/
│   ├── main.py
│   ├── routers/
│   │   ├── articles.py
│   │   ├── sources.py
│   │   └── stats.py
│   ├── services/
│   │   └── data_service.py      ← DuckDB queries against Parquet
│   └── schemas/
│       └── article.py
│
└── tests/
    ├── scrapers/
    ├── spark/
    └── api/
```

---

## 🗄️ Data Lake Structure

```
news-raw/                              ← Bronze (immutable, raw)
  raw/
    detik/2024-01-15/batch_001.jsonl
    kompas/2024-01-15/batch_001.jsonl
    tempo/2024-01-15/batch_001.jsonl

news-curated/                          ← Silver (transformed, queryable)
  curated/news/
    ingestion_date=2024-01-15/
      source=detik/data.parquet
      source=kompas/data.parquet
      source=tempo/data.parquet
```

---

## 🔧 Common Issues

**Permission errors on Airflow logs:**
```bash
mkdir -p ./airflow/logs && chmod 777 ./airflow/logs
```

**Spark can't connect to MinIO:**
```
Ensure --packages includes hadoop-aws JAR via SparkSubmitOperator.
If offline, pre-download the JAR and place in Spark's jars folder.
```

**ModuleNotFoundError on scrapers:**
```
Verify PYTHONPATH includes /opt/airflow/scrapers in docker-compose.yml
under the x-airflow-common environment section.
```

---

## 🗺️ Roadmap

- [ ] Add Playwright-based scraper for JS-rendered sites (Tokopedia/Shopee)
- [ ] Connect Apache Superset for BI dashboard on curated Parquet
- [ ] Add Great Expectations for data quality validation between Spark and notify tasks
- [ ] Migrate MinIO to cloud storage (ADLS Gen2 / S3) — only endpoint config changes
- [ ] Add Gold layer with aggregated article stats per source per day
