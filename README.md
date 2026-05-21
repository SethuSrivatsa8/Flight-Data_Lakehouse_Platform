# Flight Data Lakehouse Platform

![Python](https://img.shields.io/badge/Python-3776AB?style=flat&logo=python&logoColor=white) ![Apache Spark](https://img.shields.io/badge/Apache%20Spark-E25A1C?style=flat&logo=apachespark&logoColor=white) ![Delta Lake](https://img.shields.io/badge/Delta%20Lake-00A1E0?style=flat) ![MinIO](https://img.shields.io/badge/MinIO-C72E49?style=flat&logo=minio&logoColor=white) ![DuckDB](https://img.shields.io/badge/DuckDB-FFF000?style=flat&logo=duckdb&logoColor=black) ![OpenSky API](https://img.shields.io/badge/OpenSky%20API-1F6FEB?style=flat) ![Git](https://img.shields.io/badge/Git-F05032?style=flat&logo=git&logoColor=white)

---

## Project Overview

This project demonstrates an end-to-end flight data lakehouse pipeline using the OpenSky Network API.

It ingests raw aviation data, stores it in MinIO as a Bronze layer, transforms it with PySpark and Delta Lake into cleaned Silver tables, and builds Gold analytics marts for airport, aircraft, route, and operational analysis.

Think of it as a local aviation analytics platform built with lakehouse patterns: raw ingestion, data quality checks, Delta MERGE, SCD-style history, and BI-ready marts.

---

## Architecture

![Flight Data Lakehouse Architecture](docs/architecture.svg)

Pipeline Flow:

1. OpenSky API -> Fetches live state vectors, interval flights, airport arrivals/departures, aircraft flights, and tracks.
2. Bronze Ingestion -> Handles OAuth, retries, rate limits, multithreading, gzip uploads, audit records, and completion sentinels.
3. MinIO -> Stores raw Bronze files and Delta Lake Silver/Gold tables using S3-compatible storage.
4. Silver Transform -> Cleans records, validates schemas, routes rejects, deduplicates, applies SCD logic, and writes Delta tables.
5. Gold Transform -> Builds full-refresh marts for airport performance, daily operations, route ranking, aircraft activity, and hourly patterns.
6. DuckDB -> Queries Gold Delta tables directly from MinIO for local analytics.

---

## Tech Stack

| Python | OpenSky API | MinIO | PySpark | Delta Lake | DuckDB | boto3 | requests | Git |
|---|---|---|---|---|---|---|---|---|
| Orchestration, ingestion, config, utilities | Source aviation data | S3-compatible lakehouse storage | Distributed transforms | ACID tables, MERGE, SCD-style history | Local Gold analytics | MinIO object listing and audit writes | REST API + OAuth calls | Version control |

---

## Key Features

- Medallion architecture: Bronze -> Silver -> Gold
- OpenSky OAuth client credentials flow with token refresh
- API retry/backoff handling for transient failures
- Endpoint-aware OpenSky window generation
- Multithreaded ingestion for airport and aircraft endpoints
- Chunked gzip uploads to MinIO to reduce memory pressure
- Deterministic ingestion IDs for idempotent reruns
- Completion sentinels to prevent Silver from reading partial Bronze writes
- Bronze, Silver, and Gold audit outputs
- Silver Delta MERGE for SCD1-style upserts
- SCD2-style aircraft identity history
- Data quality routing for required/null fields
- Gold full-refresh marts for dashboard-ready analytics
- Bronze and Silver backfill scripts for historical processing

---

## Repository Structure

```text
Flight Data Lakehouse/
|-- main.py                         # Local Bronze -> Silver -> Gold runner
|-- bronze/
|   |-- generate_config.py           # Fresh OpenSky ingestion config generator
|   |-- ingest.py                    # OpenSky -> Bronze MinIO ingestion
|   `-- backfill.py                  # Day-by-day Bronze backfill
|-- silver/
|   |-- silver_config.py             # Silver paths, schemas, and rules
|   |-- silver_transform.py          # Bronze -> Silver Delta transforms
|   `-- silver_backfill.py           # Day-by-day Silver backfill
|-- gold/
|   |-- gold_config.py               # Gold source/target config
|   |-- gold_transform.py            # Silver -> Gold mart builder
|   `-- duckdbstandalone.py          # DuckDB query entrypoint
|-- .env.example
|-- .gitignore
|-- requirements.txt
`-- README.md
```

---

## Step-by-Step Implementation

### 1. Bronze Configuration

- Generates fresh OpenSky time windows using `generate_config.py`.
- Supports Europe, India, and global state-vector coverage.
- Configures airport arrivals, departures, flights by aircraft, interval flights, and tracks.

### 2. Bronze Ingestion

- Calls OpenSky endpoints using OAuth-based authentication.
- Handles retries, token refresh, rate-limit metadata, and common API failures.
- Uploads raw API responses to MinIO as compressed JSON with partitioned paths.
- Writes audit events and `_COMPLETE` sentinels for downstream reliability.

### 3. Silver Transformation

- Reads only completed Bronze partitions.
- Uses PySpark to flatten raw payloads, align schemas, cast types, and standardize values.
- Routes invalid records to rejects.
- Deduplicates records and writes cleaned Delta tables with MERGE.
- Builds aircraft SCD2 history, daily airport summaries, and route aggregates.

### 4. Gold Mart Build

- Reads from Silver Delta tables.
- Builds full-refresh Gold marts for reporting and analytics.
- Keeps Gold simple and consistent because all marts are derivable from Silver.

### 5. Backfill Support

- `bronze/backfill.py` runs day-by-day historical ingestion.
- `silver/silver_backfill.py` processes historical Bronze partitions into Silver.
- Gold can be refreshed after backfills to rebuild analytics marts.

---

## Run Order

Run the full local pipeline:

```powershell
python main.py
```

Or start MinIO manually first:

```powershell
cd C:\minio
minio server ./data --console-address ":9001"
```

Then run each layer:

```powershell
cd bronze
python generate_config.py
python ingest.py --config ingestion_config.json

cd ..\silver
python silver_config.py
python silver_transform.py

cd ..\gold
python gold_config.py
python gold_transform.py
python duckdbstandalone.py
```

For backfills:

```powershell
cd bronze
python backfill.py --days 7

cd ..\silver
python silver_backfill.py --days 7

cd ..\gold
python gold_transform.py
```

---

## Final Deliverables

- OpenSky ingestion pipeline into MinIO Bronze storage
- Cleaned Silver Delta tables with data quality handling and MERGE upserts
- Aircraft SCD2-style history and route/airport derived Silver tables
- Gold marts for airport performance, daily operations, route ranking, aircraft activity, and hourly patterns
- Backfill scripts for Bronze and Silver historical processing
- DuckDB query entrypoint for local Gold analytics


## Notes For Reviewers

This project was built with AI-assisted development, with architecture, integration, validation, and feature decisions owned by the author. The public version keeps the executable pipeline intact while making the codebase easier to inspect.

---

Author: Sethu Srivatsa Koduru  
LinkedIn: [Sethu Srivatsa Koduru](https://www.linkedin.com/in/sethu-srivatsa-60006118b/)  
Contact: sethusrivatsa@gmail.com
