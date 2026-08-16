# Flight Data Lakehouse Platform & Agentic AI Extension

![Python](https://img.shields.io/badge/Python-3776AB?style=flat&logo=python&logoColor=white)

![Apache Spark](https://img.shields.io/badge/Apache%20Spark-E25A1C?style=flat&logo=apachespark&logoColor=white)

![Delta Lake](https://img.shields.io/badge/Delta%20Lake-00A1E0?style=flat)

![MinIO](https://img.shields.io/badge/MinIO-C72E49?style=flat&logo=minio&logoColor=white)

![DuckDB](https://img.shields.io/badge/DuckDB-FFF000?style=flat&logo=duckdb&logoColor=black)

![OpenSky API](https://img.shields.io/badge/OpenSky%20API-1F6FEB?style=flat)

![LangChain](https://img.shields.io/badge/LangChain-1C3C3C?style=flat&logo=langchain&logoColor=white)

![LangGraph](https://img.shields.io/badge/LangGraph-FF6F00?style=flat)

![FastAPI](https://img.shields.io/badge/FastAPI-009688?style=flat&logo=fastapi&logoColor=white)

![Streamlit](https://img.shields.io/badge/Streamlit-FF4B4B?style=flat&logo=streamlit&logoColor=white)

![Qdrant](https://img.shields.io/badge/Qdrant-DC2626?style=flat&logo=qdrant&logoColor=white)

![Git](https://img.shields.io/badge/Git-F05032?style=flat&logo=git&logoColor=white)---

## Project Overview

The **Flight Data Lakehouse Platform** is a dual-core aviation intelligence system comprising two interconnected layers:

1. **Data Engineering Lakehouse**: An end-to-end Medallion lakehouse pipeline ingesting raw global flight telemetry from the OpenSky Network API, landing in MinIO (Bronze), transforming with PySpark and Delta Lake (Silver), and aggregating into BI-ready marts (Gold).
2. **Agentic AI Extension**: A multi-agent intelligence layer powered by LangGraph, LangChain, and DuckDB that acts as a **strictly read-only consumer** of the lakehouse data. It delivers automated SQL generation, statistical anomaly detection, data quality root-cause diagnosis, pipeline ops triage, backfill planning, RAG-powered domain assistance, and executive reporting across Streamlit, FastAPI, and CLI interfaces.

> **Lakehouse Integrity**: The AI module never writes to or alters lakehouse data. It queries Delta tables strictly via read-only DuckDB connections with SQL validation and destructive intent safety guardrails.

---

## Architecture

### 1. Data Engineering Lakehouse Architecture

![Flight Data Lakehouse Architecture](docs/architecture.svg)**Pipeline Flow:**

1. **OpenSky API** → Fetches live state vectors, interval flights, airport arrivals/departures, aircraft flights, and tracks.
2. **Bronze Ingestion** → Handles OAuth credentials, token refresh, retries, rate limits, multithreading, chunked gzip uploads, audit logging, and `_COMPLETE` sentinels.
3. **MinIO** → S3-compatible object storage hosting raw Bronze JSON and Delta Lake Silver/Gold tables.
4. **Silver Transform** → Cleans records, validates schemas, routes rejects, deduplicates, applies SCD1/SCD2 logic, and writes Delta tables via MERGE.
5. **Gold Transform** → Builds full-refresh marts for airport performance, daily operations, route ranking, aircraft activity, and hourly movement patterns.
6. **DuckDB** → Directly queries Gold Delta tables from MinIO for local high-speed analytics.

---

### 2. Multi-Agent AI Architecture (LangGraph Supervisor)

```text
┌───────────────────────────────────────────────────────────────────────┐
│                      SupervisorGraph (LangGraph)                     │
│                                                                       │
│  ┌──────────┐   ┌──────────┐   ┌───────────┐   ┌──────────────────┐ │
│  │  Safety   │──▶│  Router  │──▶│  Retrieve │──▶│  Dispatch Agent  │ │
│  │  Guard    │   │  (Intent)│   │  Context  │   │                  │ │
│  └──────────┘   └──────────┘   └───────────┘   └──────────────────┘ │
│                                                         │            │
│  ┌─────────────────────────────────────────────────────────────────┐ │
│  │ aviation_domain │ lakehouse_sql │ data_quality │ pipeline_ops   │ │
│  │ anomaly_invest. │ backfill_plan │ executive_summary │ mixed     │ │
│  └─────────────────────────────────────────────────────────────────┘ │
│                                                         │            │
│  ┌──────────┐   ┌──────────────┐                                    │
│  │ Validate │──▶│  Synthesize  │──▶ Final Answer + Trace            │
│  │  Result  │   │  Answer      │                                    │
│  └──────────┘   └──────────────┘                                    │
└───────────────────────────────────────────────────────────────────────┘
```

**Agent Supervisor Flow:**

1. **Safety Guard** → Intercepts destructive intent (e.g. `DROP`, `DELETE`, `TRUNCATE`) before any model or tool invocation.
2. **Intent Router** → Classifies the natural language query and selects the optimal specialist agent.
3. **Context Retrieval** → Pulls relevant schema definitions, audit logs, and domain docs via Vector RAG / metadata catalogs.
4. **Agent Dispatch & Execution** → Specialist agent runs purpose-built tools (DuckDB SQL, z-score anomaly detector, reject analyzer, backfill calculator).
5. **Validation & Synthesis** → Sanitizes results, formats tabular outputs, verifies SQL safety, and logs complete execution traces.

---

### 3. End-to-End Query & Agent Execution Flow

```text
                    ┌──────────────────────┐
                    │   User Question      │
                    │  "Which airports..." │
                    └──────────┬───────────┘
                               │
                    ┌──────────▼───────────┐
                    │   Safety Guard       │  Block destructive requests
                    └──────────┬───────────┘
                               │
                    ┌──────────▼───────────┐
                    │   Intent Router      │  Classify → sql_analytics
                    └──────────┬───────────┘
                               │
                ┌──────────────▼──────────────┐
                │   Lakehouse SQL Agent       │
                │                              │
                │  1. Introspect Gold schema   │
                │  2. Generate DuckDB SQL      │
                │  3. Validate (read-only)     │
                │  4. Execute against MinIO    │
                │  5. Interpret results        │
                └──────────────┬──────────────┘
                               │
                    ┌──────────▼───────────┐
                    │   DuckDB → MinIO     │  delta_scan('s3://gold/...')
                    │   (Gold Delta Tables) │
                    └──────────┬───────────┘
                               │
                    ┌──────────▼───────────┐
                    │   Answer + Table     │  "EGLL had 1320 movements..."
                    │   + SQL + Trace      │
                    └──────────────────────┘
```

---

## Specialist AI Agents

| Agent | Responsibility | Example Query |
| --- | --- | --- |
| **Aviation Domain** | Explains lakehouse architecture, OpenSky concepts, and Bronze/Silver/Gold flow using RAG citations | *"Explain the Bronze Silver Gold architecture"* |
| **Lakehouse SQL** | Generates and executes validated, read-only DuckDB SQL against Gold and Silver Delta tables | *"Which airports had the highest activity?"* |
| **Data Quality** | Inspects Silver reject rules, null-value routing, schema mismatches, and data cleanliness | *"Why did records go to the rejects table?"* |
| **Pipeline Ops** | Diagnoses pipeline health from audit logs, ingestion status, and `_COMPLETE` sentinels | *"Why did the ingestion pipeline fail yesterday?"* |
| **Anomaly Investigation** | Detects unusual operational patterns using rolling z-score and day-over-day statistical shifts | *"Are there unusual drops in flight counts?"* |
| **Backfill Planning** | Calculates missing date partitions and creates ordered Bronze → Silver → Gold backfill commands | *"Plan a backfill from 2026-05-01 to 2026-05-02"* |
| **Executive Summary** | Generates leadership-grade briefings covering data freshness, pipeline health, DQ, and KPI trends | *"Give me a management summary of our operations"* |

---

## Tech Stack

### Data Engineering Lakehouse Stack

| Technology | Purpose |
| --- | --- |
| **Python** | Ingestion orchestration, config generation, backfill management, utility scripts |
| **OpenSky API** | Source aviation REST API for live state vectors, interval flights, tracks, and airport data |
| **MinIO** | S3-compatible distributed object storage for Bronze raw JSON and Silver/Gold Delta tables |
| **PySpark** | Distributed data processing, schema normalization, flattening, and quality routing |
| **Delta Lake** | ACID storage layer supporting ACID transactions, time travel, `MERGE` upserts, and SCD patterns |
| **DuckDB** | High-performance in-process SQL engine querying MinIO Delta tables directly via `delta_scan` |
| **boto3** | S3 API integration for object listing, bucket management, and audit verification |
| **requests** | HTTP client handling OpenSky OAuth2 token negotiation and API calls |
| **Git** | Version control and codebase lifecycle management |

### AI & Agentic Intelligence Stack

| Technology | Purpose |
| --- | --- |
| **LangChain & LangGraph** | Multi-agent stateful supervisor graph, routing, memory, and fallback loops |
| **Streamlit** | Interactive web chat interface with live data tables and expandable agent trace inspectors |
| **FastAPI & Uvicorn** | High-performance REST API backend and embedded real-time Operator Dashboard |
| **Qdrant** | Production vector database for semantic search over lakehouse documentation and metadata |
| **Sentence Transformers** | Local, zero-cost dense embeddings (`all-MiniLM-L6-v2`) |
| **Pydantic & Settings** | Strict schema validation, environment configuration, and agent state typing |
| **Ollama / OpenAI / Gemini** | Flexible LLM provider abstraction supporting local or cloud models |
| **PyYAML & Pytest** | Evaluation suite runner and golden test-case benchmark harness |

---

## Key Features

### Data Engineering Lakehouse

- **Medallion Architecture**: Complete Bronze → Silver → Gold data lakehouse.
- **Robust OpenSky Integration**: OAuth2 client credentials authentication with automatic token refresh, endpoint-aware windowing, and rate-limit backoff.
- **High-Throughput Ingestion**: Multithreaded airport and aircraft endpoint ingestion with chunked gzip stream uploads to MinIO.
- **Idempotency & Data Quality**: Deterministic ingestion IDs, completion sentinel files (`_COMPLETE`), schema casting, and null/bad-data reject routing.
- **Delta Lake MERGE & SCD2**: SCD1-style table upserts and SCD2-style aircraft identity historical tracking.
- **Analytics-Ready Gold Marts**: Pre-aggregated marts for airport performance, daily operations, route ranking, aircraft activity, and hourly trends.
- **Historical Backfill Engine**: Automated, date-partitioned backfill workflows across Bronze and Silver layers.

### Agentic AI Extension

- **Multi-Agent Supervisor**: LangGraph stateful supervisor routing across 7 domain-specialized agents with deterministic fallback.
- **Lakehouse-Safe Text-to-SQL**: Generates DuckDB SQL over Delta tables with strict read-only enforcement (`SELECT`/`WITH` only; `DROP`, `DELETE`, `INSERT` blocked).
- **Destructive Intent Guard**: Semantic and keyword guardrails intercepting and blocking dangerous requests before execution.
- **Hybrid Vector Storage**: Qdrant vector database integration with automatic fallback to local file cache (`.ai_vector_cache/`) and in-memory stores.
- **Multi-Model Support**: Drop-in support for Ollama (local Llama 3.1/Mistral), OpenAI (GPT-4o/mini), and Google Gemini (Gemini 2.0 Flash).
- **Comprehensive Agent Tracing**: Every execution writes a structured JSON trace to `logs/ai_agent_traces/` for auditing and debugging.
- **Automated Evaluation Suite**: Automated intent routing and SQL generation benchmarks tested against curated golden questions.
- **Demo Fallback Mode**: Standalone demo mode (`AI_DEMO_FALLBACK=true`) with synthetic data when MinIO or live lakehouse tables are offline.

---

## Repository Structure

```text
Flight Data Lakehouse Platform/
|-- main.py                         # Master local pipeline runner (Bronze -> Silver -> Gold)
|-- requirements.txt                # Core lakehouse dependencies
|-- .env.example                    # Environment variable template (Lakehouse + AI)
|-- .gitignore
|
|-- bronze/                         # Bronze Ingestion Layer
|   |-- generate_config.py          # Fresh OpenSky ingestion config generator
|   |-- ingest.py                   # OpenSky -> Bronze MinIO ingestion engine
|   `-- backfill.py                 # Day-by-day Bronze historical backfill
|
|-- silver/                         # Silver Transformation Layer
|   |-- silver_config.py            # Silver paths, schemas, and reject rules
|   |-- silver_transform.py         # PySpark Bronze -> Silver Delta transforms
|   `-- silver_backfill.py          # Day-by-day Silver historical backfill
|
|-- gold/                           # Gold Analytics Layer
|   |-- gold_config.py              # Gold source/target mart configurations
|   |-- gold_transform.py           # Silver -> Gold aggregation mart builder
|   `-- duckdbstandalone.py         # DuckDB direct query entrypoint
|
|-- ai/                             # Agentic AI Extension
|   |-- requirements-ai.txt         # AI module dependencies
|   |-- streamlit_app.py            # Streamlit conversational web chat UI
|   |-- agents/                     # LangGraph supervisor and specialist agents
|   |   |-- supervisor_graph.py     # Supervisor state machine with fallback
|   |   |-- router.py               # Intent classification & routing
|   |   |-- safety.py               # Destructive intent & SQL guardrails
|   |   |-- state.py                # Agent state dataclass definitions
|   |   |-- lakehouse_sql_agent.py  # Text-to-SQL over Delta tables
|   |   |-- aviation_domain_agent.py# RAG-powered domain assistant
|   |   |-- data_quality_agent.py   # Reject and schema rule inspector
|   |   |-- pipeline_ops_agent.py   # Ingestion health & audit log diagnostics
|   |   |-- anomaly_investigation_agent.py # Statistical z-score anomaly detector
|   |   |-- backfill_planning_agent.py    # Backfill sequence generator
|   |   `-- executive_summary_agent.py    # Leadership summary builder
|   |-- api/                        # Web API & Operator Console
|   |   |-- app.py                  # FastAPI application with dashboard
|   |   `-- operator_app.py         # Dedicated operator console UI
|   |-- cli/                        # Terminal CLI interfaces
|   |   |-- ask.py                  # Direct terminal agent query tool
|   |   |-- status.py               # Runtime and connectivity status checker
|   |   |-- run_eval.py             # Evaluation benchmark runner
|   |   `-- index_lakehouse.py      # Documentation & metadata vector indexer
|   |-- config/                     # Settings, provider factories, and prompts
|   |-- evaluation/                 # Golden questions benchmark suite (YAML + tests)
|   |-- memory/                     # Conversational and operational memory
|   |-- rag/                        # RAG pipelines, loaders, chunkers, citation builder
|   |-- tools/                      # Lakehouse-safe analytical tools
|   `-- vectorstore/                # Qdrant client and ingestion routines
|
|-- docs/                           # Documentation & architecture assets
|   |-- architecture.svg            # Data lakehouse architecture diagram
|   `-- Fix_History.md
`-- logs/                           # Pipeline audit logs and AI agent traces
```

---

## Step-by-Step Implementation

### Part 1: Data Engineering Lakehouse

#### 1. Bronze Configuration & Ingestion

- `bronze/generate_config.py` generates dynamic OpenSky time windows for Europe, India, and global regions.
- `bronze/ingest.py` negotiates OAuth2 credentials, retrieves live state vectors, interval flights, airport arrivals/departures, and tracks, and uploads compressed JSON to MinIO with partitioned paths (`bronze/{endpoint}/year=YYYY/month=MM/day=DD/`).
- Writes execution audit logs and downstream completion sentinels (`_COMPLETE`).

#### 2. Silver Transformation & Enrichment

- `silver/silver_transform.py` validates that Bronze partitions contain `_COMPLETE` markers before processing.
- PySpark flattens nested JSON payloads, aligns schemas, enforces data types, and routes invalid records to a dedicated rejects table.
- Applies Delta Lake `MERGE` for SCD1 upserts and maintains SCD2 history for aircraft state changes.

#### 3. Gold Marts & Analytics

- `gold/gold_transform.py` reads cleaned Silver Delta tables and computes full-refresh analytical marts:
  - `gold_airport_performance`: Daily movement and delay metrics by airport.
  - `gold_daily_operations`: Network-wide flight volume and active aircraft KPIs.
  - `gold_route_ranking`: High-density origin-destination pair statistics.
  - `gold_aircraft_activity`: Utilization metrics per aircraft registration.
  - `gold_hourly_patterns`: Diurnal distribution of departures and arrivals.
- `gold/duckdbstandalone.py` demonstrates querying Gold Delta tables directly using DuckDB.

---

### Part 2: Agentic AI Extension

#### 1. Supervisor Orchestration & Safety Guardrails

- **Supervisor Graph**: Uses LangGraph to orchestrate query routing across 7 specialist agents, with a deterministic fallback state machine ensuring 100% uptime.
- **Safety Interceptor**: Scans every natural language request for destructive intentions (e.g., requests to purge, truncate, or drop data).
- **SQL Sanitizer**: Parses every generated query to verify it is purely read-only (`SELECT`/`WITH`) before executing against DuckDB.

#### 2. Vector Indexing & RAG

- `ai/vectorstore/` indexes project documentation, schema registries, and gold mart summaries into **Qdrant** (with local cache fallback).
- Embeddings are generated using `sentence-transformers/all-MiniLM-L6-v2` or OpenAI embeddings.
- RAG agents supply contextual citations and exact documentation references for every answer.

#### 3. Web Interfaces & CLI Tools

- **Streamlit Chat UI**: Full-featured chat application with formatted tabular responses, SQL preview cards, and collapsible trace logs.
- **FastAPI API & Operator Console**: REST API endpoints (`/agent/ask`, `/agent/traces`) and a dedicated dashboard for real-time monitoring.
- **CLI Tools**: Interactive command-line utilities for ad-hoc queries, lakehouse indexing, status checks, and evaluation runs.

---

## Quick Start & Run Order

### 1. Environment Setup

Copy `.env.example` to `.env` and configure your credentials:

```bash
cp .env.example .env
```

Configure your lakehouse and LLM settings:

```ini
# --- Lakehouse Storage (MinIO) ---
MINIO_ENDPOINT=localhost:9000
MINIO_ACCESS_KEY=minioadmin
MINIO_SECRET_KEY=minioadmin
MINIO_BUCKET_BRONZE=bronze
MINIO_BUCKET_SILVER=silver
MINIO_BUCKET_GOLD=gold

# --- OpenSky API ---
OPENSKY_CLIENT_ID=your_client_id
OPENSKY_CLIENT_SECRET=your_client_secret

# --- AI LLM Provider Configuration ---
# Option A: Local Ollama (No API key needed)
AI_PROVIDER=ollama
LLM_MODEL=llama3.1

# Option B: OpenAI
AI_PROVIDER=openai
OPENAI_API_KEY=sk-...
LLM_MODEL=gpt-4o-mini

# Option C: Google Gemini
AI_PROVIDER=gemini
GEMINI_API_KEY=your_gemini_key
LLM_MODEL=gemini-2.0-flash
```

---

### 2. Running the Data Engineering Pipeline

#### Step A: Start MinIO Storage

```powershell
cd C:\minio
minio server ./data --console-address ":9001"
```

#### Step B: Execute the End-to-End Pipeline

Run the all-in-one runner:

```powershell
python main.py
```

Or execute layer-by-layer:

```powershell
# 1. Bronze Ingestion
cd bronze
python generate_config.py
python ingest.py --config ingestion_config.json

# 2. Silver Transformation
cd ..\silver
python silver_config.py
python silver_transform.py

# 3. Gold Mart Build & Local Query
cd ..\gold
python gold_config.py
python gold_transform.py
python duckdbstandalone.py
```

#### Step C: Historical Backfills (Optional)

```powershell
# Backfill Bronze raw data for the last 7 days
cd bronze
python backfill.py --days 7

# Process backfilled partitions into Silver
cd ..\silver
python silver_backfill.py --days 7

# Rebuild Gold analytical marts
cd ..\gold
python gold_transform.py
```

---

### 3. Running the Agentic AI Extension

#### Step A: Install AI Dependencies

```powershell
pip install -r ai/requirements-ai.txt
```

#### Step B: Index Lakehouse Metadata (Optional, Enhances RAG)

```powershell
python -m ai.cli.index_lakehouse
```

#### Step C: Launch User Interfaces

**Streamlit Conversational Chat UI (Recommended):**

```powershell
streamlit run ai/streamlit_app.py
```

**FastAPI Backend & Dashboard:**

```powershell
# Main API & Embedded Dashboard: http://localhost:8008
uvicorn ai.api.app:app --reload --port 8008

# Dedicated Operator Console: http://localhost:8009
uvicorn ai.api.operator_app:app --reload --port 8009
```

**Terminal CLI:**

```powershell
# Ask ad-hoc questions
python -m ai.cli.ask "Which airports had the highest activity?"

# Check runtime connectivity & health
python -m ai.cli.status
```

#### Step D: Run Evaluation Benchmark

```powershell
python -m ai.cli.run_eval
```

*Executes curated golden test cases from* `ai/evaluation/golden_questions.yaml` *to measure intent routing accuracy and SQL generation precision.*

---

## Final Deliverables

- **Automated OpenSky Ingestion Engine**: Resilient ingestion pipeline with OAuth2 token rotation, rate-limit backoff, and MinIO Bronze landing.
- **Cleaned Silver Delta Lake**: PySpark ETL pipeline with schema enforcement, reject routing, and Delta `MERGE` / SCD2 tracking.
- **Aggregated Gold Analytics Marts**: Five analytical Delta tables optimized for airport, route, aircraft, and operational KPIs.
- **DuckDB Analytical Engine**: Direct S3/MinIO SQL query interface over Delta tables.
- **LangGraph Multi-Agent Supervisor**: 7 domain-specialized agents providing automated SQL generation, anomaly detection, DQ root-cause analysis, and ops triage.
- **Enterprise Safety & Guardrails**: Read-only SQL interceptors, destructive intent filters, and credential redaction.
- **Multi-Channel Interfaces**: Streamlit chat application, FastAPI service with an Operator Console, and terminal CLI utilities.
- **Vector RAG & Tracing System**: Semantic documentation search via Qdrant and detailed JSON trace logs for every agent execution.

---

## Notes For Reviewers

This project was built with AI-assisted development, with architecture, integration, validation, safety mechanisms, and feature decisions owned by the author. The public version keeps the complete executable pipeline and agent suite intact while making the codebase easy to inspect and evaluate.

---

**Author:** Sethu Srivatsa Koduru\
**LinkedIn:** [Sethu Srivatsa Koduru](https://www.linkedin.com/in/sethu-srivatsa-60006118b/)\
**Contact:** sethusrivatsa@gmail.com