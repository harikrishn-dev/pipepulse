# PipePulse — Medallion ETL, Data Contract & Statistical Drift Observability Platform

![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-DataOps%20API-009688?logo=fastapi&logoColor=white)
![SQLite](https://img.shields.io/badge/SQLite-Star%20Schema-003B57?logo=sqlite&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-10b981)

**PipePulse** is an end-to-end **Data Engineering & DataOps Observability platform** implementing an idempotent **Bronze → Silver → Gold Medallion Lakehouse**, **declarative YAML Data Contracts with Dead-Letter Quarantine**, **Star-Schema SQL Window-Function Marts**, and **PSI + SciPy KS-Test Statistical Drift Monitoring**—accessible via both a **Python CLI** and a **FastAPI + Web Observability Console**.

---

## Problem Statement

Production analytics and ML pipelines rarely fail loudly—they fail silently:

- **Duplicate Replays**: Retrying failed ingestion jobs inflates revenue and order counts when pipelines aren't idempotent.
- **Upstream Schema & Data Defects**: Missing customer IDs, negative prices, or malformed timestamps either crash batch jobs or corrupt BI dashboards.
- **Silent Distribution Drift**: Records can pass every schema check while pricing, discounts, or payment mixes shift dramatically—breaking downstream ML models and forecasts.

**PipePulse** solves all three with deterministic data engineering primitives and statistical observability (zero paid APIs, zero unnecessary LLM overhead).

---

## Key Features

- **Idempotent Medallion ETL (`Bronze → Silver → Gold`)**: Canonical **SHA-256 content-hash deduplication** in Bronze ensures replaying identical batches produces zero duplicate Silver or Gold rows.
- **Declarative YAML Data Contracts (`contracts/orders_v1.yaml`)**: Enforces required schema columns, non-null rules, enum vocabularies, numeric bounds, ISO timestamps, and uniqueness, automatically isolating defective rows in `silver_quarantine` (Dead-Letter Queue) with exact rule diagnostics.
- **Gold Star-Schema Warehouse & Advanced SQL Marts**: Normalized `dim_customers`, `dim_products`, and `fact_orders` queried via **CTEs & SQL Window Functions** (`AVG/SUM/LAG OVER` 3-day rolling & cumulative revenue, `RANK() OVER (PARTITION BY region)` category leaderboards, and `NTILE(4) / ROW_NUMBER()` customer RFM segmentation).
- **Statistical Drift & Volume Anomaly Engine**: Computes **Population Stability Index (PSI)** across numeric quantile bins and categorical shares, **Two-Sample Kolmogorov-Smirnov (KS) Tests** (`scipy.stats.ks_2samp`), and **Row-Volume Z-Scores**.
- **Interactive Lineage DAG & Dual Interface**: Run automated jobs via CLI (`python3 -m pipepulse`) or explore live lineage, quarantine diagnostics, drift alerts, and Gold SQL marts in the dark-mode DataOps Web Console.

---

## Architecture

```mermaid
flowchart LR
    Feed["Inbound Raw Feeds<br/>(CSV / JSON / CLI / API)"] --> Bronze["Bronze Layer<br/>bronze_orders_raw (SHA-256 Dedup)"]
    Bronze --> Gate["YAML Data Contract Gate<br/>contracts/orders_v1.yaml"]
    Gate -->|Valid Rows| Silver["Silver Layer<br/>silver_orders (Conformed)"]
    Gate -->|Defective Rows| DLQ["Quarantine (DLQ)<br/>silver_quarantine + Rule Diagnostics"]
    Silver --> Gold["Gold Star Schema<br/>dim_customers · dim_products · fact_orders"]
    Silver --> Drift["Statistical Drift Engine<br/>PSI · SciPy KS-Test · Volume Z-Score"]
    Gold --> Marts["SQL Window Marts<br/>Rolling Rev · Region Rank · RFM"]
```

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for detailed design decisions.

---

## Verified Telemetry & Test Results

![PipePulse Verified Telemetry](docs/screenshots/pipeline_telemetry.svg)

All figures below were measured directly from live runs of PipePulse's seeded Medallion warehouse and automated test suite:

| Verification Check | Measured Result |
|---|---|
| **Automated Test Suite (`python3 -m unittest discover -s tests -v`)** | **8 / 8 passed** in `0.36s` (YAML quarantine, SHA-256 idempotency, PSI/KS drift, SQL window marts, API + auth + validation) |
| **Seeded Medallion Warehouse (3 Batches)** | `390` Bronze raw → `383` Silver conformed + `7` Quarantined DLQ → `383` Gold `fact_orders` (`54` customers, `8` SKUs) |
| **Gold Star-Schema Net Revenue** | `INR 3,451,918.90` across `15` order dates |
| **Batch ETL Latency** | `4.85 ms` – `5.40 ms` per ~130-row batch |
| **Statistical Drift Detection (Baseline vs. Promo/COD Shift)** | `DRIFT_DETECTED` (`3` severe features: `discount_pct` PSI `10.795`, `unit_price` PSI `2.047` / `p < 0.001`, `payment_method` PSI `1.659`; `quantity` stable at PSI `0.013`) |
| **CLI Smoke Test (`dirty_upstream`, 30 rows)** | `23` Silver / `7` Quarantined (`23.3%` > `15%` threshold → `DEGRADED`) in `1.75 ms` |

---

## Technology Stack

- **Language & Pipeline**: Python 3.11, Pandas, NumPy, SciPy, PyYAML
- **Warehouse & SQL**: SQLite3 (Medallion Bronze/Silver/Gold Star Schema, CTEs, Window Functions)
- **API & Security**: FastAPI, Uvicorn, Pydantic v1, sliding-window rate limiter, constant-time `X-API-Key` (`hmac.compare_digest`), defensive HTTP headers
- **Frontend**: Zero-dependency DataOps Observability SPA (HTML5, CSS3, Vanilla JS, SVG Lineage DAG)
- **Deployment**: Docker + Render Free Web Service blueprint (`render.yaml`)

---

## Installation & Usage

```bash
# 1. Clone the repository
git clone https://github.com/harikrishn-dev/pipepulse.git
cd pipepulse

# 2. Create virtual environment & install dependencies
python3 -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt

# 3. Start the FastAPI & DataOps Web Console
uvicorn pipepulse.api.main:app --reload --port 8000
```

Open `http://127.0.0.1:8000` for the DataOps Console or `http://127.0.0.1:8000/docs` for Swagger API docs.

### CLI Usage

```bash
# Ingest a batch through Bronze -> Silver -> Gold via CLI
python3 -m pipepulse run-batch --label "Nightly Load" --profile dirty_upstream --rows 100

# Query Gold Star-Schema CTE & Window Function SQL marts
python3 -m pipepulse marts

# Run PSI & KS-Test drift analysis between two batch IDs
python3 -m pipepulse check-drift --baseline <batch_id_1> --target <batch_id_2>
```

---

## API Reference

| Method | Endpoint | Description |
|---|---|---|
| `GET` | `/api/v1/health` | Warehouse health and Bronze/Silver/Gold/Quarantine row counts |
| `GET` | `/api/v1/overview` | Aggregated KPIs, batch history, and recent drift reports |
| `GET` | `/api/v1/lineage` | Live Medallion DAG nodes and edges with row counts |
| `GET` | `/api/v1/contracts/active` | Active declarative YAML Data Contract specification |
| `GET` | `/api/v1/quarantine` | Inspect quarantined dead-letter rows and exact failing rules |
| `POST` | `/api/v1/ingest/simulate` | Generate and ingest a baseline, dirty, or drifted batch |
| `POST` | `/api/v1/ingest/records` | Ingest custom JSON order records through the Medallion pipeline |
| `POST` | `/api/v1/drift/analyze` | Run PSI, KS-test, and Volume Z-score drift detection between batches |
| `GET` | `/api/v1/marts/gold` | Execute Gold Star-Schema CTE & Window Function SQL marts |

---

## Running Tests

```bash
python3 -m unittest discover -s tests -v
```

---

## Free Deployment (Render / Docker)

Connect `harikrishn-dev/pipepulse` to [Render's Free Web Service tier](https://render.com/docs/free) using the included `render.yaml` blueprint (or build locally with `docker build -t pipepulse . && docker run -p 8000:8000 pipepulse`).
- **Free-Tier Note**: Render's free web service spins down after 15 minutes of inactivity and uses ephemeral disk storage (PipePulse automatically re-seeds its 3 Medallion demo batches on startup). For persistent cloud warehouse storage, swap SQLite for a free-tier PostgreSQL instance on Neon or Supabase.

---

## License

MIT License — see [LICENSE](LICENSE).
