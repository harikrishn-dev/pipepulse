# PipePulse Architecture & Data Engineering Design

## 1. Medallion Lakehouse Pattern

PipePulse implements a strict three-tier **Medallion Architecture (Bronze → Silver → Gold)** backed by a normalized SQLite relational warehouse (`pipepulse/warehouse/db.py`):

1. **Bronze Layer (`bronze_orders_raw`)**:
   - Append-only raw JSON landing table keyed by a canonical **SHA-256 content hash** (`INSERT OR IGNORE`).
   - Re-ingesting the exact same batch is 100% idempotent and produces zero duplicate records.
2. **Data Contract Gate & Quarantine (`contracts/orders_v1.yaml`, `silver_quarantine`)**:
   - Declarative YAML contract enforces required columns, non-null constraints, allowed enum vocabularies, numeric bounds (`quantity`, `unit_price`, `discount_pct`), ISO-8601 timestamp parsing, and batch key uniqueness.
   - Invalid records are routed to `silver_quarantine` (Dead-Letter Queue) with the exact list of failing rules (`null_violation`, `range_violation`, `invalid_enum`, `duplicate_key_in_batch`) instead of crashing the pipeline or polluting downstream marts.
   - If the batch quarantine rate exceeds `max_quarantine_rate` (`15%`), the batch is automatically marked `DEGRADED`.
3. **Silver Layer (`silver_orders`)**:
   - Typed, standardized, deduplicated conformed orders keyed by `order_id` with computed `net_amount` and normalized `order_date`.
4. **Gold Star-Schema Warehouse (`dim_customers`, `dim_products`, `fact_orders`)**:
   - Upserts slowly changing customer metadata (`first_order_date`, `last_order_date`, `customer_tier`) and product catalog pricing alongside `fact_orders`.
   - Analytical marts (`pipepulse/warehouse/sql_marts.py`) use **Common Table Expressions (CTEs)** and **SQL Window Functions** (`AVG() OVER`, `SUM() OVER`, `LAG()`, `RANK() OVER (PARTITION BY ...)`, `NTILE(4)`, `ROW_NUMBER()`).

## 2. Statistical Drift & Volume Anomaly Detection

Even when every row passes schema and range contracts, upstream distributions can silently shift (e.g., promo pricing changes or sudden Cash-on-Delivery surges). `DriftMonitorEngine` (`pipepulse/pipeline/drift.py`) compares Silver batches using:
- **Population Stability Index (PSI)** on quantile bins (numeric) and category shares (categorical): `<0.10` stable, `0.10–0.25` warning, `>=0.25` severe drift.
- **Two-Sample Kolmogorov-Smirnov (KS) Test** via `scipy.stats.ks_2samp` for non-parametric distribution shift p-values.
- **Row-Volume Z-Score** comparing target batch row counts against historical batch volume statistics.

## 3. Dual Interface & Security

- **CLI (`python3 -m pipepulse`)** for cron jobs, GitHub Actions, and local batch backfills.
- **FastAPI REST API (`/api/v1`) + DataOps Web Console** with Pydantic validation, sliding-window rate limiting, optional constant-time `X-API-Key` verification (`hmac.compare_digest`), parameterized SQL, and defensive HTTP headers.
