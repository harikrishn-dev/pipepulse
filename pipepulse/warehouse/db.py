"""SQLite Medallion Lakehouse Schema: Bronze, Silver, Quarantine, Gold Star Schema & Pipeline Audit."""
from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator


MEDALLION_SCHEMA_SQL = """
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS pipeline_batches (
    batch_id TEXT PRIMARY KEY,
    batch_label TEXT NOT NULL,
    source_name TEXT NOT NULL,
    contract_version TEXT NOT NULL,
    raw_rows INTEGER NOT NULL,
    deduped_rows INTEGER NOT NULL,
    silver_rows INTEGER NOT NULL,
    quarantined_rows INTEGER NOT NULL,
    quarantine_rate REAL NOT NULL,
    status TEXT NOT NULL,
    duration_ms REAL NOT NULL,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS bronze_orders_raw (
    record_hash TEXT PRIMARY KEY,
    batch_id TEXT NOT NULL,
    raw_payload TEXT NOT NULL,
    ingested_at TEXT NOT NULL,
    FOREIGN KEY (batch_id) REFERENCES pipeline_batches(batch_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS silver_orders (
    order_id TEXT PRIMARY KEY,
    batch_id TEXT NOT NULL,
    customer_id TEXT NOT NULL,
    customer_tier TEXT NOT NULL,
    product_sku TEXT NOT NULL,
    category TEXT NOT NULL,
    region TEXT NOT NULL,
    quantity INTEGER NOT NULL,
    unit_price REAL NOT NULL,
    discount_pct REAL NOT NULL,
    net_amount REAL NOT NULL,
    payment_method TEXT NOT NULL,
    order_timestamp TEXT NOT NULL,
    order_date TEXT NOT NULL,
    FOREIGN KEY (batch_id) REFERENCES pipeline_batches(batch_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS silver_quarantine (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id TEXT NOT NULL,
    order_id TEXT,
    raw_payload TEXT NOT NULL,
    failed_rules TEXT NOT NULL,
    quarantined_at TEXT NOT NULL,
    FOREIGN KEY (batch_id) REFERENCES pipeline_batches(batch_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS dim_customers (
    customer_id TEXT PRIMARY KEY,
    customer_tier TEXT NOT NULL,
    primary_region TEXT NOT NULL,
    first_order_date TEXT NOT NULL,
    last_order_date TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_products (
    product_sku TEXT PRIMARY KEY,
    category TEXT NOT NULL,
    avg_unit_price REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS fact_orders (
    order_id TEXT PRIMARY KEY,
    batch_id TEXT NOT NULL,
    customer_id TEXT NOT NULL,
    product_sku TEXT NOT NULL,
    order_date TEXT NOT NULL,
    region TEXT NOT NULL,
    payment_method TEXT NOT NULL,
    quantity INTEGER NOT NULL,
    gross_amount REAL NOT NULL,
    discount_amount REAL NOT NULL,
    net_amount REAL NOT NULL,
    FOREIGN KEY (customer_id) REFERENCES dim_customers(customer_id),
    FOREIGN KEY (product_sku) REFERENCES dim_products(product_sku)
);

CREATE TABLE IF NOT EXISTS drift_reports (
    report_id TEXT PRIMARY KEY,
    baseline_batch_id TEXT NOT NULL,
    target_batch_id TEXT NOT NULL,
    overall_status TEXT NOT NULL,
    drifted_features INTEGER NOT NULL,
    volume_z_score REAL NOT NULL,
    metrics_json TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_silver_batch ON silver_orders(batch_id);
CREATE INDEX IF NOT EXISTS idx_silver_date ON silver_orders(order_date);
CREATE INDEX IF NOT EXISTS idx_fact_date ON fact_orders(order_date);
CREATE INDEX IF NOT EXISTS idx_quarantine_batch ON silver_quarantine(batch_id);
"""


class WarehouseDB:
    """Thread-safe SQLite Medallion warehouse connection manager."""

    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        Path(db_path).parent.mkdir(parents=True, exist_ok=True)

    @contextmanager
    def connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(self.db_path, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def init_warehouse(self) -> None:
        with self.connect() as conn:
            conn.executescript(MEDALLION_SCHEMA_SQL)
