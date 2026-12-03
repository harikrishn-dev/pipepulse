"""Idempotent Medallion ETL Orchestrator: Bronze (SHA-256 Dedup) -> Silver/Quarantine -> Gold Star Schema."""
from __future__ import annotations

import hashlib
import json
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List

from pipepulse.pipeline.contracts import DataContractValidator
from pipepulse.warehouse.db import WarehouseDB


def _record_hash(record: Dict[str, Any]) -> str:
    canonical = json.dumps(record, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class MedallionPipeline:
    """Executes idempotent Bronze -> Silver -> Gold batch transformations with quarantine isolation."""

    def __init__(self, db: WarehouseDB, contract_path: str | Path) -> None:
        self.db = db
        self.validator = DataContractValidator(contract_path)

    def ingest_batch(
        self,
        records: List[Dict[str, Any]],
        batch_label: str,
        source_name: str = "api_feed",
    ) -> Dict[str, Any]:
        t0 = time.perf_counter()
        batch_id = f"batch-{uuid.uuid4().hex[:10]}"
        now = datetime.now(timezone.utc).isoformat()

        raw_count = len(records)
        report = self.validator.validate_batch(records)

        quarantine_rate = (
            round(len(report.quarantined_rows) / raw_count, 4) if raw_count > 0 else 0.0
        )
        status = (
            "DEGRADED"
            if quarantine_rate > report.max_quarantine_rate or report.missing_columns
            else "SUCCEEDED"
        )

        inserted_bronze = 0
        inserted_silver = 0

        with self.db.connect() as conn:
            conn.execute(
                """
                INSERT INTO pipeline_batches (
                    batch_id, batch_label, source_name, contract_version,
                    raw_rows, deduped_rows, silver_rows, quarantined_rows,
                    quarantine_rate, status, duration_ms, created_at
                )
                VALUES (?, ?, ?, ?, ?, 0, 0, ?, ?, ?, 0.0, ?)
                """,
                (
                    batch_id,
                    batch_label,
                    source_name,
                    self.validator.version,
                    raw_count,
                    len(report.quarantined_rows),
                    quarantine_rate,
                    status,
                    now,
                ),
            )

            for rec in records:
                r_hash = _record_hash(rec)
                cur = conn.execute(
                    """
                    INSERT OR IGNORE INTO bronze_orders_raw (
                        record_hash, batch_id, raw_payload, ingested_at
                    )
                    VALUES (?, ?, ?, ?)
                    """,
                    (r_hash, batch_id, json.dumps(rec, sort_keys=True), now),
                )
                inserted_bronze += cur.rowcount

            for bad_row, rules in report.quarantined_rows:
                conn.execute(
                    """
                    INSERT INTO silver_quarantine (
                        batch_id, order_id, raw_payload, failed_rules, quarantined_at
                    )
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (
                        batch_id,
                        str(bad_row.get("order_id") or ""),
                        json.dumps(bad_row, sort_keys=True),
                        json.dumps(rules),
                        now,
                    ),
                )

            for row in report.valid_rows:
                cur = conn.execute(
                    """
                    INSERT OR IGNORE INTO silver_orders (
                        order_id, batch_id, customer_id, customer_tier, product_sku,
                        category, region, quantity, unit_price, discount_pct,
                        net_amount, payment_method, order_timestamp, order_date
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        row["order_id"],
                        batch_id,
                        row["customer_id"],
                        row["customer_tier"],
                        row["product_sku"],
                        row["category"],
                        row["region"],
                        row["quantity"],
                        row["unit_price"],
                        row["discount_pct"],
                        row["net_amount"],
                        row["payment_method"],
                        row["order_timestamp"],
                        row["order_date"],
                    ),
                )
                if cur.rowcount > 0:
                    inserted_silver += 1

                    conn.execute(
                        """
                        INSERT INTO dim_customers (
                            customer_id, customer_tier, primary_region,
                            first_order_date, last_order_date
                        )
                        VALUES (?, ?, ?, ?, ?)
                        ON CONFLICT(customer_id) DO UPDATE SET
                            customer_tier = excluded.customer_tier,
                            last_order_date = MAX(dim_customers.last_order_date, excluded.last_order_date),
                            first_order_date = MIN(dim_customers.first_order_date, excluded.first_order_date)
                        """,
                        (
                            row["customer_id"],
                            row["customer_tier"],
                            row["region"],
                            row["order_date"],
                            row["order_date"],
                        ),
                    )

                    conn.execute(
                        """
                        INSERT INTO dim_products (product_sku, category, avg_unit_price)
                        VALUES (?, ?, ?)
                        ON CONFLICT(product_sku) DO UPDATE SET
                            avg_unit_price = ROUND((dim_products.avg_unit_price + excluded.avg_unit_price) / 2.0, 2)
                        """,
                        (row["product_sku"], row["category"], row["unit_price"]),
                    )

                    conn.execute(
                        """
                        INSERT OR IGNORE INTO fact_orders (
                            order_id, batch_id, customer_id, product_sku, order_date,
                            region, payment_method, quantity, gross_amount,
                            discount_amount, net_amount
                        )
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            row["order_id"],
                            batch_id,
                            row["customer_id"],
                            row["product_sku"],
                            row["order_date"],
                            row["region"],
                            row["payment_method"],
                            row["quantity"],
                            row["gross_amount"],
                            row["discount_amount"],
                            row["net_amount"],
                        ),
                    )

            deduped_rows = raw_count - inserted_bronze
            duration_ms = round((time.perf_counter() - t0) * 1000.0, 2)
            conn.execute(
                """
                UPDATE pipeline_batches
                SET deduped_rows = ?, silver_rows = ?, duration_ms = ?
                WHERE batch_id = ?
                """,
                (deduped_rows, inserted_silver, duration_ms, batch_id),
            )

        return {
            "batch_id": batch_id,
            "batch_label": batch_label,
            "source_name": source_name,
            "contract_version": self.validator.version,
            "raw_rows": raw_count,
            "deduped_rows": deduped_rows,
            "silver_rows": inserted_silver,
            "quarantined_rows": len(report.quarantined_rows),
            "quarantine_rate": quarantine_rate,
            "status": status,
            "duration_ms": duration_ms,
            "created_at": now,
        }
