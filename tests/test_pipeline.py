"""Unit tests for PipePulse Medallion ETL, YAML Contracts, Idempotency, Drift, and Gold SQL Marts."""
from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from pipepulse.config import BASE_DIR
from pipepulse.pipeline.contracts import DataContractValidator
from pipepulse.pipeline.drift import DriftMonitorEngine
from pipepulse.pipeline.generator import generate_order_batch
from pipepulse.pipeline.medallion import MedallionPipeline
from pipepulse.warehouse.db import WarehouseDB
from pipepulse.warehouse.sql_marts import get_gold_marts


CONTRACT_PATH = BASE_DIR / "contracts" / "orders_v1.yaml"


class TestPipePulseCore(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db = WarehouseDB(str(Path(self.tmpdir.name) / "test_pipepulse.db"))
        self.db.init_warehouse()
        self.pipeline = MedallionPipeline(self.db, CONTRACT_PATH)

    def tearDown(self) -> None:
        self.tmpdir.cleanup()

    def test_yaml_contract_isolates_defective_records(self) -> None:
        validator = DataContractValidator(CONTRACT_PATH)
        dirty = generate_order_batch(n_rows=40, profile="dirty_upstream", seed=12, id_prefix="TST")
        report = validator.validate_batch(dirty)
        self.assertEqual(len(report.quarantined_rows), 7)
        self.assertEqual(len(report.valid_rows), 33)

    def test_idempotent_reingestion_produces_zero_duplicates(self) -> None:
        rows = generate_order_batch(n_rows=50, profile="clean_baseline", seed=42, id_prefix="IDEM")
        first = self.pipeline.ingest_batch(rows, batch_label="Run 1")
        second = self.pipeline.ingest_batch(rows, batch_label="Run 1 Replay")

        self.assertEqual(first["silver_rows"], 50)
        self.assertEqual(first["deduped_rows"], 0)
        self.assertEqual(second["deduped_rows"], 50)
        self.assertEqual(second["silver_rows"], 0)

        with self.db.connect() as conn:
            total_fact = conn.execute("SELECT COUNT(*) FROM fact_orders").fetchone()[0]
        self.assertEqual(total_fact, 50)

    def test_statistical_drift_detects_price_and_payment_shift(self) -> None:
        b1 = self.pipeline.ingest_batch(
            generate_order_batch(n_rows=140, profile="clean_baseline", seed=42, id_prefix="BASE"),
            batch_label="Baseline",
        )
        b2 = self.pipeline.ingest_batch(
            generate_order_batch(n_rows=140, profile="drifted_shift", seed=99, id_prefix="DRFT"),
            batch_label="Drifted",
        )
        monitor = DriftMonitorEngine(self.db)
        report = monitor.analyze_batches(b1["batch_id"], b2["batch_id"])
        self.assertEqual(report["overall_status"], "DRIFT_DETECTED")
        self.assertGreaterEqual(report["drifted_features"], 3)

        by_feat = {f["feature"]: f for f in report["features"]}
        self.assertEqual(by_feat["discount_pct"]["status"], "DRIFT")
        self.assertEqual(by_feat["payment_method"]["status"], "DRIFT")
        self.assertLess(by_feat["unit_price"]["p_value"], 0.01)

    def test_gold_star_schema_sql_window_marts(self) -> None:
        self.pipeline.ingest_batch(
            generate_order_batch(n_rows=80, profile="clean_baseline", seed=7, id_prefix="GLD"),
            batch_label="Gold Mart Test",
        )
        marts = get_gold_marts(self.db)
        self.assertGreaterEqual(len(marts["daily_rolling_revenue"]), 1)
        self.assertGreaterEqual(len(marts["top_categories_by_region"]), 5)
        self.assertGreaterEqual(len(marts["top_customers_rfm"]), 5)
        cum_vals = [r["cumulative_revenue"] for r in marts["daily_rolling_revenue"]]
        self.assertEqual(cum_vals, sorted(cum_vals))


if __name__ == "__main__":
    unittest.main()
