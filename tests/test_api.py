"""End-to-end integration and security tests for the PipePulse FastAPI application."""
from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path

from fastapi.testclient import TestClient

from pipepulse.api.main import create_app
from pipepulse.config import BASE_DIR


class TestPipePulseAPI(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        db_path = str(Path(self.tmpdir.name) / "api_pipepulse.db")
        app = create_app(
            db_path=db_path,
            contract_path=str(BASE_DIR / "contracts" / "orders_v1.yaml"),
            seed_demo_batches=True,
        )
        self.ctx = TestClient(app)
        self.client = self.ctx.__enter__()

    def tearDown(self) -> None:
        self.ctx.__exit__(None, None, None)
        self.tmpdir.cleanup()
        os.environ.pop("PIPEPULSE_API_KEY", None)

    def test_health_overview_and_security_headers(self) -> None:
        h = self.client.get("/api/v1/health")
        self.assertEqual(h.status_code, 200)
        self.assertEqual(h.json()["status"], "healthy")
        self.assertEqual(h.headers.get("X-Content-Type-Options"), "nosniff")
        self.assertEqual(h.headers.get("X-Frame-Options"), "DENY")

        ov = self.client.get("/api/v1/overview").json()
        self.assertEqual(ov["kpis"]["total_batches"], 3)
        self.assertEqual(ov["kpis"]["quarantined_rows"], 7)
        self.assertGreater(ov["kpis"]["total_net_revenue"], 0)

    def test_quarantine_contract_lineage_and_marts(self) -> None:
        q = self.client.get("/api/v1/quarantine").json()
        self.assertEqual(len(q), 7)
        self.assertGreaterEqual(len(q[0]["failed_rules"]), 1)

        lin = self.client.get("/api/v1/lineage").json()
        self.assertEqual(len(lin["nodes"]), 8)

        marts = self.client.get("/api/v1/marts/gold").json()
        self.assertGreaterEqual(len(marts["daily_rolling_revenue"]), 5)

    def test_simulate_ingest_and_drift_endpoint(self) -> None:
        sim = self.client.post(
            "/api/v1/ingest/simulate",
            json={"batch_label": "API Test Batch", "profile": "clean_baseline", "n_rows": 30, "seed": 555},
        )
        self.assertEqual(sim.status_code, 201)
        self.assertEqual(sim.json()["silver_rows"], 30)

        ov = self.client.get("/api/v1/overview").json()
        base_id = ov["batches"][-1]["batch_id"]
        drifted_id = [b["batch_id"] for b in ov["batches"] if "Drift" in b["batch_label"]][0]
        dr = self.client.post(
            "/api/v1/drift/analyze",
            json={"baseline_batch_id": base_id, "target_batch_id": drifted_id},
        )
        self.assertEqual(dr.status_code, 200)
        self.assertEqual(dr.json()["overall_status"], "DRIFT_DETECTED")

    def test_api_key_enforcement_and_validation(self) -> None:
        os.environ["PIPEPULSE_API_KEY"] = "secret-pipe-key"
        unauth = self.client.post(
            "/api/v1/ingest/simulate",
            json={"batch_label": "Blocked", "profile": "clean_baseline", "n_rows": 20, "seed": 9},
        )
        self.assertEqual(unauth.status_code, 401)

        bad = self.client.post(
            "/api/v1/ingest/simulate",
            headers={"X-API-Key": "secret-pipe-key"},
            json={"batch_label": "Bad", "profile": "invalid_profile", "n_rows": 20, "seed": 9},
        )
        self.assertEqual(bad.status_code, 422)


if __name__ == "__main__":
    unittest.main()
