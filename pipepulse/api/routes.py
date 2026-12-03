"""Versioned REST API routes (/api/v1) for PipePulse."""
from __future__ import annotations

import hmac
import json
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List

import yaml
from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request, status

from pipepulse.api.schemas import (
    CustomIngestRequest,
    DriftCheckRequest,
    SimulateBatchRequest,
)
from pipepulse.config import get_settings
from pipepulse.pipeline.drift import DriftMonitorEngine
from pipepulse.pipeline.generator import generate_order_batch
from pipepulse.pipeline.medallion import MedallionPipeline
from pipepulse.warehouse.db import WarehouseDB
from pipepulse.warehouse.sql_marts import get_gold_marts

router = APIRouter(prefix="/api/v1", tags=["PipePulse DataOps API v1"])


def _get_db(request: Request) -> WarehouseDB:
    return request.app.state.db


def _verify_api_key(x_api_key: str | None = Header(default=None)) -> None:
    expected = get_settings().api_key
    if not expected:
        return
    if not x_api_key or not hmac.compare_digest(x_api_key, expected):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or missing X-API-Key header.",
        )


@router.get("/health")
def health_check(request: Request) -> Dict[str, Any]:
    db = _get_db(request)
    settings = get_settings()
    with db.connect() as conn:
        bronze = conn.execute("SELECT COUNT(*) FROM bronze_orders_raw").fetchone()[0]
        silver = conn.execute("SELECT COUNT(*) FROM silver_orders").fetchone()[0]
        gold = conn.execute("SELECT COUNT(*) FROM fact_orders").fetchone()[0]
        quarantine = conn.execute("SELECT COUNT(*) FROM silver_quarantine").fetchone()[0]
        batches = conn.execute("SELECT COUNT(*) FROM pipeline_batches").fetchone()[0]
    return {
        "status": "healthy",
        "app": settings.app_name,
        "version": settings.app_version,
        "layers": {
            "bronze_rows": bronze,
            "silver_rows": silver,
            "gold_fact_rows": gold,
            "quarantined_rows": quarantine,
            "total_batches": batches,
        },
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


@router.get("/overview")
def pipeline_overview(request: Request) -> Dict[str, Any]:
    db = _get_db(request)
    with db.connect() as conn:
        batches = [
            dict(r)
            for r in conn.execute(
                "SELECT * FROM pipeline_batches ORDER BY created_at DESC"
            ).fetchall()
        ]
        bronze = conn.execute("SELECT COUNT(*) FROM bronze_orders_raw").fetchone()[0]
        silver = conn.execute("SELECT COUNT(*) FROM silver_orders").fetchone()[0]
        gold_facts = conn.execute("SELECT COUNT(*) FROM fact_orders").fetchone()[0]
        dim_cust = conn.execute("SELECT COUNT(*) FROM dim_customers").fetchone()[0]
        dim_prod = conn.execute("SELECT COUNT(*) FROM dim_products").fetchone()[0]
        quarantine = conn.execute("SELECT COUNT(*) FROM silver_quarantine").fetchone()[0]
        total_rev = conn.execute(
            "SELECT COALESCE(ROUND(SUM(net_amount), 2), 0) FROM fact_orders"
        ).fetchone()[0]
        drift_reports = [
            dict(r)
            for r in conn.execute(
                "SELECT * FROM drift_reports ORDER BY created_at DESC LIMIT 5"
            ).fetchall()
        ]

    for dr in drift_reports:
        dr["features"] = json.loads(dr.pop("metrics_json"))

    return {
        "kpis": {
            "bronze_rows": bronze,
            "silver_rows": silver,
            "gold_fact_rows": gold_facts,
            "dim_customers": dim_cust,
            "dim_products": dim_prod,
            "quarantined_rows": quarantine,
            "total_net_revenue": total_rev,
            "total_batches": len(batches),
        },
        "batches": batches,
        "recent_drift_reports": drift_reports,
    }


@router.get("/contracts/active")
def get_active_contract(request: Request) -> Dict[str, Any]:
    contract_path = request.app.state.contract_path
    with open(contract_path, "r", encoding="utf-8") as fh:
        spec = yaml.safe_load(fh)
    return spec


@router.get("/quarantine")
def list_quarantine(
    request: Request,
    batch_id: str | None = Query(default=None),
    limit: int = Query(default=50, ge=1, le=200),
) -> List[Dict[str, Any]]:
    db = _get_db(request)
    with db.connect() as conn:
        if batch_id:
            rows = conn.execute(
                "SELECT * FROM silver_quarantine WHERE batch_id = ? ORDER BY id DESC LIMIT ?",
                (batch_id, limit),
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM silver_quarantine ORDER BY id DESC LIMIT ?", (limit,)
            ).fetchall()
    out = []
    for r in rows:
        item = dict(r)
        item["raw_payload"] = json.loads(item["raw_payload"])
        item["failed_rules"] = json.loads(item["failed_rules"])
        out.append(item)
    return out


@router.post("/ingest/simulate", status_code=status.HTTP_201_CREATED, dependencies=[Depends(_verify_api_key)])
def ingest_simulated_batch(payload: SimulateBatchRequest, request: Request) -> Dict[str, Any]:
    db = _get_db(request)
    pipe = MedallionPipeline(db, request.app.state.contract_path)
    prefix = f"SIM{uuid.uuid4().hex[:4].upper()}"
    records = generate_order_batch(
        n_rows=payload.n_rows,
        profile=payload.profile,
        start_date="2026-11-28",
        seed=payload.seed,
        id_prefix=prefix,
    )
    return pipe.ingest_batch(records, batch_label=payload.batch_label, source_name=f"sim:{payload.profile}")


@router.post("/ingest/records", status_code=status.HTTP_201_CREATED, dependencies=[Depends(_verify_api_key)])
def ingest_custom_records(payload: CustomIngestRequest, request: Request) -> Dict[str, Any]:
    db = _get_db(request)
    pipe = MedallionPipeline(db, request.app.state.contract_path)
    return pipe.ingest_batch(
        payload.records,
        batch_label=payload.batch_label,
        source_name=payload.source_name,
    )


@router.post("/drift/analyze")
def analyze_drift(payload: DriftCheckRequest, request: Request) -> Dict[str, Any]:
    db = _get_db(request)
    monitor = DriftMonitorEngine(db)
    try:
        return monitor.analyze_batches(payload.baseline_batch_id, payload.target_batch_id)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.get("/marts/gold")
def gold_sql_marts(request: Request) -> Dict[str, Any]:
    db = _get_db(request)
    return get_gold_marts(db)


@router.get("/lineage")
def pipeline_lineage(request: Request) -> Dict[str, Any]:
    db = _get_db(request)
    with db.connect() as conn:
        bronze = conn.execute("SELECT COUNT(*) FROM bronze_orders_raw").fetchone()[0]
        silver = conn.execute("SELECT COUNT(*) FROM silver_orders").fetchone()[0]
        quarantine = conn.execute("SELECT COUNT(*) FROM silver_quarantine").fetchone()[0]
        fact = conn.execute("SELECT COUNT(*) FROM fact_orders").fetchone()[0]
        dim_c = conn.execute("SELECT COUNT(*) FROM dim_customers").fetchone()[0]
        dim_p = conn.execute("SELECT COUNT(*) FROM dim_products").fetchone()[0]
    return {
        "nodes": [
            {"id": "source", "label": "Inbound JSON/CSV Feeds", "layer": "Source", "rows": bronze},
            {"id": "bronze", "label": "bronze_orders_raw (SHA-256)", "layer": "Bronze", "rows": bronze},
            {"id": "contract", "label": "YAML Data Contract Gate", "layer": "Quality Gate", "rows": silver + quarantine},
            {"id": "silver", "label": "silver_orders (Conformed)", "layer": "Silver", "rows": silver},
            {"id": "quarantine", "label": "silver_quarantine (DLQ)", "layer": "Quarantine", "rows": quarantine},
            {"id": "gold_fact", "label": "fact_orders (Star Fact)", "layer": "Gold", "rows": fact},
            {"id": "gold_dims", "label": "dim_customers & dim_products", "layer": "Gold", "rows": dim_c + dim_p},
            {"id": "drift", "label": "PSI & KS-Test Drift Monitor", "layer": "Observability", "rows": silver},
        ],
        "edges": [
            {"from": "source", "to": "bronze"},
            {"from": "bronze", "to": "contract"},
            {"from": "contract", "to": "silver"},
            {"from": "contract", "to": "quarantine"},
            {"from": "silver", "to": "gold_fact"},
            {"from": "silver", "to": "gold_dims"},
            {"from": "silver", "to": "drift"},
        ],
    }
