"""FastAPI Application Factory for PipePulse DataOps Observability Console."""
from __future__ import annotations

import logging
import time
from collections import defaultdict, deque
from pathlib import Path
from typing import Deque, Dict

from fastapi import FastAPI, Request, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from starlette.middleware.base import BaseHTTPMiddleware

from pipepulse.api.routes import router as api_router
from pipepulse.config import BASE_DIR, get_settings
from pipepulse.pipeline.drift import DriftMonitorEngine
from pipepulse.pipeline.generator import export_sample_csv, generate_order_batch
from pipepulse.pipeline.medallion import MedallionPipeline
from pipepulse.warehouse.db import WarehouseDB

logging.basicConfig(
    level=logging.INFO,
    format='{"time":"%(asctime)s","level":"%(levelname)s","logger":"%(name)s","msg":"%(message)s"}',
)
logger = logging.getLogger("pipepulse")

STATIC_DIR = Path(__file__).resolve().parent.parent / "static"


class RateLimitAndHeadersMiddleware(BaseHTTPMiddleware):
    def __init__(self, app, rpm: int = 120) -> None:
        super().__init__(app)
        self.rpm = rpm
        self._hits: Dict[str, Deque[float]] = defaultdict(deque)

    async def dispatch(self, request: Request, call_next):
        if request.url.path.startswith("/api/"):
            ip = request.client.host if request.client else "unknown"
            now = time.monotonic()
            bucket = self._hits[ip]
            while bucket and bucket[0] <= now - 60.0:
                bucket.popleft()
            if len(bucket) >= self.rpm:
                return JSONResponse(
                    status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                    content={"detail": "Rate limit exceeded. Retry after 60 seconds."},
                )
            bucket.append(now)
        response = await call_next(request)
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["X-Frame-Options"] = "DENY"
        response.headers["Referrer-Policy"] = "strict-origin-when-cross-origin"
        return response


def create_app(
    db_path: str | None = None,
    contract_path: str | None = None,
    seed_demo_batches: bool = True,
) -> FastAPI:
    settings = get_settings()
    resolved_db = db_path or settings.db_path
    resolved_contract = contract_path or settings.contract_path

    app = FastAPI(
        title="PipePulse — Medallion ETL, Data Contract & Statistical Drift Observability Platform",
        description=(
            "Idempotent Bronze->Silver->Gold data engineering pipeline with YAML data contracts, "
            "dead-letter quarantine isolation, Gold Star-Schema CTE/Window SQL marts, and "
            "PSI + SciPy KS-Test statistical drift monitoring."
        ),
        version=settings.app_version,
    )

    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=False,
        allow_methods=["GET", "POST"],
        allow_headers=["*"],
    )
    app.add_middleware(RateLimitAndHeadersMiddleware, rpm=settings.rate_limit_rpm)

    db = WarehouseDB(resolved_db)
    db.init_warehouse()
    app.state.db = db
    app.state.contract_path = resolved_contract

    @app.on_event("startup")
    def on_startup() -> None:
        if not seed_demo_batches:
            return
        with db.connect() as conn:
            cnt = conn.execute("SELECT COUNT(*) FROM pipeline_batches").fetchone()[0]
        if cnt > 0:
            return

        pipe = MedallionPipeline(db, resolved_contract)
        b1_rows = generate_order_batch(n_rows=140, profile="clean_baseline", start_date="2026-11-18", seed=42, id_prefix="B1")
        export_sample_csv(b1_rows[:40], BASE_DIR / "data" / "sample_orders_raw.csv")
        b1 = pipe.ingest_batch(b1_rows, batch_label="Batch 01 — Clean Baseline Feed", source_name="orders_s3_landing")

        b2_rows = generate_order_batch(n_rows=120, profile="dirty_upstream", start_date="2026-11-23", seed=77, id_prefix="B2")
        pipe.ingest_batch(b2_rows, batch_label="Batch 02 — Dirty Upstream Schema Defects", source_name="orders_partner_webhook")

        b3_rows = generate_order_batch(n_rows=130, profile="drifted_shift", start_date="2026-11-28", seed=99, id_prefix="B3")
        b3 = pipe.ingest_batch(b3_rows, batch_label="Batch 03 — Promo Price & COD Drift", source_name="orders_s3_landing")

        DriftMonitorEngine(db).analyze_batches(b1["batch_id"], b3["batch_id"], persist=True)
        logger.info("Seeded 3 Medallion ETL batches and initial statistical drift report.")

    app.include_router(api_router)
    if STATIC_DIR.exists():
        app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

    @app.get("/", include_in_schema=False)
    def serve_ui() -> FileResponse:
        return FileResponse(str(STATIC_DIR / "index.html"))

    return app


app = create_app()
