"""CLI entrypoint for PipePulse: run batches, inspect SQL marts, check drift, or serve API."""
from __future__ import annotations

import argparse
import json

import uvicorn

from pipepulse.config import get_settings
from pipepulse.pipeline.drift import DriftMonitorEngine
from pipepulse.pipeline.generator import generate_order_batch
from pipepulse.pipeline.medallion import MedallionPipeline
from pipepulse.warehouse.db import WarehouseDB
from pipepulse.warehouse.sql_marts import get_gold_marts


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="pipepulse",
        description="PipePulse — Medallion ETL, Data Contract & Statistical Drift Observability CLI",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    run_p = sub.add_parser("run-batch", help="Generate and ingest a batch through Bronze->Silver->Gold")
    run_p.add_argument("--label", default="CLI Batch Run")
    run_p.add_argument("--profile", choices=["clean_baseline", "dirty_upstream", "drifted_shift"], default="clean_baseline")
    run_p.add_argument("--rows", type=int, default=100)
    run_p.add_argument("--seed", type=int, default=101)

    sub.add_parser("marts", help="Print Gold Star-Schema SQL Mart analytics as JSON")

    drift_p = sub.add_parser("check-drift", help="Run PSI & KS-test drift detection between two batches")
    drift_p.add_argument("--baseline", required=True)
    drift_p.add_argument("--target", required=True)

    srv_p = sub.add_parser("serve", help="Start the FastAPI & DataOps Web Console")
    srv_p.add_argument("--host", default="127.0.0.1")
    srv_p.add_argument("--port", type=int, default=8000)

    args = parser.parse_args()
    settings = get_settings()
    db = WarehouseDB(settings.db_path)
    db.init_warehouse()

    if args.command == "run-batch":
        pipe = MedallionPipeline(db, settings.contract_path)
        rows = generate_order_batch(n_rows=args.rows, profile=args.profile, seed=args.seed, id_prefix=f"CLI{args.seed}")
        res = pipe.ingest_batch(rows, batch_label=args.label, source_name="cli_generator")
        print(json.dumps(res, indent=2))
    elif args.command == "marts":
        print(json.dumps(get_gold_marts(db), indent=2))
    elif args.command == "check-drift":
        monitor = DriftMonitorEngine(db)
        print(json.dumps(monitor.analyze_batches(args.baseline, args.target), indent=2))
    elif args.command == "serve":
        uvicorn.run("pipepulse.api.main:app", host=args.host, port=args.port, reload=False)


if __name__ == "__main__":
    main()
