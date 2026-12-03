"""Statistical Feature Drift & Volume Anomaly Engine: PSI, SciPy KS-Test, and Volume Z-Score."""
from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List

import numpy as np
import pandas as pd
from scipy import stats

from pipepulse.warehouse.db import WarehouseDB


def compute_numeric_psi(
    baseline: np.ndarray, target: np.ndarray, n_bins: int = 8
) -> float:
    """Compute Population Stability Index (PSI) across baseline quantile bins."""
    if len(baseline) < 2 or len(target) < 2:
        return 0.0
    quantiles = np.linspace(0.0, 1.0, n_bins + 1)
    edges = np.unique(np.quantile(baseline, quantiles))
    if len(edges) < 3:
        return 0.0
    edges[0] = -np.inf
    edges[-1] = np.inf

    base_counts, _ = np.histogram(baseline, bins=edges)
    targ_counts, _ = np.histogram(target, bins=edges)
    eps = 1e-6
    base_pct = np.clip(base_counts / len(baseline), eps, 1.0)
    targ_pct = np.clip(targ_counts / len(target), eps, 1.0)
    psi = float(np.sum((targ_pct - base_pct) * np.log(targ_pct / base_pct)))
    return round(max(0.0, psi), 4)


def compute_categorical_psi(baseline: pd.Series, target: pd.Series) -> float:
    """Compute PSI across categorical value shares."""
    categories = sorted(set(baseline.dropna().unique()) | set(target.dropna().unique()))
    if not categories:
        return 0.0
    eps = 1e-6
    base_dist = baseline.value_counts(normalize=True)
    targ_dist = target.value_counts(normalize=True)
    psi = 0.0
    for cat in categories:
        bp = max(float(base_dist.get(cat, 0.0)), eps)
        tp = max(float(targ_dist.get(cat, 0.0)), eps)
        psi += (tp - bp) * np.log(tp / bp)
    return round(max(0.0, float(psi)), 4)


class DriftMonitorEngine:
    """Compares Silver-layer distributions between baseline and target batches."""

    NUMERIC_FEATURES = ["unit_price", "discount_pct", "net_amount", "quantity"]
    CATEGORICAL_FEATURES = ["payment_method", "category", "region"]

    def __init__(self, db: WarehouseDB) -> None:
        self.db = db

    def analyze_batches(
        self, baseline_batch_id: str, target_batch_id: str, persist: bool = True
    ) -> Dict[str, Any]:
        with self.db.connect() as conn:
            base_rows = [
                dict(r)
                for r in conn.execute(
                    "SELECT * FROM silver_orders WHERE batch_id = ?",
                    (baseline_batch_id,),
                ).fetchall()
            ]
            targ_rows = [
                dict(r)
                for r in conn.execute(
                    "SELECT * FROM silver_orders WHERE batch_id = ?",
                    (target_batch_id,),
                ).fetchall()
            ]
            all_counts = [
                r["silver_rows"]
                for r in conn.execute("SELECT silver_rows FROM pipeline_batches").fetchall()
            ]

        if not base_rows or not targ_rows:
            raise ValueError("Both baseline and target batches must contain Silver rows.")

        df_base = pd.DataFrame(base_rows)
        df_targ = pd.DataFrame(targ_rows)

        feature_metrics: List[Dict[str, Any]] = []
        drifted_count = 0

        for col in self.NUMERIC_FEATURES:
            b_arr = df_base[col].astype(float).to_numpy()
            t_arr = df_targ[col].astype(float).to_numpy()
            psi = compute_numeric_psi(b_arr, t_arr)
            ks_stat, p_val = stats.ks_2samp(b_arr, t_arr)
            p_val = float(p_val)
            ks_stat = float(ks_stat)

            if psi >= 0.25 or (psi >= 0.15 and p_val < 0.01):
                severity = "DRIFT"
                drifted_count += 1
            elif psi >= 0.10 or p_val < 0.05:
                severity = "WARN"
            else:
                severity = "STABLE"

            feature_metrics.append(
                {
                    "feature": col,
                    "type": "numeric",
                    "psi": psi,
                    "ks_stat": round(ks_stat, 4),
                    "p_value": round(p_val, 6),
                    "baseline_mean": round(float(np.mean(b_arr)), 2),
                    "target_mean": round(float(np.mean(t_arr)), 2),
                    "status": severity,
                }
            )

        for col in self.CATEGORICAL_FEATURES:
            psi = compute_categorical_psi(df_base[col], df_targ[col])
            if psi >= 0.25:
                severity = "DRIFT"
                drifted_count += 1
            elif psi >= 0.10:
                severity = "WARN"
            else:
                severity = "STABLE"
            feature_metrics.append(
                {
                    "feature": col,
                    "type": "categorical",
                    "psi": psi,
                    "ks_stat": None,
                    "p_value": None,
                    "baseline_top": str(df_base[col].mode().iloc[0]),
                    "target_top": str(df_targ[col].mode().iloc[0]),
                    "status": severity,
                }
            )

        if len(all_counts) >= 2 and float(np.std(all_counts)) > 1e-6:
            vol_z = round(
                float((len(targ_rows) - np.mean(all_counts)) / np.std(all_counts)), 3
            )
        else:
            vol_z = 0.0

        overall_status = (
            "DRIFT_DETECTED"
            if drifted_count > 0 or abs(vol_z) >= 2.5
            else ("WARNING" if any(m["status"] == "WARN" for m in feature_metrics) else "HEALTHY")
        )

        report_id = f"drift-{uuid.uuid4().hex[:10]}"
        now = datetime.now(timezone.utc).isoformat()
        result = {
            "report_id": report_id,
            "baseline_batch_id": baseline_batch_id,
            "target_batch_id": target_batch_id,
            "overall_status": overall_status,
            "drifted_features": drifted_count,
            "volume_z_score": vol_z,
            "baseline_rows": len(base_rows),
            "target_rows": len(targ_rows),
            "features": feature_metrics,
            "created_at": now,
        }

        if persist:
            with self.db.connect() as conn:
                conn.execute(
                    """
                    INSERT INTO drift_reports (
                        report_id, baseline_batch_id, target_batch_id,
                        overall_status, drifted_features, volume_z_score,
                        metrics_json, created_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        report_id,
                        baseline_batch_id,
                        target_batch_id,
                        overall_status,
                        drifted_count,
                        vol_z,
                        json.dumps(feature_metrics),
                        now,
                    ),
                )
        return result
