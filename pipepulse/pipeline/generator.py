"""Reproducible E-Commerce Batch Feed Generator (Baseline, Dirty Upstream, and Drifted Distributions)."""
from __future__ import annotations

import csv
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List

import numpy as np


SKU_CATALOG = [
    ("SKU-EL-101", "electronics", 18500.0),
    ("SKU-EL-102", "electronics", 6200.0),
    ("SKU-AP-201", "apparel", 1800.0),
    ("SKU-AP-202", "apparel", 2950.0),
    ("SKU-HM-301", "home", 4400.0),
    ("SKU-HM-302", "home", 1250.0),
    ("SKU-FT-401", "fitness", 3600.0),
    ("SKU-BK-501", "books", 650.0),
]

REGIONS = ["north", "south", "east", "west", "central"]
TIERS = ["standard", "plus", "enterprise"]
PAYMENTS = ["upi", "card", "netbanking", "cod"]


def generate_order_batch(
    n_rows: int = 120,
    profile: str = "clean_baseline",
    start_date: str = "2026-11-20",
    seed: int = 42,
    id_prefix: str = "ORD",
) -> List[Dict[str, Any]]:
    """Generate realistic e-commerce order records with configurable data-quality or drift profiles."""
    rng = np.random.default_rng(seed)
    base_dt = datetime.fromisoformat(start_date).replace(tzinfo=timezone.utc)
    records: List[Dict[str, Any]] = []

    if profile == "drifted_shift":
        payment_probs = [0.15, 0.15, 0.10, 0.60]
        price_multiplier = 1.68
        discount_mean = 24.0
    else:
        payment_probs = [0.46, 0.30, 0.14, 0.10]
        price_multiplier = 1.0
        discount_mean = 7.5

    for idx in range(1, n_rows + 1):
        sku_idx = int(rng.integers(0, len(SKU_CATALOG)))
        sku, category, base_price = SKU_CATALOG[sku_idx]
        unit_price = round(float(max(120.0, rng.normal(base_price * price_multiplier, base_price * 0.12))), 2)
        quantity = int(rng.choice([1, 1, 1, 2, 2, 3, 4]))
        discount_pct = round(float(np.clip(rng.normal(discount_mean, 4.0), 0.0, 45.0)), 1)
        region = str(rng.choice(REGIONS))
        tier = str(rng.choice(TIERS, p=[0.62, 0.28, 0.10]))
        payment = str(rng.choice(PAYMENTS, p=payment_probs))
        day_offset = int(rng.integers(0, 5))
        minute_offset = int(rng.integers(0, 1440))
        ts = (base_dt + timedelta(days=day_offset, minutes=minute_offset)).isoformat()

        records.append(
            {
                "order_id": f"{id_prefix}-{idx:05d}",
                "customer_id": f"CUST-{int(rng.integers(1001, 1055))}",
                "customer_tier": tier,
                "product_sku": sku,
                "category": category,
                "region": region,
                "quantity": quantity,
                "unit_price": unit_price,
                "discount_pct": discount_pct,
                "payment_method": payment,
                "order_timestamp": ts,
            }
        )

    if profile == "dirty_upstream":
        if len(records) >= 12:
            records[1]["customer_id"] = ""
            records[3]["unit_price"] = -499.0
            records[5]["region"] = "mars_colony"
            records[7]["discount_pct"] = 92.5
            records[9]["order_timestamp"] = "not-a-date"
            records[11]["order_id"] = records[0]["order_id"]
            records[13 % len(records)]["quantity"] = 0

    return records


def export_sample_csv(records: List[Dict[str, Any]], path: Path) -> None:
    if not records:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(records[0].keys()))
        writer.writeheader()
        writer.writerows(records)
