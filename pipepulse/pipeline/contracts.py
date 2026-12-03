"""YAML-Driven Data Contract Validator and Quarantine Router."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Tuple

import yaml


@dataclass
class ContractValidationReport:
    contract_name: str
    contract_version: str
    valid_rows: List[Dict[str, Any]]
    quarantined_rows: List[Tuple[Dict[str, Any], List[str]]]
    missing_columns: List[str]
    max_quarantine_rate: float


class DataContractValidator:
    """Validates raw inbound records against a declarative YAML contract."""

    def __init__(self, contract_path: str | Path) -> None:
        self.contract_path = Path(contract_path)
        with self.contract_path.open("r", encoding="utf-8") as fh:
            self.spec: Dict[str, Any] = yaml.safe_load(fh)

    @property
    def name(self) -> str:
        return str(self.spec.get("contract_name", "unknown"))

    @property
    def version(self) -> str:
        return str(self.spec.get("version", "1.0"))

    def validate_batch(self, records: List[Dict[str, Any]]) -> ContractValidationReport:
        required_cols = list(self.spec.get("required_columns", []))
        rules = self.spec.get("rules", {})
        non_null_cols = set(rules.get("non_null_columns", []))
        allowed_values: Dict[str, List[str]] = rules.get("allowed_values", {})
        numeric_bounds: Dict[str, Dict[str, float]] = rules.get("numeric_bounds", {})
        unique_key = rules.get("unique_key", "order_id")
        max_q_rate = float(
            self.spec.get("quality_thresholds", {}).get("max_quarantine_rate", 0.15)
        )

        missing_cols: List[str] = []
        if records:
            sample_keys = set(records[0].keys())
            missing_cols = [c for c in required_cols if c not in sample_keys]

        valid_rows: List[Dict[str, Any]] = []
        quarantined_rows: List[Tuple[Dict[str, Any], List[str]]] = []
        seen_keys = set()

        for row in records:
            errors: List[str] = []

            if missing_cols:
                errors.append(f"schema_missing_columns:{','.join(missing_cols)}")

            for col in non_null_cols:
                val = row.get(col)
                if val is None or (isinstance(val, str) and not val.strip()):
                    errors.append(f"null_violation:{col}")

            key_val = str(row.get(unique_key) or "").strip()
            if key_val:
                if key_val in seen_keys:
                    errors.append(f"duplicate_key_in_batch:{unique_key}={key_val}")
                else:
                    seen_keys.add(key_val)

            for col, allowed in allowed_values.items():
                val = row.get(col)
                if val is not None and str(val).strip() != "":
                    if str(val).strip().lower() not in allowed:
                        errors.append(f"invalid_enum:{col}={val}")

            parsed_nums: Dict[str, float] = {}
            for col, bounds in numeric_bounds.items():
                raw_val = row.get(col)
                if raw_val is None or str(raw_val).strip() == "":
                    continue
                try:
                    num = float(raw_val)
                    parsed_nums[col] = num
                    if num < float(bounds["min"]) or num > float(bounds["max"]):
                        errors.append(
                            f"range_violation:{col}={num} not in [{bounds['min']},{bounds['max']}]"
                        )
                except (TypeError, ValueError):
                    errors.append(f"type_violation:{col}={raw_val}")

            ts_raw = str(row.get("order_timestamp") or "").strip()
            parsed_date = ""
            if ts_raw:
                try:
                    dt = datetime.fromisoformat(ts_raw.replace("Z", "+00:00"))
                    parsed_date = dt.strftime("%Y-%m-%d")
                except ValueError:
                    errors.append(f"invalid_timestamp:{ts_raw}")

            if errors:
                quarantined_rows.append((row, errors))
            else:
                qty = int(round(parsed_nums["quantity"]))
                price = round(parsed_nums["unit_price"], 2)
                disc = round(parsed_nums.get("discount_pct", 0.0), 2)
                gross = round(qty * price, 2)
                net = round(gross * (1.0 - disc / 100.0), 2)
                valid_rows.append(
                    {
                        "order_id": key_val,
                        "customer_id": str(row["customer_id"]).strip(),
                        "customer_tier": str(row["customer_tier"]).strip().lower(),
                        "product_sku": str(row["product_sku"]).strip().upper(),
                        "category": str(row["category"]).strip().lower(),
                        "region": str(row["region"]).strip().lower(),
                        "quantity": qty,
                        "unit_price": price,
                        "discount_pct": disc,
                        "gross_amount": gross,
                        "discount_amount": round(gross - net, 2),
                        "net_amount": net,
                        "payment_method": str(row["payment_method"]).strip().lower(),
                        "order_timestamp": ts_raw,
                        "order_date": parsed_date,
                    }
                )

        return ContractValidationReport(
            contract_name=self.name,
            contract_version=self.version,
            valid_rows=valid_rows,
            quarantined_rows=quarantined_rows,
            missing_columns=missing_cols,
            max_quarantine_rate=max_q_rate,
        )
