"""Strict Pydantic request schemas for PipePulse REST API."""
from __future__ import annotations

from typing import Any, Dict, List
from pydantic import BaseModel, Field


class SimulateBatchRequest(BaseModel):
    batch_label: str = Field(..., min_length=2, max_length=100)
    profile: str = Field(
        default="clean_baseline",
        regex="^(clean_baseline|dirty_upstream|drifted_shift)$",
    )
    n_rows: int = Field(default=120, ge=15, le=1000)
    seed: int = Field(default=2026, ge=1, le=999999)


class CustomIngestRequest(BaseModel):
    batch_label: str = Field(..., min_length=2, max_length=100)
    source_name: str = Field(default="custom_api", min_length=2, max_length=60)
    records: List[Dict[str, Any]] = Field(..., min_items=1, max_items=500)


class DriftCheckRequest(BaseModel):
    baseline_batch_id: str = Field(..., min_length=1, max_length=64)
    target_batch_id: str = Field(..., min_length=1, max_length=64)
