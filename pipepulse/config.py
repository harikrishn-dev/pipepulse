"""Environment configuration for PipePulse."""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


BASE_DIR = Path(__file__).resolve().parent.parent


@dataclass(frozen=True)
class Settings:
    app_name: str = "PipePulse"
    app_version: str = "1.0.0"
    environment: str = os.getenv("PIPEPULSE_ENV", "development")
    db_path: str = os.getenv("PIPEPULSE_DB_PATH", str(BASE_DIR / "data" / "pipepulse.db"))
    contract_path: str = os.getenv(
        "PIPEPULSE_CONTRACT_PATH", str(BASE_DIR / "contracts" / "orders_v1.yaml")
    )
    api_key: str = os.getenv("PIPEPULSE_API_KEY", "")
    rate_limit_rpm: int = int(os.getenv("PIPEPULSE_RATE_LIMIT_RPM", "120"))


def get_settings() -> Settings:
    return Settings(
        environment=os.getenv("PIPEPULSE_ENV", "development"),
        db_path=os.getenv("PIPEPULSE_DB_PATH", str(BASE_DIR / "data" / "pipepulse.db")),
        contract_path=os.getenv(
            "PIPEPULSE_CONTRACT_PATH", str(BASE_DIR / "contracts" / "orders_v1.yaml")
        ),
        api_key=os.getenv("PIPEPULSE_API_KEY", ""),
        rate_limit_rpm=int(os.getenv("PIPEPULSE_RATE_LIMIT_RPM", "120")),
    )
