from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

PROJECT_ROOT = Path(__file__).resolve().parents[2]


@dataclass(frozen=True)
class Settings:
    env: str
    currency: str
    default_seed: int
    database_url: str | None = None
    project_root: Path = PROJECT_ROOT

    @property
    def data_dir(self) -> Path:
        return self.project_root / "data"

    @property
    def samples_dir(self) -> Path:
        return self.data_dir / "samples"

    @property
    def migrations_dir(self) -> Path:
        return self.project_root / "sql" / "migrations"

    def require_database_url(self) -> str:
        if not self.database_url:
            raise ValueError(
                "DATABASE_URL is not set. Configure DATABASE_URL in your environment or .env file."
            )
        return self.database_url


def load_settings() -> Settings:
    raw_db_url = os.getenv("DATABASE_URL")
    database_url = raw_db_url.strip() if raw_db_url and raw_db_url.strip() else None
    return Settings(
        env=os.getenv("FINFLOW_ENV", "local"),
        currency=os.getenv("FINFLOW_CURRENCY", "INR").strip().upper(),
        default_seed=int(os.getenv("FINFLOW_DEFAULT_SEED", "42")),
        database_url=database_url,
        project_root=PROJECT_ROOT,
    )


settings = load_settings()
