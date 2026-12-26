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
    project_root: Path = PROJECT_ROOT

    @property
    def data_dir(self) -> Path:
        return self.project_root / "data"

    @property
    def samples_dir(self) -> Path:
        return self.data_dir / "samples"


def load_settings() -> Settings:
    return Settings(
        env=os.getenv("FINFLOW_ENV", "local"),
        currency=os.getenv("FINFLOW_CURRENCY", "INR").strip().upper(),
        default_seed=int(os.getenv("FINFLOW_DEFAULT_SEED", "42")),
        project_root=PROJECT_ROOT,
    )


settings = load_settings()
