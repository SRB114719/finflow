from __future__ import annotations

import hashlib
from pathlib import Path

from sqlalchemy import Engine, text

from finflow.config import load_settings
from finflow.database.engine import create_db_engine

SCHEMA_MIGRATIONS_DDL = """
CREATE TABLE IF NOT EXISTS schema_migrations (
    version TEXT PRIMARY KEY,
    checksum TEXT NOT NULL,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
"""


def compute_checksum(sql_text: str) -> str:
    return hashlib.sha256(sql_text.encode("utf-8")).hexdigest()


def discover_migrations(migrations_dir: Path | None = None) -> list[Path]:
    """Return sorted SQL migration files from the migrations directory."""
    target_dir = migrations_dir or load_settings().migrations_dir
    if not target_dir.exists():
        raise FileNotFoundError(f"Migrations directory does not exist: {target_dir}")
    return sorted(path for path in target_dir.glob("*.sql") if path.is_file())


def apply_migrations(
    engine: Engine,
    migrations_dir: Path | None = None,
) -> list[str]:
    """Apply pending SQL migrations idempotently and record them in schema_migrations."""
    migration_files = discover_migrations(migrations_dir)

    with engine.begin() as conn:
        conn.exec_driver_sql(SCHEMA_MIGRATIONS_DDL)
        rows = conn.execute(text("SELECT version, checksum FROM schema_migrations")).all()
        applied_versions: dict[str, str] = {row[0]: row[1] for row in rows}

    applied_now: list[str] = []
    for migration_path in migration_files:
        version = migration_path.name
        sql_text = migration_path.read_text(encoding="utf-8")
        checksum = compute_checksum(sql_text)

        if version in applied_versions:
            if applied_versions[version] != checksum:
                raise RuntimeError(
                    f"Checksum mismatch for already-applied migration '{version}'. "
                    "Do not modify applied migrations; add a new migration file instead."
                )
            continue

        with engine.begin() as conn:
            conn.exec_driver_sql(sql_text)
            conn.execute(
                text(
                    "INSERT INTO schema_migrations (version, checksum) "
                    "VALUES (:version, :checksum)"
                ),
                {"version": version, "checksum": checksum},
            )
        applied_now.append(version)

    return applied_now


def main() -> None:
    engine = create_db_engine()
    try:
        applied = apply_migrations(engine)
    finally:
        engine.dispose()

    if applied:
        print(f"Applied migrations: {', '.join(applied)}")
    else:
        print("Database schema is already up to date.")


if __name__ == "__main__":
    main()
