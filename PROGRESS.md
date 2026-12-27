# FinFlow Progress

- **Current Milestone:** M2 — PostgreSQL Database, Schema, Constraints & Migrations
- **Status:** Completed
- **Money Invariant:** Store monetary amounts as integer paise (`int` / `BIGINT`), never floats.

## M1 Checklist
- [x] Repo initialized with `.gitignore` and `.env.example`
- [x] `pyproject.toml`, `PROGRESS.md`, and `README.md` populated
- [x] Pydantic contracts for payments, refunds, and settlements
- [x] Deterministic `scripts/generate_data.py` with anomaly manifest
- [x] Unit tests passing with `pytest` and `ruff check .`

## M2 Checklist
- [x] Added `sqlalchemy>=2.0` and `psycopg[binary]>=3.2` to `pyproject.toml`
- [x] Exposed `database_url` from `DATABASE_URL` in `src/finflow/config.py` (no hardcoded secrets)
- [x] Added local-only PostgreSQL service (`127.0.0.1:5432`) in `docker-compose.yml`
- [x] Created `sql/migrations/001_initial_schema.sql` (`pipeline_runs`, `raw_records`, `payments`, `rejected_records` with `BIGINT` paise, `CHECK` constraints, `UNIQUE (transaction_id)`, and `TIMESTAMPTZ`)
- [x] Created `src/finflow/database/engine.py` and idempotent `src/finflow/database/migrate.py` tracking `schema_migrations`
- [x] Added `tests/unit/test_database_config.py` and `tests/integration/test_db_schema.py` (gracefully skipping when Postgres is unreachable)

## Decisions Log
- 2026-12-26: Scoped M1 strictly to contracts and synthetic CSV/manifest generation; deferring PostgreSQL, Airflow, and Streamlit to later milestones.
- 2026-12-27: Completed M2 database foundation with raw SQL migrations tracked by SHA-256 checksum in `schema_migrations`; deferring M3–M10 ingestion, deduplication, refunds, reconciliation, Airflow, and Streamlit.
