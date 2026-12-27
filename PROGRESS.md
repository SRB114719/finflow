# FinFlow Progress

- **Current Milestone:** M10 — Final Hardening, CI, Docs & Verification
- **Status:** Completed (M1–M10 complete)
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

## M3 Checklist
- [x] Added forward migration `sql/migrations/002_pipeline_runs_completed_status.sql` (`COMPLETED` run status + `file_checksum`)
- [x] Created `src/finflow/ingestion/csv_reader.py` (1-based `source_row_number`, SHA-256 checksum, missing/malformed file errors, header-only CSV handling)
- [x] Created `src/finflow/ingestion/raw_loader.py` (`RUNNING` → `COMPLETED` / rollback + `FAILED` run lifecycle, JSONB `raw_records` storage)
- [x] Added CLI runner `src/finflow/ingestion/cli.py` (`python -m finflow.ingestion.cli --file ... --record-type ...`)
- [x] Added `tests/unit/test_csv_ingestion.py` and `tests/integration/test_raw_ingestion.py` (gracefully skipping when Postgres is unreachable)

## M4 Checklist
- [x] Created `src/finflow/validation/validator.py` validating raw JSONB payloads against `PaymentRecord`, `RefundRecord`, and `SettlementRecord` with explicit formatted reasons
- [x] Created `src/finflow/validation/quarantine.py` loading `raw_records` by `run_id`, inserting valid `PAYMENT` rows into `payments`, and quarantining invalid rows into `rejected_records`
- [x] Added CLI runner `src/finflow/validation/cli.py` (`python -m finflow.validation.cli --run-id <run_id>`)
- [x] Added `tests/unit/test_validation.py` and `tests/integration/test_validation_quarantine.py` (gracefully skipping when Postgres is unreachable)

## M5 Checklist
- [x] Added forward migration `sql/migrations/003_dedup_conflicts.sql` (`duplicate_conflicts` audit table + idempotent partial unique index, preserving `001` and `002` checksums)
- [x] Created `src/finflow/dedup/policy.py` classifying `INSERT`, `DUPLICATE_SKIP` (exact match), and `CONFLICT` (same `transaction_id`, differing contract fields)
- [x] Created `src/finflow/dedup/loader.py` returning `DedupResult(run_id, inserted_count, duplicate_skipped_count, conflict_count)` and recording conflicts into `duplicate_conflicts` + `rejected_records`
- [x] Added CLI runner `src/finflow/dedup/cli.py` (`python -m finflow.dedup.cli --run-id <run_id>`)
- [x] Added `tests/unit/test_dedup.py` and `tests/integration/test_dedup_idempotency.py` (gracefully skipping when Postgres is unreachable)

## M6 Checklist
- [x] Added forward migration `sql/migrations/004_refunds_reversals.sql` (`refunds` table with unique `refund_id`, FK → `payments(transaction_id)`, `BIGINT` `amount_paise > 0`, `CHAR(3)` currency, status `CHECK`, and `TIMESTAMPTZ` columns)
- [x] Created `src/finflow/refunds/policy.py` enforcing parent payment existence, matching currency, cumulative refund cap `<= payment.amount_paise`, exact vs. conflicting duplicate `refund_id`, and integer-paise `compute_net_balance_paise`
- [x] Created `src/finflow/refunds/loader.py` loading `REFUND` rows from `raw_records`, inserting valid refunds, skipping exact duplicates idempotently, and quarantining violations into `rejected_records`
- [x] Added CLI runner `src/finflow/refunds/cli.py` (`python -m finflow.refunds.cli --run-id <run_id>`)
- [x] Added `tests/unit/test_refunds.py` and `tests/integration/test_refunds_invariants.py` (gracefully skipping when Postgres is unreachable)

## M7 Checklist
- [x] Added forward migration `sql/migrations/005_settlement_reconciliation.sql` (`settlements` + `reconciliation_breaks` tables with `BIGINT` integer paise, `CHECK` constraints, `TIMESTAMPTZ`, and indexes without modifying `001`–`004`)
- [x] Created `src/finflow/reconciliation/engine.py` implementing integer-paise settlement matching, exact vs. conflicting duplicate `settlement_id`, and explicit break classification (`MISSING_PAYMENT`, `AMOUNT_MISMATCH`, `CURRENCY_MISMATCH`, `FEE_DISCREPANCY`, `SETTLEMENT_CONFLICT`)
- [x] Created `src/finflow/reconciliation/loader.py` validating `SETTLEMENT` rows from `raw_records`, quarantining invalid rows, inserting settlements idempotently, and persisting `reconciliation_breaks`
- [x] Added CLI runner `src/finflow/reconciliation/cli.py` (`python -m finflow.reconciliation.cli --run-id <run_id>`)
- [x] Added `tests/unit/test_reconciliation.py` and `tests/integration/test_settlement_reconciliation.py` (gracefully skipping when Postgres is unreachable)

## M8 Checklist
- [x] Added optional `[dashboard]` extra (`streamlit>=1.38`) in `pyproject.toml`
- [x] Created `src/finflow/reporting/formatter.py` for pure integer-paise INR formatting (zero float math)
- [x] Created `src/finflow/reporting/queries.py` with read-only `SELECT` queries for pipeline runs, net balances, reconciliation summary/breaks, rejected records, and duplicate conflicts
- [x] Created read-only Streamlit dashboard `src/finflow/dashboard/app.py` with KPI cards, tables, and clear offline/unconfigured DB messaging
- [x] Added `tests/unit/test_reporting.py` and `tests/integration/test_reporting_queries.py` (gracefully skipping when Postgres is unreachable)

## M9 Checklist
- [x] Added optional `[orchestration]` extra (`apache-airflow>=2.9`) in `pyproject.toml`
- [x] Created `src/finflow/orchestration/runner.py` (`PipelineBatchConfig`, `PipelineBatchSummary`, `run_pipeline_batch`) chaining M3 → M4 → M5 → M6 → M7
- [x] Created `src/finflow/orchestration/cli.py` invocable via `python -m finflow.orchestration.cli`
- [x] Created Airflow DAG `dags/finflow_daily_pipeline.py` wrapping the same stage functions with retries, dependencies, and optional Airflow imports
- [x] Added `tests/unit/test_orchestration.py` and `tests/integration/test_full_pipeline.py` (gracefully skipping when Postgres is unreachable)

## M10 Checklist
- [x] Added `.github/workflows/ci.yml` with `lint-and-unit` and `postgres-integration` (`postgres:16` service container) jobs
- [x] Upgraded `README.md` with architecture diagram, invariants, local setup, CLI reference, Streamlit dashboard, and Airflow DAG usage
- [x] Completed hardening/hygiene audit (no hardcoded secrets, no float money math, `.gitignore` hygiene, `sql/migrations/001`–`005` untouched, all CLI `--help` checks passing)
- [x] Verified `python -m ruff check .` and `python -m pytest -q`

## Decisions Log
- 2026-12-26: Scoped M1 strictly to contracts and synthetic CSV/manifest generation; deferring PostgreSQL, Airflow, and Streamlit to later milestones.
- 2026-12-27: Completed M2 database foundation with raw SQL migrations tracked by SHA-256 checksum in `schema_migrations`; deferring M3–M10 ingestion, deduplication, refunds, reconciliation, Airflow, and Streamlit.
- 2026-12-27: Completed M3 CSV ingestion and raw JSONB landing layer with forward migration `002_pipeline_runs_completed_status.sql`; deferring M4–M10 validation routing, deduplication, refunds, reconciliation, Airflow, and Streamlit.
- 2026-12-27: Completed M4 Pydantic validation and `rejected_records` quarantine; using `ON CONFLICT (transaction_id) DO NOTHING` on `payments` inserts so M4 handles duplicate sample rows safely while deferring M5 deduplication conflict policies, M6 refunds, M7 reconciliation, M8 Streamlit, and M9 Airflow.
- 2026-12-27: Completed M5 deduplication and idempotency with forward migration `003_dedup_conflicts.sql`; exact duplicates are skipped idempotently and conflicting duplicates are logged to `duplicate_conflicts` and quarantined in `rejected_records` without overwriting `payments`. Deferring M6–M9.
- 2026-12-27: Completed M6 refunds, reversals, and balance invariants with forward migration `004_refunds_reversals.sql`; non-`FAILED` cumulative refunds are capped at `payment.amount_paise` in integer paise and violations are quarantined in `rejected_records`. Deferring M7–M9.
- 2026-12-27: Completed M7 settlement reconciliation with forward migration `005_settlement_reconciliation.sql`; settlements are matched in integer paise against `payments` minus non-`FAILED` `refunds`, persisting breaks (`MISSING_PAYMENT`, `AMOUNT_MISMATCH`, `CURRENCY_MISMATCH`, `FEE_DISCREPANCY`, `SETTLEMENT_CONFLICT`) in `reconciliation_breaks`. Deferring M8 Streamlit and M9 Airflow.
- 2026-12-27: Completed M8 read-only reporting queries and Streamlit dashboard with zero-float integer-paise INR formatting and optional `[dashboard]` extra. Deferring M9 Airflow DAGs and M10 final hardening.
- 2026-12-27: Completed M9 end-to-end pipeline orchestration and optional-Airflow DAG (`dags/finflow_daily_pipeline.py`); added `load_valid_payments=False` option on M4's `validate_and_quarantine_run` so M4 quarantines invalid payment rows while M5 owns `payments` insertion and conflict classification. Deferring M10 final hardening.
- 2026-12-27: Completed M10 final hardening, GitHub Actions CI (unit + PostgreSQL 16 integration jobs), and portfolio-ready documentation without modifying `sql/migrations/001`–`005`.
