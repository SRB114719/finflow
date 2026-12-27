# FinFlow

FinFlow is a synthetic financial transaction data pipeline built with Python, Pydantic v2, SQLAlchemy 2.x, PostgreSQL, Streamlit, and optional Apache Airflow orchestration. It demonstrates end-to-end raw ingestion, schema validation and quarantine, payment deduplication and conflict auditing, refund balance invariants, settlement reconciliation, and read-only operational reporting.

> **Data safety:** 100% synthetic data generated from deterministic seeds. No real accounts, cards, PII, or live payment APIs are used.

---

## Architecture & Data Flow

```text
Synthetic CSVs (payments.csv, refunds.csv, settlements.csv)
       │
       ▼  [M3: Ingestion]
  raw_records (JSONB, 1-based source_row_number) + pipeline_runs (SHA-256 checksum)
       │
       ├──▶ [M4: Validation] ── invalid schema ──▶ rejected_records (quarantine)
       │
       ├──▶ [M5: Payment Dedup] ── exact dup ────▶ idempotent skip
       │         │              ── conflict ─────▶ duplicate_conflicts + rejected_records
       │         ▼
       │      payments (UNIQUE transaction_id, BIGINT amount_paise > 0)
       │         │
       ├──▶ [M6: Refunds & Reversals] ── orphan / FX / over-refund ──▶ rejected_records
       │         │
       │         ▼
       │      refunds (UNIQUE refund_id, FK -> payments, cumulative cap <= payment)
       │         │
       └──▶ [M7: Settlement Reconciliation] ── breaks ──▶ reconciliation_breaks
                 │
                 ▼
              settlements (MATCHED / BREAK, integer-paise net = payment - non-FAILED refunds)
                 │
                 ▼  [M8: Reporting & Streamlit]
        Read-only SQL queries + INR integer-paise dashboard
```

---

## Key Invariants

- **Integer paise only:** Monetary values are stored as `int` in Python and `BIGINT` in PostgreSQL—never `float`. Pydantic contracts reject floats/booleans, and INR formatting uses pure integer `divmod` math.
- **Idempotency & conflict isolation:** Re-running ingestion, migrations, deduplication, refunds, or settlement reconciliation never duplicates canonical rows; conflicting duplicates are recorded in `duplicate_conflicts` / `reconciliation_breaks` and quarantined in `rejected_records`.
- **UTC timestamps:** All timestamps are timezone-aware (`TIMESTAMPTZ` in PostgreSQL) and compared in UTC.
- **Forward-only SQL migrations:** `sql/migrations/001`–`005` are tracked with SHA-256 checksums in `schema_migrations`; applied migrations are never mutated.
- **100% synthetic data:** `scripts/generate_data.py` deterministically generates seeded CSVs plus a `manifest.json` documenting injected anomalies.

---

## Local Setup

1. **Install dependencies** (Python 3.11+):
   ```bash
   python -m pip install -e ".[dev]"
   ```
   Optional extras:
   ```bash
   python -m pip install -e ".[dashboard]"       # Streamlit UI
   python -m pip install -e ".[orchestration]"   # Apache Airflow
   ```

2. **Configure environment variables:**
   ```bash
   cp .env.example .env
   ```
   Set `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB`, and `DATABASE_URL` in `.env` (gitignored).

3. **Start local PostgreSQL** (bound strictly to `127.0.0.1:5432`):
   ```bash
   docker compose up -d
   ```

4. **Apply SQL migrations:**
   ```bash
   python -m finflow.database.migrate
   ```

5. *(Optional)* **Regenerate deterministic sample CSVs** (`data/samples/`):
   ```bash
   python scripts/generate_data.py --seed 42 --num-payments 100
   ```

---

## CLI Commands

### Full End-to-End Pipeline (M3 → M4 → M5 → M6 → M7)
```bash
python -m finflow.orchestration.cli
```
Pass `--payments-file`, `--refunds-file`, `--settlements-file`, `--fee-tolerance-paise`, or `--skip-migrations` as needed.

### Individual Stage CLIs
```bash
# M3: Ingest raw CSV into raw_records + pipeline_runs
python -m finflow.ingestion.cli --file data/samples/payments.csv --record-type payment

# M4: Validate raw_records and quarantine invalid rows into rejected_records
python -m finflow.validation.cli --run-id 1

# M5: Deduplicate valid PAYMENT rows and log conflicts
python -m finflow.dedup.cli --run-id 1

# M6: Process REFUND rows and enforce cumulative balance caps
python -m finflow.refunds.cli --run-id 2

# M7: Reconcile SETTLEMENT rows and record reconciliation_breaks
python -m finflow.reconciliation.cli --run-id 3
```

---

## Read-Only Streamlit Dashboard (M8)

```bash
python -m pip install -e ".[dashboard]"
streamlit run src/finflow/dashboard/app.py
```
Displays KPI cards (gross payments, net balance, settled totals, matched vs. breaks, rejected/conflict counts) and tabbed tables for pipeline runs, reconciliation breaks, rejected records, and duplicate conflicts. If `DATABASE_URL` is unset or PostgreSQL is unreachable, the dashboard displays a clear setup warning instead of crashing.

---

## Airflow DAG (M9)

[dags/finflow_daily_pipeline.py](dags/finflow_daily_pipeline.py) defines the `finflow_daily_pipeline` DAG (`@daily`, `catchup=False`, `retries=2`, `retry_delay=5m`) wrapping the same Python stage functions (`apply_migrations` → `ingest_payments` → `validate_payments` → `deduplicate_payments` → `ingest_refunds` → `process_refunds` → `ingest_settlements` → `reconcile_settlements`). `apache-airflow` is an optional dependency; importing and testing the module works even when Airflow is not installed.

---

## Testing & Linting

```bash
python -m ruff check .
python -m pytest -q
```
PostgreSQL integration tests under `tests/integration/` automatically run when `DATABASE_URL` points to a reachable Postgres instance (including in GitHub Actions CI) and skip gracefully otherwise.
