from __future__ import annotations

import json
from collections.abc import Generator
from pathlib import Path

import pytest
from sqlalchemy import Engine, text

from finflow.config import load_settings
from finflow.database.engine import check_connection, create_db_engine
from finflow.database.migrate import apply_migrations
from finflow.dedup.loader import deduplicate_and_load_payments
from finflow.ingestion.raw_loader import ingest_csv_to_raw


@pytest.fixture(scope="module")
def pg_engine() -> Generator[Engine, None, None]:
    database_url = load_settings().database_url
    if not database_url:
        pytest.skip("DATABASE_URL is not configured; skipping PostgreSQL integration tests.")

    engine = create_db_engine(database_url, connect_args={"connect_timeout": 2})
    if not check_connection(engine):
        engine.dispose()
        pytest.skip("PostgreSQL is unreachable; skipping PostgreSQL integration tests.")

    apply_migrations(engine)
    try:
        yield engine
    finally:
        engine.dispose()


def test_dedup_sample_payments_and_second_run_idempotency(pg_engine: Engine) -> None:
    samples_dir = load_settings().samples_dir
    sample_csv = samples_dir / "payments.csv"
    manifest = json.loads((samples_dir / "manifest.json").read_text(encoding="utf-8"))
    expected_dups = int(manifest["anomalies"]["duplicate_payment_rows"])
    expected_invalid = int(manifest["anomalies"]["invalid_payment_rows"])

    run1 = ingest_csv_to_raw(pg_engine, sample_csv, "payment", source_name="m5_idempotency_run1")
    run2 = ingest_csv_to_raw(pg_engine, sample_csv, "payment", source_name="m5_idempotency_run2")

    try:
        res1 = deduplicate_and_load_payments(pg_engine, run1.run_id)
        expected_unique_valid = run1.rows_loaded - expected_invalid - expected_dups
        assert res1.inserted_count == expected_unique_valid
        assert res1.duplicate_skipped_count == expected_dups
        assert res1.conflict_count == 0

        res2 = deduplicate_and_load_payments(pg_engine, run2.run_id)
        assert res2.inserted_count == 0
        assert res2.duplicate_skipped_count == run2.rows_loaded - expected_invalid
        assert res2.conflict_count == 0
    finally:
        with pg_engine.begin() as conn:
            for run_id in (run1.run_id, run2.run_id):
                conn.execute(
                    text("DELETE FROM payments WHERE run_id = :run_id"),
                    {"run_id": run_id},
                )
                conn.execute(
                    text("DELETE FROM pipeline_runs WHERE run_id = :run_id"),
                    {"run_id": run_id},
                )


def test_dedup_conflicting_duplicate_recorded_without_overwriting(
    pg_engine: Engine,
    tmp_path: Path,
) -> None:
    header = "transaction_id,order_id,amount_paise,currency,status,payment_method,event_timestamp\n"
    csv1 = tmp_path / "batch1.csv"
    csv1.write_text(
        header + "TXN-M5-CONFLICT-1,ORD-M5-1,10000,INR,SUCCESS,UPI,2026-01-01T10:00:00+00:00\n",
        encoding="utf-8",
    )
    csv2 = tmp_path / "batch2.csv"
    csv2.write_text(
        header + "TXN-M5-CONFLICT-1,ORD-M5-1,12500,INR,FAILED,UPI,2026-01-01T10:00:00+00:00\n",
        encoding="utf-8",
    )

    run1 = ingest_csv_to_raw(pg_engine, csv1, "payment", source_name="m5_conflict_run1")
    run2 = ingest_csv_to_raw(pg_engine, csv2, "payment", source_name="m5_conflict_run2")

    try:
        res1 = deduplicate_and_load_payments(pg_engine, run1.run_id)
        assert res1.inserted_count == 1
        assert res1.conflict_count == 0

        res2 = deduplicate_and_load_payments(pg_engine, run2.run_id)
        assert res2.inserted_count == 0
        assert res2.duplicate_skipped_count == 0
        assert res2.conflict_count == 1

        with pg_engine.connect() as conn:
            stored_amount = conn.execute(
                text("SELECT amount_paise FROM payments WHERE transaction_id = 'TXN-M5-CONFLICT-1'")
            ).scalar_one()
            assert stored_amount == 10_000

            conflict = conn.execute(
                text(
                    "SELECT transaction_id, differing_fields "
                    "FROM duplicate_conflicts WHERE run_id = :run_id"
                ),
                {"run_id": run2.run_id},
            ).one()
            assert conflict[0] == "TXN-M5-CONFLICT-1"
            assert sorted(conflict[1]) == ["amount_paise", "status"]

            rejected_reason = conn.execute(
                text("SELECT reason FROM rejected_records WHERE run_id = :run_id"),
                {"run_id": run2.run_id},
            ).scalar_one()
            assert "DUPLICATE_CONFLICT" in rejected_reason
    finally:
        with pg_engine.begin() as conn:
            for run_id in (run1.run_id, run2.run_id):
                conn.execute(
                    text("DELETE FROM payments WHERE run_id = :run_id"),
                    {"run_id": run_id},
                )
                conn.execute(
                    text("DELETE FROM pipeline_runs WHERE run_id = :run_id"),
                    {"run_id": run_id},
                )
