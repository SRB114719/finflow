from __future__ import annotations

import json
from collections.abc import Generator

import pytest
from sqlalchemy import Engine, text

from finflow.config import load_settings
from finflow.database.engine import check_connection, create_db_engine
from finflow.orchestration.runner import PipelineBatchConfig, run_pipeline_batch


@pytest.fixture(scope="module")
def pg_engine() -> Generator[Engine, None, None]:
    database_url = load_settings().database_url
    if not database_url:
        pytest.skip("DATABASE_URL is not configured; skipping PostgreSQL integration tests.")

    engine = create_db_engine(database_url, connect_args={"connect_timeout": 2})
    if not check_connection(engine):
        engine.dispose()
        pytest.skip("PostgreSQL is unreachable; skipping PostgreSQL integration tests.")

    try:
        yield engine
    finally:
        engine.dispose()


def test_full_pipeline_end_to_end_and_second_run_idempotency(pg_engine: Engine) -> None:
    samples_dir = load_settings().samples_dir
    manifest = json.loads((samples_dir / "manifest.json").read_text(encoding="utf-8"))
    expected_invalid_payments = int(manifest["anomalies"]["invalid_payment_rows"])
    expected_dup_payments = int(manifest["anomalies"]["duplicate_payment_rows"])

    config1 = PipelineBatchConfig.from_samples(source_prefix="m9_e2e_run1")
    config2 = PipelineBatchConfig.from_samples(source_prefix="m9_e2e_run2")

    summary1 = run_pipeline_batch(pg_engine, config1)
    summary2 = run_pipeline_batch(pg_engine, config2)

    run_ids = [
        summary2.settlements_ingestion.run_id,
        summary1.settlements_ingestion.run_id,
        summary2.refunds_ingestion.run_id,
        summary1.refunds_ingestion.run_id,
        summary2.payments_ingestion.run_id,
        summary1.payments_ingestion.run_id,
    ]

    try:
        # First run assertions
        assert summary1.payments_validation.rejected_count == expected_invalid_payments
        assert summary1.payments_dedup.duplicate_skipped_count == expected_dup_payments
        assert summary1.payments_dedup.inserted_count == (
            summary1.payments_ingestion.rows_loaded
            - expected_invalid_payments
            - expected_dup_payments
        )
        assert summary1.refunds_processing.inserted_count > 0
        assert summary1.refunds_processing.rejected_count == 2
        assert summary1.settlements_reconciliation.matched_count > 0
        assert summary1.settlements_reconciliation.break_count >= 3

        # Second run idempotency assertions
        assert summary2.payments_dedup.inserted_count == 0
        assert summary2.refunds_processing.inserted_count == 0
        assert summary2.settlements_reconciliation.inserted_count == 0
        assert summary2.settlements_reconciliation.break_count == 0
    finally:
        with pg_engine.begin() as conn:
            for run_id in (
                summary2.settlements_ingestion.run_id,
                summary1.settlements_ingestion.run_id,
            ):
                conn.execute(
                    text("DELETE FROM settlements WHERE run_id = :run_id"),
                    {"run_id": run_id},
                )
            for run_id in (
                summary2.refunds_ingestion.run_id,
                summary1.refunds_ingestion.run_id,
            ):
                conn.execute(
                    text("DELETE FROM refunds WHERE run_id = :run_id"),
                    {"run_id": run_id},
                )
            for run_id in (
                summary2.payments_ingestion.run_id,
                summary1.payments_ingestion.run_id,
            ):
                conn.execute(
                    text("DELETE FROM payments WHERE run_id = :run_id"),
                    {"run_id": run_id},
                )
            for run_id in run_ids:
                conn.execute(
                    text("DELETE FROM pipeline_runs WHERE run_id = :run_id"),
                    {"run_id": run_id},
                )
