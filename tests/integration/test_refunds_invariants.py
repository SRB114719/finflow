from __future__ import annotations

from collections.abc import Generator

import pytest
from sqlalchemy import Engine, text

from finflow.config import load_settings
from finflow.database.engine import check_connection, create_db_engine
from finflow.database.migrate import apply_migrations
from finflow.dedup.loader import deduplicate_and_load_payments
from finflow.ingestion.raw_loader import ingest_csv_to_raw
from finflow.refunds.loader import process_refunds_for_run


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


def test_refunds_sample_dataset_enforces_over_refund_and_idempotency(pg_engine: Engine) -> None:
    samples_dir = load_settings().samples_dir
    payments_run = ingest_csv_to_raw(
        pg_engine,
        samples_dir / "payments.csv",
        "payment",
        source_name="m6_payments_setup",
    )
    refunds_run_1 = ingest_csv_to_raw(
        pg_engine,
        samples_dir / "refunds.csv",
        "refund",
        source_name="m6_refunds_run1",
    )
    refunds_run_2 = ingest_csv_to_raw(
        pg_engine,
        samples_dir / "refunds.csv",
        "refund",
        source_name="m6_refunds_run2",
    )

    try:
        deduplicate_and_load_payments(pg_engine, payments_run.run_id)

        res1 = process_refunds_for_run(pg_engine, refunds_run_1.run_id)
        assert res1.inserted_count > 0
        # Sample dataset injects 1 single over-refund + 1 cumulative over-refund (2nd part rejected)
        assert res1.rejected_count == 2
        assert res1.duplicate_skipped_count == 0

        # Re-running the same refunds file is idempotent for accepted refunds
        res2 = process_refunds_for_run(pg_engine, refunds_run_2.run_id)
        assert res2.inserted_count == 0
        assert res2.duplicate_skipped_count == res1.inserted_count
        assert res2.rejected_count == 2

        with pg_engine.connect() as conn:
            over_refund_reasons = conn.execute(
                text(
                    "SELECT reason FROM rejected_records "
                    "WHERE run_id = :run_id AND record_type = 'REFUND'"
                ),
                {"run_id": refunds_run_1.run_id},
            ).scalars().all()
            assert len(over_refund_reasons) == 2
            assert all("OVER_REFUND" in r for r in over_refund_reasons)

            violating_balances = conn.execute(
                text(
                    "SELECT p.transaction_id "
                    "FROM payments p "
                    "JOIN refunds r ON r.transaction_id = p.transaction_id "
                    "WHERE r.status <> 'FAILED' "
                    "GROUP BY p.transaction_id, p.amount_paise "
                    "HAVING SUM(r.amount_paise) > p.amount_paise"
                )
            ).all()
            assert violating_balances == []
    finally:
        with pg_engine.begin() as conn:
            for run_id in (refunds_run_2.run_id, refunds_run_1.run_id):
                conn.execute(
                    text("DELETE FROM refunds WHERE run_id = :run_id"),
                    {"run_id": run_id},
                )
            conn.execute(
                text("DELETE FROM payments WHERE run_id = :run_id"),
                {"run_id": payments_run.run_id},
            )
            for run_id in (refunds_run_2.run_id, refunds_run_1.run_id, payments_run.run_id):
                conn.execute(
                    text("DELETE FROM pipeline_runs WHERE run_id = :run_id"),
                    {"run_id": run_id},
                )
