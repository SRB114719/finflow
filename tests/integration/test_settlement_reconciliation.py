from __future__ import annotations

from collections.abc import Generator

import pytest
from sqlalchemy import Engine, text

from finflow.config import load_settings
from finflow.database.engine import check_connection, create_db_engine
from finflow.database.migrate import apply_migrations
from finflow.dedup.loader import deduplicate_and_load_payments
from finflow.ingestion.raw_loader import ingest_csv_to_raw
from finflow.reconciliation.loader import reconcile_settlements_for_run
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


def test_reconciliation_sample_dataset_and_idempotency(pg_engine: Engine) -> None:
    samples_dir = load_settings().samples_dir
    payments_run = ingest_csv_to_raw(
        pg_engine,
        samples_dir / "payments.csv",
        "payment",
        source_name="m7_payments_setup",
    )
    refunds_run = ingest_csv_to_raw(
        pg_engine,
        samples_dir / "refunds.csv",
        "refund",
        source_name="m7_refunds_setup",
    )
    stl_run_1 = ingest_csv_to_raw(
        pg_engine,
        samples_dir / "settlements.csv",
        "settlement",
        source_name="m7_settlements_run1",
    )
    stl_run_2 = ingest_csv_to_raw(
        pg_engine,
        samples_dir / "settlements.csv",
        "settlement",
        source_name="m7_settlements_run2",
    )

    try:
        deduplicate_and_load_payments(pg_engine, payments_run.run_id)
        process_refunds_for_run(pg_engine, refunds_run.run_id)

        res1 = reconcile_settlements_for_run(pg_engine, stl_run_1.run_id)
        assert res1.inserted_count == stl_run_1.rows_loaded
        assert res1.matched_count > 0
        assert res1.break_count >= 3  # 2 amount mismatches + 1 orphan settlement
        assert res1.duplicate_skipped_count == 0
        assert res1.rejected_count == 0

        res2 = reconcile_settlements_for_run(pg_engine, stl_run_2.run_id)
        assert res2.inserted_count == 0
        assert res2.duplicate_skipped_count == stl_run_2.rows_loaded
        assert res2.break_count == 0

        with pg_engine.connect() as conn:
            break_types = set(
                conn.execute(
                    text(
                        "SELECT break_type FROM reconciliation_breaks WHERE run_id = :run_id"
                    ),
                    {"run_id": stl_run_1.run_id},
                ).scalars().all()
            )
            assert "MISSING_PAYMENT" in break_types
            assert "AMOUNT_MISMATCH" in break_types
    finally:
        with pg_engine.begin() as conn:
            for run_id in (stl_run_2.run_id, stl_run_1.run_id):
                conn.execute(
                    text("DELETE FROM settlements WHERE run_id = :run_id"),
                    {"run_id": run_id},
                )
            conn.execute(
                text("DELETE FROM refunds WHERE run_id = :run_id"),
                {"run_id": refunds_run.run_id},
            )
            conn.execute(
                text("DELETE FROM payments WHERE run_id = :run_id"),
                {"run_id": payments_run.run_id},
            )
            for run_id in (
                stl_run_2.run_id,
                stl_run_1.run_id,
                refunds_run.run_id,
                payments_run.run_id,
            ):
                conn.execute(
                    text("DELETE FROM pipeline_runs WHERE run_id = :run_id"),
                    {"run_id": run_id},
                )
