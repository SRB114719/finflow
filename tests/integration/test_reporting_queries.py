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
from finflow.reporting.queries import (
    fetch_balance_summary,
    fetch_duplicate_conflicts,
    fetch_pipeline_runs,
    fetch_reconciliation_breaks,
    fetch_reconciliation_summary,
    fetch_rejected_records,
)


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


def test_reporting_queries_end_to_end_read_only(pg_engine: Engine) -> None:
    samples_dir = load_settings().samples_dir
    pay_run = ingest_csv_to_raw(
        pg_engine,
        samples_dir / "payments.csv",
        "payment",
        source_name="m8_reporting_payments",
    )
    rfd_run = ingest_csv_to_raw(
        pg_engine,
        samples_dir / "refunds.csv",
        "refund",
        source_name="m8_reporting_refunds",
    )
    stl_run = ingest_csv_to_raw(
        pg_engine,
        samples_dir / "settlements.csv",
        "settlement",
        source_name="m8_reporting_settlements",
    )

    try:
        deduplicate_and_load_payments(pg_engine, pay_run.run_id)
        process_refunds_for_run(pg_engine, rfd_run.run_id)
        reconcile_settlements_for_run(pg_engine, stl_run.run_id)

        runs = fetch_pipeline_runs(pg_engine, limit=10)
        run_ids = {r.run_id for r in runs}
        assert {pay_run.run_id, rfd_run.run_id, stl_run.run_id}.issubset(run_ids)

        balance = fetch_balance_summary(pg_engine)
        assert balance.payment_count > 0
        assert balance.net_balance_paise == (
            balance.gross_payments_paise - balance.total_refunds_paise
        )

        recon = fetch_reconciliation_summary(pg_engine)
        assert recon.total_settlements > 0
        assert recon.total_breaks >= 3

        breaks = fetch_reconciliation_breaks(pg_engine, run_id=stl_run.run_id)
        assert len(breaks) >= 3

        rejected = fetch_rejected_records(pg_engine, run_id=rfd_run.run_id)
        assert len(rejected) == 2

        conflicts = fetch_duplicate_conflicts(pg_engine, run_id=pay_run.run_id)
        assert isinstance(conflicts, list)
    finally:
        with pg_engine.begin() as conn:
            conn.execute(
                text("DELETE FROM settlements WHERE run_id = :run_id"),
                {"run_id": stl_run.run_id},
            )
            conn.execute(
                text("DELETE FROM refunds WHERE run_id = :run_id"),
                {"run_id": rfd_run.run_id},
            )
            conn.execute(
                text("DELETE FROM payments WHERE run_id = :run_id"),
                {"run_id": pay_run.run_id},
            )
            for run_id in (stl_run.run_id, rfd_run.run_id, pay_run.run_id):
                conn.execute(
                    text("DELETE FROM pipeline_runs WHERE run_id = :run_id"),
                    {"run_id": run_id},
                )
