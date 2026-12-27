from __future__ import annotations

import json
from collections.abc import Generator

import pytest
from sqlalchemy import Engine, text

from finflow.config import load_settings
from finflow.database.engine import check_connection, create_db_engine
from finflow.database.migrate import apply_migrations
from finflow.ingestion.raw_loader import ingest_csv_to_raw
from finflow.validation.quarantine import validate_and_quarantine_run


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


def test_validate_and_quarantine_sample_payments_run(pg_engine: Engine) -> None:
    samples_dir = load_settings().samples_dir
    sample_csv = samples_dir / "payments.csv"
    manifest = json.loads((samples_dir / "manifest.json").read_text(encoding="utf-8"))
    expected_invalid = int(manifest["anomalies"]["invalid_payment_rows"])

    ingest_result = ingest_csv_to_raw(
        pg_engine,
        sample_csv,
        "payment",
        source_name="m4_validation_integration_test",
    )

    try:
        summary = validate_and_quarantine_run(pg_engine, ingest_result.run_id)
        assert summary.run_id == ingest_result.run_id
        assert summary.rejected_count == expected_invalid
        assert summary.valid_count == ingest_result.rows_loaded - expected_invalid

        with pg_engine.connect() as conn:
            rejected_rows = conn.execute(
                text(
                    "SELECT raw_id, record_type, reason, payload "
                    "FROM rejected_records "
                    "WHERE run_id = :run_id ORDER BY rejected_id"
                ),
                {"run_id": ingest_result.run_id},
            ).all()
            payment_count = conn.execute(
                text("SELECT COUNT(*) FROM payments WHERE run_id = :run_id"),
                {"run_id": ingest_result.run_id},
            ).scalar_one()

        assert len(rejected_rows) == expected_invalid
        for raw_id, record_type, reason, payload in rejected_rows:
            assert raw_id is not None
            assert record_type == "PAYMENT"
            assert isinstance(reason, str) and len(reason.strip()) > 0
            assert isinstance(payload, dict)

        assert payment_count > 0
    finally:
        with pg_engine.begin() as conn:
            conn.execute(
                text("DELETE FROM payments WHERE run_id = :run_id"),
                {"run_id": ingest_result.run_id},
            )
            conn.execute(
                text("DELETE FROM pipeline_runs WHERE run_id = :run_id"),
                {"run_id": ingest_result.run_id},
            )
