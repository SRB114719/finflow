from __future__ import annotations

from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path

import pytest
from sqlalchemy import Engine, text
from sqlalchemy.exc import SQLAlchemyError

from finflow.config import load_settings
from finflow.database.engine import check_connection, create_db_engine
from finflow.database.migrate import apply_migrations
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


def test_ingest_sample_payments_csv_to_raw(pg_engine: Engine) -> None:
    sample_csv = load_settings().samples_dir / "payments.csv"
    result = ingest_csv_to_raw(pg_engine, sample_csv, "payment", source_name="m3_integration_test")

    try:
        assert result.status == "COMPLETED"
        assert result.record_type == "PAYMENT"
        assert result.rows_loaded > 0

        with pg_engine.connect() as conn:
            run_row = conn.execute(
                text(
                    "SELECT status, file_checksum, finished_at "
                    "FROM pipeline_runs WHERE run_id = :run_id"
                ),
                {"run_id": result.run_id},
            ).one()
            assert run_row[0] == "COMPLETED"
            assert run_row[1] == result.file_checksum
            assert run_row[2] is not None

            raw_rows = conn.execute(
                text(
                    "SELECT source_row_number, record_type, payload "
                    "FROM raw_records WHERE run_id = :run_id ORDER BY source_row_number"
                ),
                {"run_id": result.run_id},
            ).all()

        assert len(raw_rows) == result.rows_loaded
        assert raw_rows[0][0] == 1
        assert raw_rows[0][1] == "PAYMENT"
        assert "transaction_id" in raw_rows[0][2]
    finally:
        with pg_engine.begin() as conn:
            conn.execute(
                text("DELETE FROM pipeline_runs WHERE run_id = :run_id"),
                {"run_id": result.run_id},
            )


def test_ingest_header_only_csv_completes_with_zero_rows(
    pg_engine: Engine,
    tmp_path: Path,
) -> None:
    empty_csv = tmp_path / "header_only.csv"
    empty_csv.write_text("transaction_id,order_id,amount_paise\n", encoding="utf-8")

    result = ingest_csv_to_raw(pg_engine, empty_csv, "payment")
    try:
        assert result.status == "COMPLETED"
        assert result.rows_loaded == 0

        with pg_engine.connect() as conn:
            count = conn.execute(
                text("SELECT COUNT(*) FROM raw_records WHERE run_id = :run_id"),
                {"run_id": result.run_id},
            ).scalar_one()
        assert count == 0
    finally:
        with pg_engine.begin() as conn:
            conn.execute(
                text("DELETE FROM pipeline_runs WHERE run_id = :run_id"),
                {"run_id": result.run_id},
            )


def test_ingest_rolls_back_and_marks_failed_on_db_error(
    pg_engine: Engine,
    tmp_path: Path,
) -> None:
    csv_path = tmp_path / "fail_case.csv"
    csv_path.write_text("transaction_id,amount_paise\nTXN-FAIL-1,1000\n", encoding="utf-8")

    class _FailingSecondTxEngine:
        def __init__(self, inner: Engine) -> None:
            self._inner = inner
            self._calls = 0

        @contextmanager
        def begin(self) -> Generator[object, None, None]:
            self._calls += 1
            with self._inner.begin() as conn:
                yield conn
                if self._calls == 2:
                    raise SQLAlchemyError("forced rollback after raw insert")

    proxy = _FailingSecondTxEngine(pg_engine)
    with pytest.raises(SQLAlchemyError, match="forced rollback"):
        ingest_csv_to_raw(proxy, csv_path, "payment", source_name="m3_fail_test")  # type: ignore[arg-type]

    with pg_engine.connect() as conn:
        run_row = conn.execute(
            text(
                "SELECT run_id, status, finished_at FROM pipeline_runs "
                "WHERE source_name = 'm3_fail_test' ORDER BY run_id DESC LIMIT 1"
            )
        ).one()
        run_id = run_row[0]
        assert run_row[1] == "FAILED"
        assert run_row[2] is not None

        raw_count = conn.execute(
            text("SELECT COUNT(*) FROM raw_records WHERE run_id = :run_id"),
            {"run_id": run_id},
        ).scalar_one()
        assert raw_count == 0

    with pg_engine.begin() as conn:
        conn.execute(
            text("DELETE FROM pipeline_runs WHERE run_id = :run_id"),
            {"run_id": run_id},
        )
