from __future__ import annotations

from collections.abc import Generator
from datetime import UTC, datetime

import pytest
from sqlalchemy import Engine, text
from sqlalchemy.exc import IntegrityError

from finflow.config import load_settings
from finflow.database.engine import check_connection, create_db_engine
from finflow.database.migrate import apply_migrations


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


def test_migrations_are_idempotent(pg_engine: Engine) -> None:
    apply_migrations(pg_engine)
    second_run = apply_migrations(pg_engine)
    assert second_run == []

    with pg_engine.connect() as conn:
        applied = conn.execute(
            text("SELECT version FROM schema_migrations ORDER BY version")
        ).scalars().all()
    assert "001_initial_schema.sql" in applied


def test_payments_unique_transaction_id_enforced(pg_engine: Engine) -> None:
    apply_migrations(pg_engine)

    with pg_engine.connect() as conn:
        tx = conn.begin()
        try:
            run_id = conn.execute(
                text(
                    "INSERT INTO pipeline_runs (source_name, status) "
                    "VALUES ('test_unique', 'RUNNING') RETURNING run_id"
                )
            ).scalar_one()

            insert_payment = text(
                """
                INSERT INTO payments (
                    run_id, transaction_id, order_id, amount_paise,
                    currency, status, payment_method, event_timestamp
                ) VALUES (
                    :run_id, :transaction_id, :order_id, :amount_paise,
                    :currency, :status, :payment_method, :event_timestamp
                )
                """
            )
            params = {
                "run_id": run_id,
                "transaction_id": "TXN-INTEG-UNIQUE-001",
                "order_id": "ORD-INTEG-001",
                "amount_paise": 15000,
                "currency": "INR",
                "status": "SUCCESS",
                "payment_method": "UPI",
                "event_timestamp": datetime(2026, 1, 1, 12, 0, tzinfo=UTC),
            }
            conn.execute(insert_payment, params)

            with pytest.raises(IntegrityError):
                with conn.begin_nested():
                    conn.execute(insert_payment, {**params, "order_id": "ORD-INTEG-002"})
        finally:
            tx.rollback()


@pytest.mark.parametrize("bad_amount", [0, -500])
def test_payments_amount_paise_check_constraint_enforced(
    pg_engine: Engine,
    bad_amount: int,
) -> None:
    apply_migrations(pg_engine)

    with pg_engine.connect() as conn:
        tx = conn.begin()
        try:
            run_id = conn.execute(
                text(
                    "INSERT INTO pipeline_runs (source_name, status) "
                    "VALUES ('test_check', 'RUNNING') RETURNING run_id"
                )
            ).scalar_one()

            with pytest.raises(IntegrityError):
                with conn.begin_nested():
                    conn.execute(
                        text(
                            """
                            INSERT INTO payments (
                                run_id, transaction_id, order_id, amount_paise,
                                currency, status, payment_method, event_timestamp
                            ) VALUES (
                                :run_id, :transaction_id, :order_id, :amount_paise,
                                'INR', 'SUCCESS', 'CARD', :event_timestamp
                            )
                            """
                        ),
                        {
                            "run_id": run_id,
                            "transaction_id": f"TXN-INTEG-BAD-{bad_amount}",
                            "order_id": "ORD-INTEG-BAD",
                            "amount_paise": bad_amount,
                            "event_timestamp": datetime(2026, 1, 1, 12, 0, tzinfo=UTC),
                        },
                    )
        finally:
            tx.rollback()
