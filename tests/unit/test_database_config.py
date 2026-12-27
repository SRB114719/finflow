from __future__ import annotations

import pytest
from sqlalchemy import Engine
from sqlalchemy.orm import sessionmaker

from finflow.config import load_settings
from finflow.database.engine import (
    check_connection,
    create_db_engine,
    create_session_factory,
)
from finflow.database.migrate import compute_checksum, discover_migrations


def test_database_url_unset_has_no_hardcoded_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DATABASE_URL", raising=False)

    loaded = load_settings()
    assert loaded.database_url is None
    with pytest.raises(ValueError, match="DATABASE_URL is not set"):
        loaded.require_database_url()


def test_database_url_reads_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    test_url = "postgresql+psycopg://test_user:test_pass@127.0.0.1:5432/finflow_test"
    monkeypatch.setenv("DATABASE_URL", test_url)

    loaded = load_settings()
    assert loaded.database_url == test_url
    assert loaded.require_database_url() == test_url


def test_create_db_engine_and_session_factory(monkeypatch: pytest.MonkeyPatch) -> None:
    test_url = "postgresql+psycopg://test_user:test_pass@127.0.0.1:5432/finflow_test"
    monkeypatch.setenv("DATABASE_URL", test_url)

    engine = create_db_engine()
    try:
        assert isinstance(engine, Engine)
        assert engine.url.drivername == "postgresql+psycopg"
        assert engine.url.host == "127.0.0.1"
        assert engine.url.port == 5432
        assert engine.url.database == "finflow_test"

        session_factory = create_session_factory(engine)
        assert isinstance(session_factory, sessionmaker)
    finally:
        engine.dispose()


def test_discover_migrations_contains_initial_schema() -> None:
    migrations = discover_migrations()
    assert len(migrations) >= 1
    assert migrations[0].name == "001_initial_schema.sql"

    sql_text = migrations[0].read_text(encoding="utf-8")
    assert len(compute_checksum(sql_text)) == 64
    for required_fragment in (
        "pipeline_runs",
        "raw_records",
        "payments",
        "rejected_records",
        "amount_paise BIGINT NOT NULL CHECK (amount_paise > 0)",
        "UNIQUE (transaction_id)",
        "TIMESTAMPTZ",
    ):
        assert required_fragment in sql_text


def test_check_connection_returns_false_when_unreachable() -> None:
    engine = create_db_engine(
        "postgresql+psycopg://invalid:invalid@127.0.0.1:1/nonexistent",
        connect_args={"connect_timeout": 1},
    )
    try:
        assert check_connection(engine) is False
    finally:
        engine.dispose()
