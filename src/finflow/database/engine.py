from __future__ import annotations

from typing import Any

from sqlalchemy import Engine, create_engine, text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session, sessionmaker

from finflow.config import load_settings


def create_db_engine(
    database_url: str | None = None,
    *,
    echo: bool = False,
    connect_args: dict[str, Any] | None = None,
) -> Engine:
    """Create a SQLAlchemy 2.x Engine using an explicit URL or DATABASE_URL."""
    resolved_url = database_url or load_settings().require_database_url()
    kwargs: dict[str, Any] = {
        "future": True,
        "pool_pre_ping": True,
        "echo": echo,
    }
    if connect_args is not None:
        kwargs["connect_args"] = connect_args
    return create_engine(resolved_url, **kwargs)


def create_session_factory(engine: Engine) -> sessionmaker[Session]:
    """Create a SQLAlchemy 2.x session factory bound to the given engine."""
    return sessionmaker(
        bind=engine,
        autoflush=False,
        autocommit=False,
        expire_on_commit=False,
    )


def check_connection(engine: Engine) -> bool:
    """Return True if the database responds to SELECT 1, else False."""
    try:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        return True
    except SQLAlchemyError:
        return False
