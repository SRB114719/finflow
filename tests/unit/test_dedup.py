from __future__ import annotations

import json
from collections.abc import Generator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta, timezone
from typing import Any

import pytest

from finflow.contracts import PaymentRecord
from finflow.database.migrate import discover_migrations
from finflow.dedup.cli import parse_args
from finflow.dedup.loader import DedupResult, deduplicate_and_load_payments
from finflow.dedup.policy import PaymentCandidate, classify_payment_batch, compare_payments


def _make_payment(**overrides: Any) -> PaymentRecord:
    base: dict[str, Any] = {
        "transaction_id": "TXN-000001",
        "order_id": "ORD-000001",
        "amount_paise": 25_000,
        "currency": "INR",
        "status": "SUCCESS",
        "payment_method": "UPI",
        "event_timestamp": datetime(2026, 1, 1, 10, 0, tzinfo=UTC),
    }
    base.update(overrides)
    return PaymentRecord(**base)


def test_compare_payments_exact_and_utc_offset_equivalent() -> None:
    utc_payment = _make_payment(event_timestamp=datetime(2026, 1, 1, 10, 0, tzinfo=UTC))
    ist = timezone(timedelta(hours=5, minutes=30))
    ist_payment = _make_payment(event_timestamp=datetime(2026, 1, 1, 15, 30, tzinfo=ist))

    assert compare_payments(utc_payment, ist_payment) == []


def test_compare_payments_detects_differing_contract_fields() -> None:
    existing = _make_payment()
    incoming = _make_payment(
        amount_paise=30_000,
        status="FAILED",
        payment_method="CARD",
    )
    assert compare_payments(existing, incoming) == ["amount_paise", "payment_method", "status"]


def test_classify_payment_batch_handles_cross_run_and_intra_batch_duplicates() -> None:
    existing_txn = _make_payment(transaction_id="TXN-EXISTING", amount_paise=10_000)

    candidates = [
        # Cross-run exact duplicate -> DUPLICATE_SKIP
        PaymentCandidate(
            raw_id=1,
            record=_make_payment(transaction_id="TXN-EXISTING", amount_paise=10_000),
        ),
        # Cross-run conflict -> CONFLICT
        PaymentCandidate(
            raw_id=2,
            record=_make_payment(transaction_id="TXN-EXISTING", amount_paise=99_999),
        ),
        # Brand new -> INSERT
        PaymentCandidate(
            raw_id=3,
            record=_make_payment(transaction_id="TXN-NEW", amount_paise=5_000),
        ),
        # Intra-batch exact duplicate of TXN-NEW -> DUPLICATE_SKIP
        PaymentCandidate(
            raw_id=4,
            record=_make_payment(transaction_id="TXN-NEW", amount_paise=5_000),
        ),
        # Intra-batch conflict against TXN-NEW -> CONFLICT
        PaymentCandidate(
            raw_id=5,
            record=_make_payment(transaction_id="TXN-NEW", amount_paise=5_000, status="PENDING"),
        ),
    ]

    decisions = classify_payment_batch(candidates, existing_by_txn={"TXN-EXISTING": existing_txn})
    assert [d.action for d in decisions] == [
        "DUPLICATE_SKIP",
        "CONFLICT",
        "INSERT",
        "DUPLICATE_SKIP",
        "CONFLICT",
    ]
    assert decisions[1].differing_fields == ("amount_paise",)
    assert decisions[4].differing_fields == ("status",)


class _FakeResult:
    def __init__(self, *, scalar: Any = None, rows: list[tuple[Any, ...]] | None = None) -> None:
        self._scalar = scalar
        self._rows = rows or []

    def scalar_one_or_none(self) -> Any:
        return self._scalar

    def all(self) -> list[tuple[Any, ...]]:
        return self._rows


class _FakeConn:
    def __init__(
        self,
        *,
        run_exists: bool,
        raw_rows: list[tuple[int, dict[str, Any]]],
        existing_rows: list[tuple[Any, ...]],
        log: list[tuple[str, Any]],
    ) -> None:
        self._run_exists = run_exists
        self._raw_rows = raw_rows
        self._existing_rows = existing_rows
        self._log = log

    def execute(self, statement: Any, params: Any = None) -> _FakeResult:
        sql = str(statement)
        self._log.append((sql, params))
        if "FROM pipeline_runs" in sql:
            return _FakeResult(scalar=1 if self._run_exists else None)
        if "FROM raw_records" in sql:
            return _FakeResult(rows=self._raw_rows)
        if "FROM payments" in sql:
            return _FakeResult(rows=self._existing_rows)
        return _FakeResult()


class _FakeEngine:
    def __init__(
        self,
        *,
        run_exists: bool = True,
        raw_rows: list[tuple[int, dict[str, Any]]] | None = None,
        existing_rows: list[tuple[Any, ...]] | None = None,
    ) -> None:
        self.run_exists = run_exists
        self.raw_rows = raw_rows or []
        self.existing_rows = existing_rows or []
        self.executed: list[tuple[str, Any]] = []

    @contextmanager
    def begin(self) -> Generator[_FakeConn, None, None]:
        yield _FakeConn(
            run_exists=self.run_exists,
            raw_rows=self.raw_rows,
            existing_rows=self.existing_rows,
            log=self.executed,
        )


def test_deduplicate_and_load_payments_returns_counts_and_records_conflicts() -> None:
    ts = datetime(2026, 1, 1, 10, 0, tzinfo=UTC)
    existing_row = ("TXN-001", "ORD-001", 10_000, "INR", "SUCCESS", "UPI", ts)
    raw_rows = [
        (
            10,
            {
                "transaction_id": "TXN-001",
                "order_id": "ORD-001",
                "amount_paise": "10000",
                "currency": "INR",
                "status": "SUCCESS",
                "payment_method": "UPI",
                "event_timestamp": ts.isoformat(),
            },
        ),
        (
            11,
            {
                "transaction_id": "TXN-001",
                "order_id": "ORD-001",
                "amount_paise": "15000",
                "currency": "INR",
                "status": "SUCCESS",
                "payment_method": "UPI",
                "event_timestamp": ts.isoformat(),
            },
        ),
        (
            12,
            {
                "transaction_id": "TXN-002",
                "order_id": "ORD-002",
                "amount_paise": "20000",
                "currency": "INR",
                "status": "SUCCESS",
                "payment_method": "CARD",
                "event_timestamp": ts.isoformat(),
            },
        ),
        # Invalid row should be ignored by dedup loader (handled by M4 quarantine)
        (13, {"transaction_id": "TXN-BAD", "amount_paise": "-5"}),
    ]

    fake_engine = _FakeEngine(raw_rows=raw_rows, existing_rows=[existing_row])
    summary = deduplicate_and_load_payments(fake_engine, run_id=5)  # type: ignore[arg-type]

    assert summary == DedupResult(
        run_id=5,
        inserted_count=1,
        duplicate_skipped_count=1,
        conflict_count=1,
    )

    payment_inserts = [p for sql, p in fake_engine.executed if "INSERT INTO payments" in sql]
    assert len(payment_inserts) == 1
    assert [row["transaction_id"] for row in payment_inserts[0]] == ["TXN-002"]

    conflict_inserts = [
        p for sql, p in fake_engine.executed if "INSERT INTO duplicate_conflicts" in sql
    ]
    assert len(conflict_inserts) == 1
    assert conflict_inserts[0][0]["transaction_id"] == "TXN-001"
    assert conflict_inserts[0][0]["differing_fields"] == ["amount_paise"]
    assert json.loads(conflict_inserts[0][0]["existing_payload"])["amount_paise"] == 10_000
    assert json.loads(conflict_inserts[0][0]["incoming_payload"])["amount_paise"] == 15_000

    rejected_inserts = [
        p for sql, p in fake_engine.executed if "INSERT INTO rejected_records" in sql
    ]
    assert len(rejected_inserts) == 1
    assert "DUPLICATE_CONFLICT" in rejected_inserts[0][0]["reason"]
    assert "amount_paise" in rejected_inserts[0][0]["reason"]


def test_deduplicate_and_load_payments_raises_for_missing_run() -> None:
    fake_engine = _FakeEngine(run_exists=False)
    with pytest.raises(ValueError, match="does not exist"):
        deduplicate_and_load_payments(fake_engine, run_id=404)  # type: ignore[arg-type]


def test_dedup_cli_parse_args() -> None:
    args = parse_args(["--run-id", "9", "--skip-migrations"])
    assert args.run_id == 9
    assert args.skip_migrations is True


def test_migration_003_discovered_in_order() -> None:
    names = [p.name for p in discover_migrations()]
    assert names[:3] == [
        "001_initial_schema.sql",
        "002_pipeline_runs_completed_status.sql",
        "003_dedup_conflicts.sql",
    ]
