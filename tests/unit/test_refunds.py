from __future__ import annotations

import json
from collections.abc import Generator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta, timezone
from typing import Any

import pytest

from finflow.contracts import PaymentRecord, RefundRecord
from finflow.database.migrate import discover_migrations
from finflow.refunds.cli import parse_args
from finflow.refunds.loader import RefundLoadResult, process_refunds_for_run
from finflow.refunds.policy import (
    RefundCandidate,
    compare_refunds,
    compute_net_balance_paise,
    evaluate_refund_batch,
)


def _make_payment(**overrides: Any) -> PaymentRecord:
    base: dict[str, Any] = {
        "transaction_id": "TXN-000001",
        "order_id": "ORD-000001",
        "amount_paise": 10_000,
        "currency": "INR",
        "status": "SUCCESS",
        "payment_method": "UPI",
        "event_timestamp": datetime(2026, 1, 1, 10, 0, tzinfo=UTC),
    }
    base.update(overrides)
    return PaymentRecord(**base)


def _make_refund(**overrides: Any) -> RefundRecord:
    base: dict[str, Any] = {
        "refund_id": "RFD-000001",
        "transaction_id": "TXN-000001",
        "refund_amount_paise": 4_000,
        "currency": "INR",
        "status": "SUCCESS",
        "event_timestamp": datetime(2026, 1, 1, 11, 0, tzinfo=UTC),
    }
    base.update(overrides)
    return RefundRecord(**base)


def test_compare_refunds_handles_utc_equivalents_and_diffs() -> None:
    utc_refund = _make_refund(event_timestamp=datetime(2026, 1, 1, 11, 0, tzinfo=UTC))
    ist = timezone(timedelta(hours=5, minutes=30))
    ist_refund = _make_refund(event_timestamp=datetime(2026, 1, 1, 16, 30, tzinfo=ist))
    assert compare_refunds(utc_refund, ist_refund) == []

    changed = _make_refund(refund_amount_paise=4_500, status="INITIATED")
    assert compare_refunds(utc_refund, changed) == ["refund_amount_paise", "status"]


def test_compute_net_balance_paise_integer_invariants() -> None:
    refunds = [
        _make_refund(refund_id="R1", refund_amount_paise=3_000, status="SUCCESS"),
        _make_refund(refund_id="R2", refund_amount_paise=2_000, status="INITIATED"),
        _make_refund(refund_id="R3", refund_amount_paise=9_000, status="FAILED"),
    ]
    assert compute_net_balance_paise(10_000, refunds) == 7_000
    assert compute_net_balance_paise(10_000, refunds, include_initiated=True) == 5_000

    with pytest.raises(TypeError):
        compute_net_balance_paise(100.0, refunds)  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        compute_net_balance_paise(True, refunds)
    with pytest.raises(ValueError):
        compute_net_balance_paise(0, refunds)


def test_evaluate_refund_batch_enforces_all_invariants() -> None:
    parent = _make_payment(transaction_id="TXN-1", amount_paise=10_000, currency="INR")
    existing_rfd = _make_refund(
        refund_id="RFD-EXISTING",
        transaction_id="TXN-1",
        refund_amount_paise=3_000,
        status="SUCCESS",
    )

    candidates = [
        # 1. Exact duplicate of existing refund -> DUPLICATE_SKIP
        RefundCandidate(raw_id=1, record=_make_refund(
            refund_id="RFD-EXISTING",
            transaction_id="TXN-1",
            refund_amount_paise=3_000,
            status="SUCCESS",
        )),
        # 2. Conflicting duplicate -> REJECT (REFUND_CONFLICT)
        RefundCandidate(raw_id=2, record=_make_refund(
            refund_id="RFD-EXISTING",
            transaction_id="TXN-1",
            refund_amount_paise=3_500,
            status="SUCCESS",
        )),
        # 3. Orphan refund -> REJECT (ORPHAN_REFUND)
        RefundCandidate(raw_id=3, record=_make_refund(
            refund_id="RFD-ORPHAN",
            transaction_id="TXN-MISSING",
            refund_amount_paise=1_000,
        )),
        # 4. Currency mismatch -> REJECT (CURRENCY_MISMATCH)
        RefundCandidate(raw_id=4, record=_make_refund(
            refund_id="RFD-FX",
            transaction_id="TXN-1",
            refund_amount_paise=1_000,
            currency="USD",
        )),
        # 5. Valid partial refund (3_000 + 5_000 = 8_000 <= 10_000) -> INSERT
        RefundCandidate(raw_id=5, record=_make_refund(
            refund_id="RFD-OK-1",
            transaction_id="TXN-1",
            refund_amount_paise=5_000,
            status="SUCCESS",
        )),
        # 6. FAILED refund does not consume balance cap -> INSERT
        RefundCandidate(raw_id=6, record=_make_refund(
            refund_id="RFD-FAILED",
            transaction_id="TXN-1",
            refund_amount_paise=9_000,
            status="FAILED",
        )),
        # 7. Cumulative over-refund (8_000 + 2_500 = 10_500 > 10_000) -> REJECT (OVER_REFUND)
        RefundCandidate(raw_id=7, record=_make_refund(
            refund_id="RFD-OVER",
            transaction_id="TXN-1",
            refund_amount_paise=2_500,
            status="SUCCESS",
        )),
        # 8. Exact remaining balance (8_000 + 2_000 = 10_000 <= 10_000) -> INSERT
        RefundCandidate(raw_id=8, record=_make_refund(
            refund_id="RFD-OK-2",
            transaction_id="TXN-1",
            refund_amount_paise=2_000,
            status="SUCCESS",
        )),
    ]

    decisions = evaluate_refund_batch(
        candidates=candidates,
        payments_by_txn={"TXN-1": parent},
        existing_refunds_by_id={"RFD-EXISTING": existing_rfd},
        existing_refunded_paise_by_txn={"TXN-1": 3_000},
    )

    assert [d.action for d in decisions] == [
        "DUPLICATE_SKIP",
        "REJECT",
        "REJECT",
        "REJECT",
        "INSERT",
        "INSERT",
        "REJECT",
        "INSERT",
    ]
    assert decisions[1].reason is not None and "REFUND_CONFLICT" in decisions[1].reason
    assert decisions[2].reason is not None and "ORPHAN_REFUND" in decisions[2].reason
    assert decisions[3].reason is not None and "CURRENCY_MISMATCH" in decisions[3].reason
    assert decisions[6].reason is not None and "OVER_REFUND" in decisions[6].reason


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
        payment_rows: list[tuple[Any, ...]],
        existing_refund_rows: list[tuple[Any, ...]],
        cumulative_rows: list[tuple[str, int]],
        log: list[tuple[str, Any]],
    ) -> None:
        self._run_exists = run_exists
        self._raw_rows = raw_rows
        self._payment_rows = payment_rows
        self._existing_refund_rows = existing_refund_rows
        self._cumulative_rows = cumulative_rows
        self._log = log

    def execute(self, statement: Any, params: Any = None) -> _FakeResult:
        sql = str(statement)
        self._log.append((sql, params))
        if "FROM pipeline_runs" in sql:
            return _FakeResult(scalar=1 if self._run_exists else None)
        if "FROM raw_records" in sql:
            return _FakeResult(rows=self._raw_rows)
        if "FROM payments" in sql:
            return _FakeResult(rows=self._payment_rows)
        if "SUM(amount_paise)" in sql:
            return _FakeResult(rows=self._cumulative_rows)
        if "FROM refunds" in sql:
            return _FakeResult(rows=self._existing_refund_rows)
        return _FakeResult()


class _FakeEngine:
    def __init__(
        self,
        *,
        run_exists: bool = True,
        raw_rows: list[tuple[int, dict[str, Any]]] | None = None,
        payment_rows: list[tuple[Any, ...]] | None = None,
        existing_refund_rows: list[tuple[Any, ...]] | None = None,
        cumulative_rows: list[tuple[str, int]] | None = None,
    ) -> None:
        self.run_exists = run_exists
        self.raw_rows = raw_rows or []
        self.payment_rows = payment_rows or []
        self.existing_refund_rows = existing_refund_rows or []
        self.cumulative_rows = cumulative_rows or []
        self.executed: list[tuple[str, Any]] = []

    @contextmanager
    def begin(self) -> Generator[_FakeConn, None, None]:
        yield _FakeConn(
            run_exists=self.run_exists,
            raw_rows=self.raw_rows,
            payment_rows=self.payment_rows,
            existing_refund_rows=self.existing_refund_rows,
            cumulative_rows=self.cumulative_rows,
            log=self.executed,
        )


def test_process_refunds_for_run_returns_counts_and_quarantines() -> None:
    ts = datetime(2026, 1, 1, 10, 0, tzinfo=UTC)
    rfd_ts = datetime(2026, 1, 1, 11, 0, tzinfo=UTC)
    payment_rows = [("TXN-1", "ORD-1", 10_000, "INR", "SUCCESS", "UPI", ts)]
    existing_refund_rows = [("RFD-DUP", "TXN-1", 2_000, "INR", "SUCCESS", rfd_ts)]
    cumulative_rows = [("TXN-1", 2_000)]

    raw_rows = [
        (
            1,
            {
                "refund_id": "RFD-DUP",
                "transaction_id": "TXN-1",
                "refund_amount_paise": "2000",
                "currency": "INR",
                "status": "SUCCESS",
                "event_timestamp": rfd_ts.isoformat(),
            },
        ),
        (
            2,
            {
                "refund_id": "RFD-OK",
                "transaction_id": "TXN-1",
                "refund_amount_paise": "5000",
                "currency": "INR",
                "status": "SUCCESS",
                "event_timestamp": rfd_ts.isoformat(),
            },
        ),
        (
            3,
            {
                "refund_id": "RFD-OVER",
                "transaction_id": "TXN-1",
                "refund_amount_paise": "4000",
                "currency": "INR",
                "status": "SUCCESS",
                "event_timestamp": rfd_ts.isoformat(),
            },
        ),
        (
            4,
            {
                "refund_id": "RFD-BAD-SCHEMA",
                "transaction_id": "TXN-1",
                "refund_amount_paise": "-50",
                "currency": "INR",
                "status": "SUCCESS",
                "event_timestamp": rfd_ts.isoformat(),
            },
        ),
    ]

    fake_engine = _FakeEngine(
        raw_rows=raw_rows,
        payment_rows=payment_rows,
        existing_refund_rows=existing_refund_rows,
        cumulative_rows=cumulative_rows,
    )
    summary = process_refunds_for_run(fake_engine, run_id=15)  # type: ignore[arg-type]

    assert summary == RefundLoadResult(
        run_id=15,
        inserted_count=1,
        duplicate_skipped_count=1,
        rejected_count=2,
    )

    refund_inserts = [p for sql, p in fake_engine.executed if "INSERT INTO refunds" in sql]
    assert len(refund_inserts) == 1
    assert [row["refund_id"] for row in refund_inserts[0]] == ["RFD-OK"]
    assert refund_inserts[0][0]["amount_paise"] == 5_000

    rejected_inserts = [
        p for sql, p in fake_engine.executed if "INSERT INTO rejected_records" in sql
    ]
    assert len(rejected_inserts) == 1
    assert len(rejected_inserts[0]) == 2
    reasons = [row["reason"] for row in rejected_inserts[0]]
    assert any("OVER_REFUND" in r for r in reasons)
    assert any("refund_amount_paise" in r for r in reasons)
    assert json.loads(rejected_inserts[0][0]["payload"])["refund_id"] == "RFD-BAD-SCHEMA"


def test_process_refunds_for_run_raises_for_missing_run() -> None:
    fake_engine = _FakeEngine(run_exists=False)
    with pytest.raises(ValueError, match="does not exist"):
        process_refunds_for_run(fake_engine, run_id=999)  # type: ignore[arg-type]


def test_refunds_cli_parse_args() -> None:
    args = parse_args(["--run-id", "21"])
    assert args.run_id == 21
    assert args.skip_migrations is False


def test_migration_004_discovered_in_order() -> None:
    names = [p.name for p in discover_migrations()]
    assert names[:4] == [
        "001_initial_schema.sql",
        "002_pipeline_runs_completed_status.sql",
        "003_dedup_conflicts.sql",
        "004_refunds_reversals.sql",
    ]
