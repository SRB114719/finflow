from __future__ import annotations

import json
from collections.abc import Generator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta, timezone
from typing import Any

import pytest

from finflow.contracts import PaymentRecord, SettlementRecord
from finflow.database.migrate import discover_migrations
from finflow.reconciliation.cli import parse_args
from finflow.reconciliation.engine import (
    SettlementCandidate,
    compare_settlements,
    compute_expected_net_paise,
    reconcile_settlement_batch,
)
from finflow.reconciliation.loader import ReconciliationResult, reconcile_settlements_for_run


def _make_payment(**overrides: Any) -> PaymentRecord:
    base: dict[str, Any] = {
        "transaction_id": "TXN-1",
        "order_id": "ORD-1",
        "amount_paise": 10_000,
        "currency": "INR",
        "status": "SUCCESS",
        "payment_method": "UPI",
        "event_timestamp": datetime(2026, 1, 1, 10, 0, tzinfo=UTC),
    }
    base.update(overrides)
    return PaymentRecord(**base)


def _make_settlement(**overrides: Any) -> SettlementRecord:
    base: dict[str, Any] = {
        "settlement_id": "STL-1",
        "transaction_id": "TXN-1",
        "settled_amount_paise": 10_000,
        "currency": "INR",
        "settled_at": datetime(2026, 1, 2, 10, 0, tzinfo=UTC),
    }
    base.update(overrides)
    return SettlementRecord(**base)


def test_compare_settlements_utc_equivalence_and_diffs() -> None:
    utc_stl = _make_settlement(settled_at=datetime(2026, 1, 2, 10, 0, tzinfo=UTC))
    ist = timezone(timedelta(hours=5, minutes=30))
    ist_stl = _make_settlement(settled_at=datetime(2026, 1, 2, 15, 30, tzinfo=ist))
    assert compare_settlements(utc_stl, ist_stl) == []

    changed = _make_settlement(settled_amount_paise=9_500, currency="USD")
    assert compare_settlements(utc_stl, changed) == ["currency", "settled_amount_paise"]


def test_compute_expected_net_paise_integer_invariants() -> None:
    assert compute_expected_net_paise(10_000, 3_000) == 7_000
    assert compute_expected_net_paise(10_000, 3_000, 250) == 6_750
    assert compute_expected_net_paise(10_000, 12_000) == 0

    with pytest.raises(TypeError):
        compute_expected_net_paise(100.5, 0)  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        compute_expected_net_paise(True, 0)
    with pytest.raises(ValueError):
        compute_expected_net_paise(0, 0)
    with pytest.raises(ValueError):
        compute_expected_net_paise(10_000, -1)


def test_reconcile_settlement_batch_classifies_all_break_types() -> None:
    payments = {
        "TXN-MATCH": _make_payment(transaction_id="TXN-MATCH", amount_paise=10_000),
        "TXN-FEE": _make_payment(transaction_id="TXN-FEE", amount_paise=10_000),
        "TXN-MISMATCH": _make_payment(transaction_id="TXN-MISMATCH", amount_paise=10_000),
        "TXN-FX": _make_payment(transaction_id="TXN-FX", amount_paise=10_000, currency="INR"),
    }
    existing_stl = _make_settlement(
        settlement_id="STL-EXISTING",
        transaction_id="TXN-MATCH",
        settled_amount_paise=7_000,
    )

    candidates = [
        # 0. Exact duplicate -> DUPLICATE_SKIP
        SettlementCandidate(
            raw_id=1,
            record=_make_settlement(
                settlement_id="STL-EXISTING",
                transaction_id="TXN-MATCH",
                settled_amount_paise=7_000,
            ),
        ),
        # 1. Conflicting duplicate -> CONFLICT + SETTLEMENT_CONFLICT
        SettlementCandidate(
            raw_id=2,
            record=_make_settlement(
                settlement_id="STL-EXISTING",
                transaction_id="TXN-MATCH",
                settled_amount_paise=6_500,
            ),
        ),
        # 2. Exact match after 3_000 refund (10_000 - 3_000 = 7_000) -> MATCHED
        SettlementCandidate(
            raw_id=3,
            record=_make_settlement(
                settlement_id="STL-MATCH",
                transaction_id="TXN-MATCH",
                settled_amount_paise=7_000,
            ),
        ),
        # 3. Orphan settlement -> BREAK + MISSING_PAYMENT
        SettlementCandidate(
            raw_id=4,
            record=_make_settlement(
                settlement_id="STL-ORPHAN",
                transaction_id="TXN-UNKNOWN",
                settled_amount_paise=5_000,
            ),
        ),
        # 4. Currency mismatch -> BREAK + CURRENCY_MISMATCH
        SettlementCandidate(
            raw_id=5,
            record=_make_settlement(
                settlement_id="STL-FX",
                transaction_id="TXN-FX",
                settled_amount_paise=10_000,
                currency="USD",
            ),
        ),
        # 5. Small under-settlement within fee_tolerance_paise=300 -> BREAK + FEE_DISCREPANCY
        SettlementCandidate(
            raw_id=6,
            record=_make_settlement(
                settlement_id="STL-FEE",
                transaction_id="TXN-FEE",
                settled_amount_paise=9_800,
            ),
        ),
        # 6. Over-settlement -> BREAK + AMOUNT_MISMATCH
        SettlementCandidate(
            raw_id=7,
            record=_make_settlement(
                settlement_id="STL-OVER",
                transaction_id="TXN-MISMATCH",
                settled_amount_paise=12_500,
            ),
        ),
    ]

    decisions = reconcile_settlement_batch(
        candidates=candidates,
        payments_by_txn=payments,
        refunded_paise_by_txn={"TXN-MATCH": 3_000},
        existing_settlements_by_id={"STL-EXISTING": existing_stl},
        fee_tolerance_paise=300,
    )

    assert [d.action for d in decisions] == [
        "DUPLICATE_SKIP",
        "CONFLICT",
        "MATCHED",
        "BREAK",
        "BREAK",
        "BREAK",
        "BREAK",
    ]
    assert decisions[1].break_record is not None
    assert decisions[1].break_record.break_type == "SETTLEMENT_CONFLICT"
    assert decisions[3].break_record is not None
    assert decisions[3].break_record.break_type == "MISSING_PAYMENT"
    assert decisions[4].break_record is not None
    assert decisions[4].break_record.break_type == "CURRENCY_MISMATCH"
    assert decisions[5].break_record is not None
    assert decisions[5].break_record.break_type == "FEE_DISCREPANCY"
    assert decisions[5].break_record.difference_paise == -200
    assert decisions[6].break_record is not None
    assert decisions[6].break_record.break_type == "AMOUNT_MISMATCH"
    assert decisions[6].break_record.difference_paise == 2_500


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
        refund_rows: list[tuple[str, int]],
        existing_settlement_rows: list[tuple[Any, ...]],
        log: list[tuple[str, Any]],
    ) -> None:
        self._run_exists = run_exists
        self._raw_rows = raw_rows
        self._payment_rows = payment_rows
        self._refund_rows = refund_rows
        self._existing_settlement_rows = existing_settlement_rows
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
        if "FROM refunds" in sql:
            return _FakeResult(rows=self._refund_rows)
        if "FROM settlements" in sql:
            return _FakeResult(rows=self._existing_settlement_rows)
        return _FakeResult()


class _FakeEngine:
    def __init__(
        self,
        *,
        run_exists: bool = True,
        raw_rows: list[tuple[int, dict[str, Any]]] | None = None,
        payment_rows: list[tuple[Any, ...]] | None = None,
        refund_rows: list[tuple[str, int]] | None = None,
        existing_settlement_rows: list[tuple[Any, ...]] | None = None,
    ) -> None:
        self.run_exists = run_exists
        self.raw_rows = raw_rows or []
        self.payment_rows = payment_rows or []
        self.refund_rows = refund_rows or []
        self.existing_settlement_rows = existing_settlement_rows or []
        self.executed: list[tuple[str, Any]] = []

    @contextmanager
    def begin(self) -> Generator[_FakeConn, None, None]:
        yield _FakeConn(
            run_exists=self.run_exists,
            raw_rows=self.raw_rows,
            payment_rows=self.payment_rows,
            refund_rows=self.refund_rows,
            existing_settlement_rows=self.existing_settlement_rows,
            log=self.executed,
        )


def test_reconcile_settlements_for_run_returns_counts_and_persists_breaks() -> None:
    pay_ts = datetime(2026, 1, 1, 10, 0, tzinfo=UTC)
    stl_ts = datetime(2026, 1, 2, 10, 0, tzinfo=UTC)
    payment_rows = [("TXN-1", "ORD-1", 10_000, "INR", "SUCCESS", "UPI", pay_ts)]
    refund_rows = [("TXN-1", 2_000)]
    existing_settlement_rows = [("STL-DUP", "TXN-1", 8_000, "INR", stl_ts)]

    raw_rows = [
        (
            1,
            {
                "settlement_id": "STL-DUP",
                "transaction_id": "TXN-1",
                "settled_amount_paise": "8000",
                "currency": "INR",
                "settled_at": stl_ts.isoformat(),
            },
        ),
        (
            2,
            {
                "settlement_id": "STL-OK",
                "transaction_id": "TXN-1",
                "settled_amount_paise": "8000",
                "currency": "INR",
                "settled_at": stl_ts.isoformat(),
            },
        ),
        (
            3,
            {
                "settlement_id": "STL-ORPHAN",
                "transaction_id": "TXN-MISSING",
                "settled_amount_paise": "4000",
                "currency": "INR",
                "settled_at": stl_ts.isoformat(),
            },
        ),
        (
            4,
            {
                "settlement_id": "STL-BAD",
                "transaction_id": "TXN-1",
                "settled_amount_paise": "-10",
                "currency": "INR",
                "settled_at": stl_ts.isoformat(),
            },
        ),
    ]

    fake_engine = _FakeEngine(
        raw_rows=raw_rows,
        payment_rows=payment_rows,
        refund_rows=refund_rows,
        existing_settlement_rows=existing_settlement_rows,
    )
    summary = reconcile_settlements_for_run(fake_engine, run_id=30)  # type: ignore[arg-type]

    assert summary == ReconciliationResult(
        run_id=30,
        inserted_count=2,
        matched_count=1,
        duplicate_skipped_count=1,
        break_count=1,
        rejected_count=1,
    )

    stl_inserts = [p for sql, p in fake_engine.executed if "INSERT INTO settlements" in sql]
    assert len(stl_inserts) == 1
    assert [(r["settlement_id"], r["reconciliation_status"]) for r in stl_inserts[0]] == [
        ("STL-OK", "MATCHED"),
        ("STL-ORPHAN", "BREAK"),
    ]

    brk_inserts = [
        p for sql, p in fake_engine.executed if "INSERT INTO reconciliation_breaks" in sql
    ]
    assert len(brk_inserts) == 1
    assert brk_inserts[0][0]["break_type"] == "MISSING_PAYMENT"

    rej_inserts = [p for sql, p in fake_engine.executed if "INSERT INTO rejected_records" in sql]
    assert len(rej_inserts) == 1
    assert json.loads(rej_inserts[0][0]["payload"])["settlement_id"] == "STL-BAD"


def test_reconcile_settlements_for_run_raises_for_missing_run() -> None:
    fake_engine = _FakeEngine(run_exists=False)
    with pytest.raises(ValueError, match="does not exist"):
        reconcile_settlements_for_run(fake_engine, run_id=999)  # type: ignore[arg-type]


def test_reconciliation_cli_parse_args() -> None:
    args = parse_args(["--run-id", "44", "--fee-tolerance-paise", "250"])
    assert args.run_id == 44
    assert args.fee_tolerance_paise == 250
    assert args.skip_migrations is False


def test_migration_005_discovered_in_order() -> None:
    names = [p.name for p in discover_migrations()]
    assert names[:5] == [
        "001_initial_schema.sql",
        "002_pipeline_runs_completed_status.sql",
        "003_dedup_conflicts.sql",
        "004_refunds_reversals.sql",
        "005_settlement_reconciliation.sql",
    ]
