from __future__ import annotations

from collections.abc import Generator
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Any

import pytest

from finflow.dashboard.app import check_dashboard_connection
from finflow.reporting.formatter import format_paise_inr, format_signed_paise_inr
from finflow.reporting.queries import (
    BalanceSummary,
    ReconciliationSummary,
    fetch_balance_summary,
    fetch_duplicate_conflicts,
    fetch_pipeline_runs,
    fetch_reconciliation_breaks,
    fetch_reconciliation_summary,
    fetch_rejected_records,
)


@pytest.mark.parametrize(
    ("paise", "expected"),
    [
        (0, "₹0.00"),
        (5, "₹0.05"),
        (100, "₹1.00"),
        (10_050, "₹100.50"),
        (100_000, "₹1,000.00"),
        (12_345_678, "₹1,23,456.78"),
        (1_234_567_890, "₹1,23,45,678.90"),
        (-505, "-₹5.05"),
        (-12_345_678, "-₹1,23,456.78"),
    ],
)
def test_format_paise_inr_pure_integer_math(paise: int, expected: str) -> None:
    assert format_paise_inr(paise) == expected


def test_format_paise_inr_options_and_signed() -> None:
    assert format_paise_inr(12_345_678, include_symbol=False) == "1,23,456.78"
    assert format_paise_inr(12_345_678, indian_grouping=False) == "₹123,456.78"
    assert format_signed_paise_inr(2_500) == "+₹25.00"
    assert format_signed_paise_inr(-200) == "-₹2.00"
    assert format_signed_paise_inr(0) == "₹0.00"


@pytest.mark.parametrize("bad_value", [100.0, 100.5, True, False, "100", None])
def test_format_paise_inr_rejects_non_int(bad_value: object) -> None:
    with pytest.raises(TypeError):
        format_paise_inr(bad_value)  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        format_signed_paise_inr(bad_value)  # type: ignore[arg-type]


class _FakeResult:
    def __init__(
        self,
        *,
        rows: list[tuple[Any, ...]] | None = None,
        one_row: tuple[Any, ...] | None = None,
        scalar: Any = None,
    ) -> None:
        self._rows = rows or []
        self._one_row = one_row
        self._scalar = scalar

    def all(self) -> list[tuple[Any, ...]]:
        return self._rows

    def one(self) -> tuple[Any, ...]:
        assert self._one_row is not None
        return self._one_row

    def scalar_one(self) -> Any:
        return self._scalar


class _ReadOnlyFakeConn:
    def __init__(self, ts: datetime, log: list[str]) -> None:
        self._ts = ts
        self._log = log

    def execute(self, statement: Any, params: Any = None) -> _FakeResult:
        sql = str(statement)
        self._log.append(sql)
        assert sql.strip().upper().startswith("SELECT")

        if "FROM pipeline_runs" in sql:
            return _FakeResult(
                rows=[(1, "payments.csv", "COMPLETED", "abc123", self._ts, self._ts)]
            )
        if "FROM payments" in sql:
            return _FakeResult(one_row=(10, 500_000))
        if "FROM refunds" in sql:
            return _FakeResult(one_row=(2, 75_000))
        if "SUM(settled_amount_paise)" in sql:
            return _FakeResult(scalar=420_000)
        if "FROM settlements" in sql:
            return _FakeResult(one_row=(10, 8, 2))
        if "GROUP BY break_type" in sql:
            return _FakeResult(rows=[("AMOUNT_MISMATCH", 2), ("MISSING_PAYMENT", 1)])
        if "FROM reconciliation_breaks" in sql:
            return _FakeResult(
                rows=[
                    (
                        11,
                        1,
                        "STL-1",
                        "TXN-1",
                        "AMOUNT_MISMATCH",
                        10_000,
                        9_500,
                        -500,
                        "under-settled",
                        self._ts,
                    )
                ]
            )
        if "FROM rejected_records" in sql:
            return _FakeResult(
                rows=[(21, 1, 5, "PAYMENT", "amount_paise: > 0", {"amount_paise": "-1"}, self._ts)]
            )
        if "FROM duplicate_conflicts" in sql:
            return _FakeResult(
                rows=[
                    (
                        31,
                        1,
                        6,
                        "TXN-DUP",
                        ["amount_paise"],
                        {"amount_paise": 1000},
                        {"amount_paise": 2000},
                        self._ts,
                    )
                ]
            )
        raise AssertionError(f"Unexpected SQL: {sql}")


class _ReadOnlyFakeEngine:
    def __init__(self) -> None:
        self.ts = datetime(2026, 1, 1, 10, 0, tzinfo=UTC)
        self.queries: list[str] = []

    @contextmanager
    def connect(self) -> Generator[_ReadOnlyFakeConn, None, None]:
        yield _ReadOnlyFakeConn(self.ts, self.queries)


def test_reporting_queries_are_read_only_and_parse_rows() -> None:
    engine = _ReadOnlyFakeEngine()

    runs = fetch_pipeline_runs(engine)  # type: ignore[arg-type]
    assert len(runs) == 1
    assert runs[0].status == "COMPLETED"

    balance = fetch_balance_summary(engine)  # type: ignore[arg-type]
    assert balance == BalanceSummary(
        payment_count=10,
        gross_payments_paise=500_000,
        refund_count=2,
        total_refunds_paise=75_000,
        net_balance_paise=425_000,
        total_settled_paise=420_000,
    )

    recon = fetch_reconciliation_summary(engine)  # type: ignore[arg-type]
    assert recon == ReconciliationSummary(
        total_settlements=10,
        matched_settlements=8,
        break_settlements=2,
        total_breaks=3,
        breaks_by_type={"AMOUNT_MISMATCH": 2, "MISSING_PAYMENT": 1},
    )

    breaks = fetch_reconciliation_breaks(
        engine,  # type: ignore[arg-type]
        run_id=1,
        break_type="AMOUNT_MISMATCH",
    )
    assert len(breaks) == 1
    assert breaks[0].difference_paise == -500

    rejected = fetch_rejected_records(engine, run_id=1, record_type="payment")  # type: ignore[arg-type]
    assert len(rejected) == 1
    assert rejected[0].record_type == "PAYMENT"

    conflicts = fetch_duplicate_conflicts(engine, run_id=1)  # type: ignore[arg-type]
    assert len(conflicts) == 1
    assert conflicts[0].differing_fields == ("amount_paise",)


def test_dashboard_connection_guard_handles_unset_and_unreachable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("DATABASE_URL", raising=False)
    unset = check_dashboard_connection()
    assert unset.connected is False
    assert "DATABASE_URL is not configured" in unset.message

    unreachable = check_dashboard_connection(
        "postgresql+psycopg://invalid:invalid@127.0.0.1:1/nonexistent"
    )
    assert unreachable.connected is False
    assert "unreachable" in unreachable.message.lower()
