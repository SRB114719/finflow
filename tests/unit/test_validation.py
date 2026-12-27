from __future__ import annotations

import json
from collections.abc import Generator
from contextlib import contextmanager
from typing import Any

import pytest

from finflow.contracts import PaymentRecord, RefundRecord, SettlementRecord
from finflow.validation.cli import parse_args
from finflow.validation.quarantine import QuarantineResult, validate_and_quarantine_run
from finflow.validation.validator import (
    RawRecordInput,
    validate_payload,
    validate_raw_records,
)


def _valid_payment_payload() -> dict[str, Any]:
    return {
        "transaction_id": "TXN-000001",
        "order_id": "ORD-000001",
        "amount_paise": "25000",
        "currency": "inr",
        "status": "SUCCESS",
        "payment_method": "UPI",
        "event_timestamp": "2026-01-01T10:00:00+00:00",
    }


def _valid_refund_payload() -> dict[str, Any]:
    return {
        "refund_id": "RFD-000001",
        "transaction_id": "TXN-000001",
        "refund_amount_paise": "5000",
        "currency": "INR",
        "status": "SUCCESS",
        "event_timestamp": "2026-01-01T11:00:00+00:00",
    }


def _valid_settlement_payload() -> dict[str, Any]:
    return {
        "settlement_id": "STL-000001",
        "transaction_id": "TXN-000001",
        "settled_amount_paise": "20000",
        "currency": "INR",
        "settled_at": "2026-01-02T10:00:00+00:00",
    }


def test_validate_payload_accepts_all_three_contract_types() -> None:
    payment, p_err = validate_payload("payment", _valid_payment_payload())
    assert p_err is None
    assert isinstance(payment, PaymentRecord)
    assert payment.amount_paise == 25_000
    assert payment.currency == "INR"

    refund, r_err = validate_payload("REFUND", _valid_refund_payload())
    assert r_err is None
    assert isinstance(refund, RefundRecord)
    assert refund.refund_amount_paise == 5_000

    settlement, s_err = validate_payload("Settlement", _valid_settlement_payload())
    assert s_err is None
    assert isinstance(settlement, SettlementRecord)
    assert settlement.settled_amount_paise == 20_000


@pytest.mark.parametrize(
    ("overrides", "expected_field"),
    [
        ({"amount_paise": "-5000"}, "amount_paise"),
        ({"amount_paise": "1250.50"}, "amount_paise"),
        ({"status": "CHARGEBACK"}, "status"),
        ({"currency": "IN"}, "currency"),
        ({"order_id": ""}, "order_id"),
        ({"event_timestamp": "2026-01-01T10:00:00"}, "event_timestamp"),
    ],
)
def test_validate_payload_rejects_invalid_payment_with_explicit_reason(
    overrides: dict[str, Any],
    expected_field: str,
) -> None:
    payload = {**_valid_payment_payload(), **overrides}
    record, reason = validate_payload("PAYMENT", payload)
    assert record is None
    assert reason is not None
    assert expected_field in reason


def test_validate_payload_rejects_unknown_type_and_non_object_payload() -> None:
    rec1, reason1 = validate_payload("INVOICE", _valid_payment_payload())
    assert rec1 is None
    assert reason1 is not None and "Unsupported record_type" in reason1

    rec2, reason2 = validate_payload("PAYMENT", ["not", "a", "dict"])
    assert rec2 is None
    assert reason2 is not None and "JSON object" in reason2


def test_validate_raw_records_partitions_valid_and_rejected() -> None:
    raw_items = [
        RawRecordInput(raw_id=1, record_type="PAYMENT", payload=_valid_payment_payload()),
        RawRecordInput(
            raw_id=2,
            record_type="PAYMENT",
            payload={**_valid_payment_payload(), "amount_paise": "12.34"},
        ),
        RawRecordInput(raw_id=3, record_type="REFUND", payload=_valid_refund_payload()),
        RawRecordInput(
            raw_id=4,
            record_type="SETTLEMENT",
            payload={**_valid_settlement_payload(), "settled_amount_paise": "-1"},
        ),
    ]

    result = validate_raw_records(raw_items)
    assert [r.raw_id for r in result.valid_records] == [1, 3]
    assert [r.raw_id for r in result.rejected_records] == [2, 4]
    assert "amount_paise" in result.rejected_records[0].reason
    assert "settled_amount_paise" in result.rejected_records[1].reason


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
        raw_rows: list[tuple[int, str, dict[str, Any]]],
        log: list[tuple[str, Any]],
    ) -> None:
        self._run_exists = run_exists
        self._raw_rows = raw_rows
        self._log = log

    def execute(self, statement: Any, params: Any = None) -> _FakeResult:
        sql = str(statement)
        self._log.append((sql, params))
        if "FROM pipeline_runs" in sql:
            return _FakeResult(scalar=1 if self._run_exists else None)
        if "FROM raw_records" in sql:
            return _FakeResult(rows=self._raw_rows)
        return _FakeResult()


class _FakeEngine:
    def __init__(
        self,
        *,
        run_exists: bool = True,
        raw_rows: list[tuple[int, str, dict[str, Any]]] | None = None,
    ) -> None:
        self.run_exists = run_exists
        self.raw_rows = raw_rows or []
        self.executed: list[tuple[str, Any]] = []

    @contextmanager
    def begin(self) -> Generator[_FakeConn, None, None]:
        yield _FakeConn(
            run_exists=self.run_exists,
            raw_rows=self.raw_rows,
            log=self.executed,
        )


def test_validate_and_quarantine_run_writes_valid_and_rejected() -> None:
    bad_payload = {**_valid_payment_payload(), "transaction_id": "TXN-BAD", "amount_paise": "-10"}
    fake_engine = _FakeEngine(
        run_exists=True,
        raw_rows=[
            (101, "PAYMENT", _valid_payment_payload()),
            (102, "PAYMENT", bad_payload),
        ],
    )

    summary = validate_and_quarantine_run(fake_engine, run_id=7)  # type: ignore[arg-type]
    assert summary == QuarantineResult(run_id=7, valid_count=1, rejected_count=1)

    payment_inserts = [p for sql, p in fake_engine.executed if "INSERT INTO payments" in sql]
    assert len(payment_inserts) == 1
    assert len(payment_inserts[0]) == 1
    assert payment_inserts[0][0]["transaction_id"] == "TXN-000001"
    assert payment_inserts[0][0]["amount_paise"] == 25_000

    rejected_inserts = [
        p for sql, p in fake_engine.executed if "INSERT INTO rejected_records" in sql
    ]
    assert len(rejected_inserts) == 1
    assert len(rejected_inserts[0]) == 1
    assert rejected_inserts[0][0]["run_id"] == 7
    assert rejected_inserts[0][0]["raw_id"] == 102
    assert rejected_inserts[0][0]["record_type"] == "PAYMENT"
    assert "amount_paise" in rejected_inserts[0][0]["reason"]
    assert json.loads(rejected_inserts[0][0]["payload"]) == bad_payload


def test_validate_and_quarantine_run_raises_for_missing_run() -> None:
    fake_engine = _FakeEngine(run_exists=False)
    with pytest.raises(ValueError, match="does not exist"):
        validate_and_quarantine_run(fake_engine, run_id=999)  # type: ignore[arg-type]


def test_validation_cli_parse_args() -> None:
    args = parse_args(["--run-id", "12"])
    assert args.run_id == 12
    assert args.database_url is None
    assert args.skip_migrations is False
