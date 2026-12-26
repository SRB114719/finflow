from __future__ import annotations

import csv
import importlib.util
import json
from collections import Counter, defaultdict
from datetime import UTC, datetime
from pathlib import Path
from types import ModuleType

import pytest
from pydantic import ValidationError

from finflow.config import PROJECT_ROOT, load_settings
from finflow.contracts import (
    DatasetManifest,
    PaymentRecord,
    RefundRecord,
    SettlementRecord,
)


def _load_generator_module() -> ModuleType:
    script_path = PROJECT_ROOT / "scripts" / "generate_data.py"
    spec = importlib.util.spec_from_file_location("generate_data", script_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


generator = _load_generator_module()


def _read_csv(path: Path) -> list[dict[str, str]]:
    with path.open("r", encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle))


def test_load_settings_env_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FINFLOW_ENV", "test")
    monkeypatch.setenv("FINFLOW_CURRENCY", "usd")
    monkeypatch.setenv("FINFLOW_DEFAULT_SEED", "99")

    loaded = load_settings()
    assert loaded.env == "test"
    assert loaded.currency == "USD"
    assert loaded.default_seed == 99
    assert loaded.samples_dir == PROJECT_ROOT / "data" / "samples"


@pytest.mark.parametrize("bad_amount", [0, -100, 100.0, 100.5, "100.50", True, False, "abc"])
def test_payment_contract_rejects_non_positive_or_float_paise(bad_amount: object) -> None:
    with pytest.raises(ValidationError):
        PaymentRecord(
            transaction_id="TXN-000001",
            order_id="ORD-000001",
            amount_paise=bad_amount,  # type: ignore[arg-type]
            currency="INR",
            status="SUCCESS",
            payment_method="UPI",
            event_timestamp=datetime(2026, 1, 1, tzinfo=UTC),
        )


def test_contracts_accept_integer_string_paise_and_reject_naive_datetime() -> None:
    payment = PaymentRecord(
        transaction_id="TXN-000001",
        order_id="ORD-000001",
        amount_paise="25000",  # type: ignore[arg-type]
        currency="inr",
        status="SUCCESS",
        payment_method="CARD",
        event_timestamp="2026-01-01T10:00:00+00:00",  # type: ignore[arg-type]
    )
    assert payment.amount_paise == 25_000
    assert payment.currency == "INR"

    settlement = SettlementRecord(
        settlement_id="STL-000001",
        transaction_id="TXN-000001",
        settled_amount_paise=0,
        currency="INR",
        settled_at=datetime(2026, 1, 2, tzinfo=UTC),
    )
    assert settlement.settled_amount_paise == 0

    with pytest.raises(ValidationError):
        PaymentRecord(
            transaction_id="TXN-000002",
            order_id="ORD-000002",
            amount_paise=10_000,
            currency="INR",
            status="SUCCESS",
            payment_method="UPI",
            event_timestamp=datetime(2026, 1, 1, 10, 0, 0),
        )


def test_generate_dataset_is_deterministic(tmp_path: Path) -> None:
    dir_a = tmp_path / "run_a"
    dir_b = tmp_path / "run_b"
    dir_c = tmp_path / "run_c"

    generator.generate_dataset(dir_a, seed=42, num_payments=50)
    generator.generate_dataset(dir_b, seed=42, num_payments=50)
    generator.generate_dataset(dir_c, seed=43, num_payments=50)

    for filename in ("payments.csv", "refunds.csv", "settlements.csv", "manifest.json"):
        assert (dir_a / filename).read_bytes() == (dir_b / filename).read_bytes()

    assert (dir_a / "payments.csv").read_bytes() != (dir_c / "payments.csv").read_bytes()


def test_generate_dataset_manifest_and_anomalies(tmp_path: Path) -> None:
    returned_manifest = generator.generate_dataset(tmp_path, seed=42, num_payments=60)

    manifest_raw = json.loads((tmp_path / "manifest.json").read_text(encoding="utf-8"))
    manifest = DatasetManifest.model_validate(manifest_raw)
    assert manifest == returned_manifest

    payment_rows = _read_csv(tmp_path / "payments.csv")
    refund_rows = _read_csv(tmp_path / "refunds.csv")
    settlement_rows = _read_csv(tmp_path / "settlements.csv")

    assert manifest.row_counts == {
        "payments": len(payment_rows),
        "refunds": len(refund_rows),
        "settlements": len(settlement_rows),
    }

    # Verify invalid payment rows match manifest indices exactly
    invalid_indices: list[int] = []
    valid_payments: list[PaymentRecord] = []
    for idx, row in enumerate(payment_rows):
        try:
            valid_payments.append(PaymentRecord.model_validate(row))
        except ValidationError:
            invalid_indices.append(idx)

    assert invalid_indices == manifest.anomalies.invalid_payment_row_indices
    assert len(invalid_indices) == manifest.anomalies.invalid_payment_rows == 4

    # Verify duplicate payment transaction_ids
    txn_counts = Counter(p.transaction_id for p in valid_payments)
    duplicate_ids = sorted(txn_id for txn_id, count in txn_counts.items() if count > 1)
    assert duplicate_ids == sorted(manifest.anomalies.duplicate_transaction_ids)
    assert len(duplicate_ids) == manifest.anomalies.duplicate_payment_rows == 3

    # All refund and settlement rows must satisfy their schemas
    refunds = [RefundRecord.model_validate(row) for row in refund_rows]
    settlements = [SettlementRecord.model_validate(row) for row in settlement_rows]

    # Deduplicate valid payments by transaction_id
    unique_payments: dict[str, PaymentRecord] = {}
    for payment in valid_payments:
        unique_payments.setdefault(payment.transaction_id, payment)

    # Verify over-refunds
    successful_refunds_by_txn: dict[str, int] = defaultdict(int)
    for refund in refunds:
        if refund.status == "SUCCESS":
            successful_refunds_by_txn[refund.transaction_id] += refund.refund_amount_paise

    actual_over_refunds = sorted(
        txn_id
        for txn_id, refunded_paise in successful_refunds_by_txn.items()
        if refunded_paise > unique_payments[txn_id].amount_paise
    )
    assert actual_over_refunds == sorted(manifest.anomalies.over_refund_transaction_ids)
    assert len(actual_over_refunds) == 2

    # Verify orphan settlements, missing settlements, and settlement amount mismatches
    settlement_by_txn: dict[str, SettlementRecord] = {}
    actual_orphans: list[str] = []
    for settlement in settlements:
        if settlement.transaction_id not in unique_payments:
            actual_orphans.append(settlement.settlement_id)
        else:
            settlement_by_txn[settlement.transaction_id] = settlement

    assert actual_orphans == manifest.anomalies.orphan_settlement_ids

    actual_missing: list[str] = []
    actual_mismatches: list[str] = []
    for txn_id, payment in unique_payments.items():
        if payment.status != "SUCCESS":
            continue
        settlement = settlement_by_txn.get(txn_id)
        if settlement is None:
            actual_missing.append(txn_id)
            continue
        expected_net = max(0, payment.amount_paise - successful_refunds_by_txn[txn_id])
        if settlement.settled_amount_paise != expected_net:
            actual_mismatches.append(txn_id)

    assert sorted(actual_missing) == sorted(manifest.anomalies.missing_settlement_transaction_ids)
    assert sorted(actual_mismatches) == sorted(
        manifest.anomalies.settlement_mismatch_transaction_ids
    )
    assert len(actual_mismatches) == 2


def test_generate_dataset_rejects_too_few_payments(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="at least 20"):
        generator.generate_dataset(tmp_path, seed=42, num_payments=10)
