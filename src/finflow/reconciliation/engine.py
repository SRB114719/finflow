from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC
from typing import Literal

from finflow.contracts import PaymentRecord, SettlementRecord

BreakType = Literal[
    "MISSING_PAYMENT",
    "AMOUNT_MISMATCH",
    "CURRENCY_MISMATCH",
    "FEE_DISCREPANCY",
    "SETTLEMENT_CONFLICT",
]
SettlementAction = Literal["MATCHED", "BREAK", "DUPLICATE_SKIP", "CONFLICT"]

_COMPARED_SETTLEMENT_FIELDS: tuple[str, ...] = (
    "transaction_id",
    "settled_amount_paise",
    "currency",
    "settled_at",
)


@dataclass(frozen=True)
class SettlementCandidate:
    raw_id: int | None
    record: SettlementRecord


@dataclass(frozen=True)
class ReconciliationBreak:
    raw_id: int | None
    settlement_id: str
    transaction_id: str
    break_type: BreakType
    expected_amount_paise: int | None
    actual_amount_paise: int
    difference_paise: int | None
    details: str


@dataclass(frozen=True)
class SettlementDecision:
    action: SettlementAction
    raw_id: int | None
    record: SettlementRecord
    break_record: ReconciliationBreak | None = None
    existing_record: SettlementRecord | None = None


def compare_settlements(existing: SettlementRecord, incoming: SettlementRecord) -> list[str]:
    """Return sorted contract field names that differ between two settlements with the same ID."""
    differing: list[str] = []
    for field_name in _COMPARED_SETTLEMENT_FIELDS:
        left = getattr(existing, field_name)
        right = getattr(incoming, field_name)
        if field_name == "settled_at":
            if left.astimezone(UTC) != right.astimezone(UTC):
                differing.append(field_name)
        elif left != right:
            differing.append(field_name)
    return sorted(differing)


def compute_expected_net_paise(
    payment_amount_paise: int,
    refunded_paise: int = 0,
    fee_paise: int = 0,
) -> int:
    """Compute expected net settlement amount in integer paise (never floats)."""
    for name, val in (
        ("payment_amount_paise", payment_amount_paise),
        ("refunded_paise", refunded_paise),
        ("fee_paise", fee_paise),
    ):
        if isinstance(val, bool) or not isinstance(val, int):
            raise TypeError(f"{name} must be an int")
    if payment_amount_paise <= 0:
        raise ValueError("payment_amount_paise must be positive")
    if refunded_paise < 0 or fee_paise < 0:
        raise ValueError("refunded_paise and fee_paise must be non-negative")

    return max(0, payment_amount_paise - refunded_paise - fee_paise)


def reconcile_settlement_batch(
    candidates: Sequence[SettlementCandidate],
    payments_by_txn: Mapping[str, PaymentRecord],
    refunded_paise_by_txn: Mapping[str, int] | None = None,
    existing_settlements_by_id: Mapping[str, SettlementRecord] | None = None,
    *,
    expected_fee_paise_by_txn: Mapping[str, int] | None = None,
    fee_tolerance_paise: int = 0,
) -> list[SettlementDecision]:
    """Reconcile settlement candidates against payments and non-FAILED refunds in integer paise."""
    if isinstance(fee_tolerance_paise, bool) or not isinstance(fee_tolerance_paise, int):
        raise TypeError("fee_tolerance_paise must be an int")
    if fee_tolerance_paise < 0:
        raise ValueError("fee_tolerance_paise must be non-negative")

    seen_settlements: dict[str, SettlementRecord] = dict(existing_settlements_by_id or {})
    refunds_map = refunded_paise_by_txn or {}
    fees_map = expected_fee_paise_by_txn or {}
    decisions: list[SettlementDecision] = []

    for candidate in candidates:
        settlement = candidate.record
        existing = seen_settlements.get(settlement.settlement_id)
        if existing is not None:
            differing = compare_settlements(existing, settlement)
            if not differing:
                decisions.append(
                    SettlementDecision(
                        action="DUPLICATE_SKIP",
                        raw_id=candidate.raw_id,
                        record=settlement,
                        existing_record=existing,
                    )
                )
            else:
                diff_paise = settlement.settled_amount_paise - existing.settled_amount_paise
                decisions.append(
                    SettlementDecision(
                        action="CONFLICT",
                        raw_id=candidate.raw_id,
                        record=settlement,
                        existing_record=existing,
                        break_record=ReconciliationBreak(
                            raw_id=candidate.raw_id,
                            settlement_id=settlement.settlement_id,
                            transaction_id=settlement.transaction_id,
                            break_type="SETTLEMENT_CONFLICT",
                            expected_amount_paise=existing.settled_amount_paise,
                            actual_amount_paise=settlement.settled_amount_paise,
                            difference_paise=diff_paise,
                            details=(
                                f"SETTLEMENT_CONFLICT: settlement_id={settlement.settlement_id} "
                                f"differs on {', '.join(differing)}"
                            ),
                        ),
                    )
                )
            continue

        seen_settlements[settlement.settlement_id] = settlement
        parent = payments_by_txn.get(settlement.transaction_id)
        if parent is None:
            decisions.append(
                SettlementDecision(
                    action="BREAK",
                    raw_id=candidate.raw_id,
                    record=settlement,
                    break_record=ReconciliationBreak(
                        raw_id=candidate.raw_id,
                        settlement_id=settlement.settlement_id,
                        transaction_id=settlement.transaction_id,
                        break_type="MISSING_PAYMENT",
                        expected_amount_paise=None,
                        actual_amount_paise=settlement.settled_amount_paise,
                        difference_paise=None,
                        details=(
                            f"MISSING_PAYMENT: no payment found for "
                            f"transaction_id={settlement.transaction_id}"
                        ),
                    ),
                )
            )
            continue

        refunded_paise = int(refunds_map.get(settlement.transaction_id, 0))
        expected_fee = int(fees_map.get(settlement.transaction_id, 0))
        expected_before_fee = compute_expected_net_paise(parent.amount_paise, refunded_paise, 0)
        expected_after_fee = compute_expected_net_paise(
            parent.amount_paise,
            refunded_paise,
            expected_fee,
        )

        if settlement.currency != parent.currency:
            decisions.append(
                SettlementDecision(
                    action="BREAK",
                    raw_id=candidate.raw_id,
                    record=settlement,
                    break_record=ReconciliationBreak(
                        raw_id=candidate.raw_id,
                        settlement_id=settlement.settlement_id,
                        transaction_id=settlement.transaction_id,
                        break_type="CURRENCY_MISMATCH",
                        expected_amount_paise=expected_after_fee,
                        actual_amount_paise=settlement.settled_amount_paise,
                        difference_paise=settlement.settled_amount_paise - expected_after_fee,
                        details=(
                            f"CURRENCY_MISMATCH: settlement currency {settlement.currency} "
                            f"does not match payment currency {parent.currency}"
                        ),
                    ),
                )
            )
            continue

        difference = settlement.settled_amount_paise - expected_after_fee
        if difference == 0:
            decisions.append(
                SettlementDecision(
                    action="MATCHED",
                    raw_id=candidate.raw_id,
                    record=settlement,
                )
            )
            continue

        is_fee_discrepancy = (
            expected_fee > 0 and settlement.settled_amount_paise <= expected_before_fee
        ) or (
            fee_tolerance_paise > 0
            and 0 < (expected_after_fee - settlement.settled_amount_paise) <= fee_tolerance_paise
        )
        break_type: BreakType = "FEE_DISCREPANCY" if is_fee_discrepancy else "AMOUNT_MISMATCH"
        decisions.append(
            SettlementDecision(
                action="BREAK",
                raw_id=candidate.raw_id,
                record=settlement,
                break_record=ReconciliationBreak(
                    raw_id=candidate.raw_id,
                    settlement_id=settlement.settlement_id,
                    transaction_id=settlement.transaction_id,
                    break_type=break_type,
                    expected_amount_paise=expected_after_fee,
                    actual_amount_paise=settlement.settled_amount_paise,
                    difference_paise=difference,
                    details=(
                        f"{break_type}: expected {expected_after_fee} paise "
                        f"but settled {settlement.settled_amount_paise} paise "
                        f"(difference {difference:+d} paise)"
                    ),
                ),
            )
        )

    return decisions
