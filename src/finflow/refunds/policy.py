from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC
from typing import Literal

from finflow.contracts import PaymentRecord, RefundRecord

RefundAction = Literal["INSERT", "DUPLICATE_SKIP", "REJECT"]

_COMPARED_REFUND_FIELDS: tuple[str, ...] = (
    "transaction_id",
    "refund_amount_paise",
    "currency",
    "status",
    "event_timestamp",
)


@dataclass(frozen=True)
class RefundCandidate:
    raw_id: int | None
    record: RefundRecord


@dataclass(frozen=True)
class RefundDecision:
    action: RefundAction
    raw_id: int | None
    record: RefundRecord
    reason: str | None = None
    existing_record: RefundRecord | None = None


def compare_refunds(existing: RefundRecord, incoming: RefundRecord) -> list[str]:
    """Return sorted contract field names that differ between two refunds with the same ID."""
    differing: list[str] = []
    for field_name in _COMPARED_REFUND_FIELDS:
        left = getattr(existing, field_name)
        right = getattr(incoming, field_name)
        if field_name == "event_timestamp":
            if left.astimezone(UTC) != right.astimezone(UTC):
                differing.append(field_name)
        elif left != right:
            differing.append(field_name)
    return sorted(differing)


def compute_net_balance_paise(
    payment_amount_paise: int,
    refunds: Sequence[RefundRecord],
    *,
    include_initiated: bool = False,
) -> int:
    """Compute remaining integer-paise balance after refunds (never using floats)."""
    if isinstance(payment_amount_paise, bool) or not isinstance(payment_amount_paise, int):
        raise TypeError("payment_amount_paise must be an int")
    if payment_amount_paise <= 0:
        raise ValueError("payment_amount_paise must be positive")

    counted_statuses = {"SUCCESS", "INITIATED"} if include_initiated else {"SUCCESS"}
    refunded_paise = sum(
        refund.refund_amount_paise for refund in refunds if refund.status in counted_statuses
    )
    return payment_amount_paise - refunded_paise


def evaluate_refund_batch(
    candidates: Sequence[RefundCandidate],
    payments_by_txn: Mapping[str, PaymentRecord],
    existing_refunds_by_id: Mapping[str, RefundRecord] | None = None,
    existing_refunded_paise_by_txn: Mapping[str, int] | None = None,
) -> list[RefundDecision]:
    """Evaluate refund candidates against parent payment, currency, cap, and dedup invariants."""
    seen_refunds: dict[str, RefundRecord] = dict(existing_refunds_by_id or {})
    running_refunded: dict[str, int] = defaultdict(int, existing_refunded_paise_by_txn or {})
    decisions: list[RefundDecision] = []

    for candidate in candidates:
        refund = candidate.record
        existing = seen_refunds.get(refund.refund_id)
        if existing is not None:
            differing = compare_refunds(existing, refund)
            if not differing:
                decisions.append(
                    RefundDecision(
                        action="DUPLICATE_SKIP",
                        raw_id=candidate.raw_id,
                        record=refund,
                        existing_record=existing,
                    )
                )
            else:
                decisions.append(
                    RefundDecision(
                        action="REJECT",
                        raw_id=candidate.raw_id,
                        record=refund,
                        reason=(
                            f"REFUND_CONFLICT: refund_id={refund.refund_id} "
                            f"differs on {', '.join(differing)}"
                        ),
                        existing_record=existing,
                    )
                )
            continue

        parent = payments_by_txn.get(refund.transaction_id)
        if parent is None:
            decisions.append(
                RefundDecision(
                    action="REJECT",
                    raw_id=candidate.raw_id,
                    record=refund,
                    reason=(
                        f"ORPHAN_REFUND: parent payment "
                        f"transaction_id={refund.transaction_id} not found"
                    ),
                )
            )
            continue

        if refund.currency != parent.currency:
            decisions.append(
                RefundDecision(
                    action="REJECT",
                    raw_id=candidate.raw_id,
                    record=refund,
                    reason=(
                        f"CURRENCY_MISMATCH: refund currency {refund.currency} "
                        f"does not match payment currency {parent.currency}"
                    ),
                )
            )
            continue

        if refund.status != "FAILED":
            projected_total = running_refunded[refund.transaction_id] + refund.refund_amount_paise
            if projected_total > parent.amount_paise:
                decisions.append(
                    RefundDecision(
                        action="REJECT",
                        raw_id=candidate.raw_id,
                        record=refund,
                        reason=(
                            f"OVER_REFUND: cumulative refunds ({projected_total} paise) "
                            f"exceed payment amount ({parent.amount_paise} paise) "
                            f"for transaction_id={refund.transaction_id}"
                        ),
                    )
                )
                continue
            running_refunded[refund.transaction_id] = projected_total

        seen_refunds[refund.refund_id] = refund
        decisions.append(
            RefundDecision(
                action="INSERT",
                raw_id=candidate.raw_id,
                record=refund,
            )
        )

    return decisions
