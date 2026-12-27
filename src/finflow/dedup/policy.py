from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC
from typing import Literal

from finflow.contracts import PaymentRecord

DedupAction = Literal["INSERT", "DUPLICATE_SKIP", "CONFLICT"]

_COMPARED_FIELDS: tuple[str, ...] = (
    "order_id",
    "amount_paise",
    "currency",
    "status",
    "payment_method",
    "event_timestamp",
)


@dataclass(frozen=True)
class PaymentCandidate:
    raw_id: int | None
    record: PaymentRecord


@dataclass(frozen=True)
class DedupDecision:
    action: DedupAction
    raw_id: int | None
    record: PaymentRecord
    differing_fields: tuple[str, ...] = ()
    existing_record: PaymentRecord | None = None


def compare_payments(existing: PaymentRecord, incoming: PaymentRecord) -> list[str]:
    """Return sorted contract field names that differ between two payments with the same ID."""
    differing: list[str] = []
    for field_name in _COMPARED_FIELDS:
        left = getattr(existing, field_name)
        right = getattr(incoming, field_name)
        if field_name == "event_timestamp":
            if left.astimezone(UTC) != right.astimezone(UTC):
                differing.append(field_name)
        elif left != right:
            differing.append(field_name)
    return sorted(differing)


def classify_payment_batch(
    candidates: Sequence[PaymentCandidate],
    existing_by_txn: Mapping[str, PaymentRecord] | None = None,
) -> list[DedupDecision]:
    """Classify each payment candidate as INSERT, DUPLICATE_SKIP, or CONFLICT.

    Handles both cross-run duplicates (against ``existing_by_txn``) and
    intra-batch duplicates (repeated ``transaction_id`` within ``candidates``).
    """
    seen_by_txn: dict[str, PaymentRecord] = dict(existing_by_txn or {})
    decisions: list[DedupDecision] = []

    for candidate in candidates:
        txn_id = candidate.record.transaction_id
        existing = seen_by_txn.get(txn_id)
        if existing is None:
            seen_by_txn[txn_id] = candidate.record
            decisions.append(
                DedupDecision(
                    action="INSERT",
                    raw_id=candidate.raw_id,
                    record=candidate.record,
                )
            )
            continue

        differing = compare_payments(existing, candidate.record)
        if not differing:
            decisions.append(
                DedupDecision(
                    action="DUPLICATE_SKIP",
                    raw_id=candidate.raw_id,
                    record=candidate.record,
                    existing_record=existing,
                )
            )
        else:
            decisions.append(
                DedupDecision(
                    action="CONFLICT",
                    raw_id=candidate.raw_id,
                    record=candidate.record,
                    differing_fields=tuple(differing),
                    existing_record=existing,
                )
            )

    return decisions
