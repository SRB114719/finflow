from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from pydantic import ValidationError

from finflow.contracts import PaymentRecord, RefundRecord, SettlementRecord

ContractRecord = PaymentRecord | RefundRecord | SettlementRecord

RECORD_MODELS: dict[str, type[PaymentRecord] | type[RefundRecord] | type[SettlementRecord]] = {
    "PAYMENT": PaymentRecord,
    "REFUND": RefundRecord,
    "SETTLEMENT": SettlementRecord,
}


@dataclass(frozen=True)
class RawRecordInput:
    raw_id: int
    record_type: str
    payload: Any


@dataclass(frozen=True)
class ValidRecord:
    raw_id: int
    record_type: str
    record: ContractRecord


@dataclass(frozen=True)
class RejectedRecord:
    raw_id: int
    record_type: str
    reason: str
    payload: dict[str, Any]


@dataclass(frozen=True)
class ValidationBatchResult:
    valid_records: list[ValidRecord]
    rejected_records: list[RejectedRecord]


def format_validation_error(exc: ValidationError) -> str:
    """Format Pydantic validation errors into a deterministic, readable reason string."""
    parts: list[str] = []
    for err in exc.errors(include_url=False):
        loc = ".".join(str(segment) for segment in err["loc"]) or "record"
        parts.append(f"{loc}: {err['msg']}")
    return "; ".join(parts)


def validate_payload(
    record_type: str,
    payload: Any,
) -> tuple[ContractRecord | None, str | None]:
    """Validate a single raw JSON payload against its matching contract model."""
    normalized_type = record_type.strip().upper()
    model_cls = RECORD_MODELS.get(normalized_type)
    if model_cls is None:
        return None, f"Unsupported record_type: {record_type!r}"

    if not isinstance(payload, Mapping):
        return None, f"Payload must be a JSON object, got {type(payload).__name__}"

    try:
        validated = model_cls.model_validate(payload)
    except ValidationError as exc:
        return None, format_validation_error(exc)

    return validated, None


def validate_raw_records(
    raw_records: Sequence[RawRecordInput],
) -> ValidationBatchResult:
    """Partition raw records into validated contract models and rejected records."""
    valid_records: list[ValidRecord] = []
    rejected_records: list[RejectedRecord] = []

    for item in raw_records:
        normalized_type = item.record_type.strip().upper()
        record, reason = validate_payload(normalized_type, item.payload)
        if record is not None:
            valid_records.append(
                ValidRecord(
                    raw_id=item.raw_id,
                    record_type=normalized_type,
                    record=record,
                )
            )
        else:
            safe_payload = (
                dict(item.payload)
                if isinstance(item.payload, Mapping)
                else {"raw_value": item.payload}
            )
            rejected_records.append(
                RejectedRecord(
                    raw_id=item.raw_id,
                    record_type=normalized_type,
                    reason=reason or "Unknown validation error",
                    payload=safe_payload,
                )
            )

    return ValidationBatchResult(
        valid_records=valid_records,
        rejected_records=rejected_records,
    )
