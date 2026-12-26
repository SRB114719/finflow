from __future__ import annotations

import re
from datetime import datetime
from typing import Annotated, Literal

from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, field_validator

PaymentStatus = Literal["SUCCESS", "FAILED", "PENDING"]
PaymentMethod = Literal["UPI", "CARD", "NETBANKING", "WALLET"]
RefundStatus = Literal["INITIATED", "SUCCESS", "FAILED"]

_INT_STRING_RE = re.compile(r"^[+-]?\d+$")


def _validate_integer_paise(value: object) -> int:
    """Enforce integer paise; reject booleans, floats, and decimal strings."""
    if isinstance(value, bool):
        raise ValueError("paise amount must be an integer, not bool")
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        raise ValueError("paise amount must be an integer, not float")
    if isinstance(value, str):
        stripped = value.strip()
        if _INT_STRING_RE.match(stripped):
            return int(stripped)
        raise ValueError(f"paise amount must be an integer string, got {value!r}")
    raise ValueError(f"paise amount must be an integer, got {type(value).__name__}")


PositivePaise = Annotated[int, BeforeValidator(_validate_integer_paise), Field(gt=0)]
NonNegativePaise = Annotated[int, BeforeValidator(_validate_integer_paise), Field(ge=0)]


def _normalize_currency(value: str) -> str:
    code = value.strip().upper()
    if len(code) != 3 or not code.isalpha():
        raise ValueError("currency must be a 3-letter ISO code")
    return code


def _require_timezone_aware(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("timestamp must be timezone-aware")
    return value


class PaymentRecord(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid")

    transaction_id: str = Field(min_length=1)
    order_id: str = Field(min_length=1)
    amount_paise: PositivePaise
    currency: str = Field(min_length=3, max_length=3)
    status: PaymentStatus
    payment_method: PaymentMethod
    event_timestamp: datetime

    @field_validator("currency")
    @classmethod
    def validate_currency(cls, value: str) -> str:
        return _normalize_currency(value)

    @field_validator("event_timestamp")
    @classmethod
    def validate_timestamp(cls, value: datetime) -> datetime:
        return _require_timezone_aware(value)


class RefundRecord(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid")

    refund_id: str = Field(min_length=1)
    transaction_id: str = Field(min_length=1)
    refund_amount_paise: PositivePaise
    currency: str = Field(min_length=3, max_length=3)
    status: RefundStatus
    event_timestamp: datetime

    @field_validator("currency")
    @classmethod
    def validate_currency(cls, value: str) -> str:
        return _normalize_currency(value)

    @field_validator("event_timestamp")
    @classmethod
    def validate_timestamp(cls, value: datetime) -> datetime:
        return _require_timezone_aware(value)


class SettlementRecord(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid")

    settlement_id: str = Field(min_length=1)
    transaction_id: str = Field(min_length=1)
    settled_amount_paise: NonNegativePaise
    currency: str = Field(min_length=3, max_length=3)
    settled_at: datetime

    @field_validator("currency")
    @classmethod
    def validate_currency(cls, value: str) -> str:
        return _normalize_currency(value)

    @field_validator("settled_at")
    @classmethod
    def validate_settled_at(cls, value: datetime) -> datetime:
        return _require_timezone_aware(value)


class InjectedAnomalies(BaseModel):
    model_config = ConfigDict(extra="forbid")

    duplicate_payment_rows: int = Field(ge=0)
    duplicate_transaction_ids: list[str]
    invalid_payment_rows: int = Field(ge=0)
    invalid_payment_row_indices: list[int]
    over_refund_transaction_ids: list[str]
    settlement_mismatch_transaction_ids: list[str]
    missing_settlement_transaction_ids: list[str]
    orphan_settlement_ids: list[str]


class DatasetManifest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    seed: int
    currency: str = Field(min_length=3, max_length=3)
    reference_start_utc: datetime
    files: dict[str, str]
    row_counts: dict[str, int]
    anomalies: InjectedAnomalies

    @field_validator("currency")
    @classmethod
    def validate_currency(cls, value: str) -> str:
        return _normalize_currency(value)

    @field_validator("reference_start_utc")
    @classmethod
    def validate_reference_start(cls, value: datetime) -> datetime:
        return _require_timezone_aware(value)


    @field_validator("currency")
    @classmethod
    def validate_currency(cls, value: str) -> str:
        return _normalize_currency(value)

    @field_validator("settled_at")
    @classmethod
    def validate_settled_at(cls, value: datetime) -> datetime:
        return _require_timezone_aware(value)


class InjectedAnomalies(BaseModel):
    model_config = ConfigDict(extra="forbid")

    duplicate_payment_rows: int = Field(ge=0)
    duplicate_transaction_ids: list[str]
    invalid_payment_rows: int = Field(ge=0)
    invalid_payment_row_indices: list[int]
    over_refund_transaction_ids: list[str]
    settlement_mismatch_transaction_ids: list[str]
    missing_settlement_transaction_ids: list[str]
    orphan_settlement_ids: list[str]


class DatasetManifest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    seed: int
    currency: str = Field(min_length=3, max_length=3)
    reference_start_utc: datetime
    files: dict[str, str]
    row_counts: dict[str, int]
    anomalies: InjectedAnomalies

    @field_validator("currency")
    @classmethod
    def validate_currency(cls, value: str) -> str:
        return _normalize_currency(value)

    @field_validator("reference_start_utc")
    @classmethod
    def validate_reference_start(cls, value: datetime) -> datetime:
        return _require_timezone_aware(value)