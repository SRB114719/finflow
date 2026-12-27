from __future__ import annotations

import json
from dataclasses import dataclass

from sqlalchemy import Engine, text

from finflow.contracts import PaymentRecord
from finflow.validation.validator import RawRecordInput, validate_raw_records


@dataclass(frozen=True)
class QuarantineResult:
    run_id: int
    valid_count: int
    rejected_count: int


def validate_and_quarantine_run(
    engine: Engine,
    run_id: int,
    *,
    load_valid_payments: bool = True,
) -> QuarantineResult:
    """Validate raw_records for a run_id, load valid payments, and quarantine invalid rows."""
    with engine.begin() as conn:
        run_exists = conn.execute(
            text("SELECT 1 FROM pipeline_runs WHERE run_id = :run_id"),
            {"run_id": run_id},
        ).scalar_one_or_none()
        if run_exists is None:
            raise ValueError(f"Pipeline run {run_id} does not exist")

        rows = conn.execute(
            text(
                "SELECT raw_id, record_type, payload "
                "FROM raw_records "
                "WHERE run_id = :run_id "
                "ORDER BY raw_id"
            ),
            {"run_id": run_id},
        ).all()

        raw_inputs: list[RawRecordInput] = []
        for raw_id, record_type, payload in rows:
            parsed_payload = json.loads(payload) if isinstance(payload, str) else payload
            raw_inputs.append(
                RawRecordInput(
                    raw_id=int(raw_id),
                    record_type=str(record_type),
                    payload=parsed_payload,
                )
            )

        batch = validate_raw_records(raw_inputs)

        valid_payment_params = [
            {
                "run_id": run_id,
                "transaction_id": item.record.transaction_id,
                "order_id": item.record.order_id,
                "amount_paise": item.record.amount_paise,
                "currency": item.record.currency,
                "status": item.record.status,
                "payment_method": item.record.payment_method,
                "event_timestamp": item.record.event_timestamp,
            }
            for item in batch.valid_records
            if item.record_type == "PAYMENT" and isinstance(item.record, PaymentRecord)
        ]

        if load_valid_payments and valid_payment_params:
            conn.execute(
                text(
                    "INSERT INTO payments ("
                    "run_id, transaction_id, order_id, amount_paise, "
                    "currency, status, payment_method, event_timestamp"
                    ") VALUES ("
                    ":run_id, :transaction_id, :order_id, :amount_paise, "
                    ":currency, :status, :payment_method, :event_timestamp"
                    ") ON CONFLICT (transaction_id) DO NOTHING"
                ),
                valid_payment_params,
            )

        if batch.rejected_records:
            conn.execute(
                text(
                    "INSERT INTO rejected_records ("
                    "run_id, raw_id, record_type, reason, payload"
                    ") VALUES ("
                    ":run_id, :raw_id, :record_type, :reason, CAST(:payload AS JSONB)"
                    ")"
                ),
                [
                    {
                        "run_id": run_id,
                        "raw_id": rejected.raw_id,
                        "record_type": rejected.record_type,
                        "reason": rejected.reason,
                        "payload": json.dumps(rejected.payload),
                    }
                    for rejected in batch.rejected_records
                ],
            )

    return QuarantineResult(
        run_id=run_id,
        valid_count=len(batch.valid_records),
        rejected_count=len(batch.rejected_records),
    )
