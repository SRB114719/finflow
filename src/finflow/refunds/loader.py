from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from sqlalchemy import Engine, bindparam, text

from finflow.contracts import PaymentRecord, RefundRecord
from finflow.refunds.policy import RefundCandidate, evaluate_refund_batch
from finflow.validation.validator import validate_payload


@dataclass(frozen=True)
class RefundLoadResult:
    run_id: int
    inserted_count: int
    duplicate_skipped_count: int
    rejected_count: int


def process_refunds_for_run(engine: Engine, run_id: int) -> RefundLoadResult:
    """Load REFUND rows from raw_records, enforce balance/FK invariants, and persist outcomes."""
    with engine.begin() as conn:
        run_exists = conn.execute(
            text("SELECT 1 FROM pipeline_runs WHERE run_id = :run_id"),
            {"run_id": run_id},
        ).scalar_one_or_none()
        if run_exists is None:
            raise ValueError(f"Pipeline run {run_id} does not exist")

        raw_rows = conn.execute(
            text(
                "SELECT raw_id, payload "
                "FROM raw_records "
                "WHERE run_id = :run_id AND record_type = 'REFUND' "
                "ORDER BY raw_id"
            ),
            {"run_id": run_id},
        ).all()

        candidates: list[RefundCandidate] = []
        rejected_rows_to_insert: list[dict[str, Any]] = []

        for raw_id, payload in raw_rows:
            parsed_payload = json.loads(payload) if isinstance(payload, str) else payload
            record, error = validate_payload("REFUND", parsed_payload)
            if error is None and isinstance(record, RefundRecord):
                candidates.append(RefundCandidate(raw_id=int(raw_id), record=record))
            else:
                safe_payload = (
                    dict(parsed_payload)
                    if isinstance(parsed_payload, Mapping)
                    else {"raw_value": parsed_payload}
                )
                rejected_rows_to_insert.append(
                    {
                        "run_id": run_id,
                        "raw_id": int(raw_id),
                        "reason": error or "Invalid refund payload",
                        "payload": json.dumps(safe_payload),
                    }
                )

        to_insert_params: list[dict[str, Any]] = []
        duplicate_skipped_count = 0

        if candidates:
            unique_txn_ids = sorted({c.record.transaction_id for c in candidates})
            unique_refund_ids = sorted({c.record.refund_id for c in candidates})

            payment_rows = conn.execute(
                text(
                    "SELECT transaction_id, order_id, amount_paise, currency, "
                    "status, payment_method, event_timestamp "
                    "FROM payments "
                    "WHERE transaction_id IN :transaction_ids"
                ).bindparams(bindparam("transaction_ids", expanding=True)),
                {"transaction_ids": unique_txn_ids},
            ).all()

            payments_by_txn: dict[str, PaymentRecord] = {}
            for row in payment_rows:
                payment = PaymentRecord(
                    transaction_id=row[0],
                    order_id=row[1],
                    amount_paise=int(row[2]),
                    currency=row[3],
                    status=row[4],
                    payment_method=row[5],
                    event_timestamp=row[6],
                )
                payments_by_txn[payment.transaction_id] = payment

            existing_refund_rows = conn.execute(
                text(
                    "SELECT refund_id, transaction_id, amount_paise, currency, "
                    "status, event_timestamp "
                    "FROM refunds "
                    "WHERE refund_id IN :refund_ids"
                ).bindparams(bindparam("refund_ids", expanding=True)),
                {"refund_ids": unique_refund_ids},
            ).all()

            existing_refunds_by_id: dict[str, RefundRecord] = {}
            for row in existing_refund_rows:
                existing_refund = RefundRecord(
                    refund_id=row[0],
                    transaction_id=row[1],
                    refund_amount_paise=int(row[2]),
                    currency=row[3],
                    status=row[4],
                    event_timestamp=row[5],
                )
                existing_refunds_by_id[existing_refund.refund_id] = existing_refund

            cumulative_rows = conn.execute(
                text(
                    "SELECT transaction_id, COALESCE(SUM(amount_paise), 0) "
                    "FROM refunds "
                    "WHERE transaction_id IN :transaction_ids AND status <> 'FAILED' "
                    "GROUP BY transaction_id"
                ).bindparams(bindparam("transaction_ids", expanding=True)),
                {"transaction_ids": unique_txn_ids},
            ).all()

            existing_refunded_paise_by_txn: dict[str, int] = {
                str(row[0]): int(row[1]) for row in cumulative_rows
            }

            decisions = evaluate_refund_batch(
                candidates=candidates,
                payments_by_txn=payments_by_txn,
                existing_refunds_by_id=existing_refunds_by_id,
                existing_refunded_paise_by_txn=existing_refunded_paise_by_txn,
            )

            for decision in decisions:
                if decision.action == "INSERT":
                    to_insert_params.append(
                        {
                            "refund_id": decision.record.refund_id,
                            "transaction_id": decision.record.transaction_id,
                            "run_id": run_id,
                            "raw_id": decision.raw_id,
                            "amount_paise": decision.record.refund_amount_paise,
                            "currency": decision.record.currency,
                            "status": decision.record.status,
                            "event_timestamp": decision.record.event_timestamp,
                        }
                    )
                elif decision.action == "DUPLICATE_SKIP":
                    duplicate_skipped_count += 1
                else:
                    rejected_rows_to_insert.append(
                        {
                            "run_id": run_id,
                            "raw_id": decision.raw_id,
                            "reason": decision.reason or "Refund rejected",
                            "payload": json.dumps(decision.record.model_dump(mode="json")),
                        }
                    )

        if to_insert_params:
            conn.execute(
                text(
                    "INSERT INTO refunds ("
                    "refund_id, transaction_id, run_id, raw_id, "
                    "amount_paise, currency, status, event_timestamp"
                    ") VALUES ("
                    ":refund_id, :transaction_id, :run_id, :raw_id, "
                    ":amount_paise, :currency, :status, :event_timestamp"
                    ") ON CONFLICT (refund_id) DO NOTHING"
                ),
                to_insert_params,
            )

        if rejected_rows_to_insert:
            conn.execute(
                text(
                    "INSERT INTO rejected_records ("
                    "run_id, raw_id, record_type, reason, payload"
                    ") VALUES ("
                    ":run_id, :raw_id, 'REFUND', :reason, CAST(:payload AS JSONB)"
                    ")"
                ),
                rejected_rows_to_insert,
            )

    return RefundLoadResult(
        run_id=run_id,
        inserted_count=len(to_insert_params),
        duplicate_skipped_count=duplicate_skipped_count,
        rejected_count=len(rejected_rows_to_insert),
    )
