from __future__ import annotations

import json
from dataclasses import dataclass

from sqlalchemy import Engine, bindparam, text

from finflow.contracts import PaymentRecord
from finflow.dedup.policy import PaymentCandidate, classify_payment_batch
from finflow.validation.validator import validate_payload


@dataclass(frozen=True)
class DedupResult:
    run_id: int
    inserted_count: int
    duplicate_skipped_count: int
    conflict_count: int


def deduplicate_and_load_payments(engine: Engine, run_id: int) -> DedupResult:
    """Classify valid PAYMENT raw_records for a run and apply idempotent dedup/conflict loading."""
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
                "WHERE run_id = :run_id AND record_type = 'PAYMENT' "
                "ORDER BY raw_id"
            ),
            {"run_id": run_id},
        ).all()

        candidates: list[PaymentCandidate] = []
        for raw_id, payload in raw_rows:
            parsed_payload = json.loads(payload) if isinstance(payload, str) else payload
            record, error = validate_payload("PAYMENT", parsed_payload)
            if error is None and isinstance(record, PaymentRecord):
                candidates.append(PaymentCandidate(raw_id=int(raw_id), record=record))

        if not candidates:
            return DedupResult(
                run_id=run_id,
                inserted_count=0,
                duplicate_skipped_count=0,
                conflict_count=0,
            )

        unique_txn_ids = sorted({c.record.transaction_id for c in candidates})
        existing_query = text(
            "SELECT transaction_id, order_id, amount_paise, currency, "
            "status, payment_method, event_timestamp "
            "FROM payments "
            "WHERE transaction_id IN :transaction_ids"
        ).bindparams(bindparam("transaction_ids", expanding=True))

        existing_rows = conn.execute(
            existing_query,
            {"transaction_ids": unique_txn_ids},
        ).all()

        existing_by_txn: dict[str, PaymentRecord] = {}
        for row in existing_rows:
            existing_record = PaymentRecord(
                transaction_id=row[0],
                order_id=row[1],
                amount_paise=int(row[2]),
                currency=row[3],
                status=row[4],
                payment_method=row[5],
                event_timestamp=row[6],
            )
            existing_by_txn[existing_record.transaction_id] = existing_record

        decisions = classify_payment_batch(candidates, existing_by_txn=existing_by_txn)

        to_insert = [d for d in decisions if d.action == "INSERT"]
        skipped = [d for d in decisions if d.action == "DUPLICATE_SKIP"]
        conflicts = [d for d in decisions if d.action == "CONFLICT"]

        if to_insert:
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
                [
                    {
                        "run_id": run_id,
                        "transaction_id": d.record.transaction_id,
                        "order_id": d.record.order_id,
                        "amount_paise": d.record.amount_paise,
                        "currency": d.record.currency,
                        "status": d.record.status,
                        "payment_method": d.record.payment_method,
                        "event_timestamp": d.record.event_timestamp,
                    }
                    for d in to_insert
                ],
            )

        if conflicts:
            conn.execute(
                text(
                    "INSERT INTO duplicate_conflicts ("
                    "run_id, raw_id, transaction_id, differing_fields, "
                    "existing_payload, incoming_payload"
                    ") VALUES ("
                    ":run_id, :raw_id, :transaction_id, :differing_fields, "
                    "CAST(:existing_payload AS JSONB), CAST(:incoming_payload AS JSONB)"
                    ") ON CONFLICT (run_id, raw_id) WHERE raw_id IS NOT NULL DO NOTHING"
                ),
                [
                    {
                        "run_id": run_id,
                        "raw_id": d.raw_id,
                        "transaction_id": d.record.transaction_id,
                        "differing_fields": list(d.differing_fields),
                        "existing_payload": json.dumps(
                            d.existing_record.model_dump(mode="json")
                            if d.existing_record is not None
                            else {}
                        ),
                        "incoming_payload": json.dumps(d.record.model_dump(mode="json")),
                    }
                    for d in conflicts
                ],
            )
            conn.execute(
                text(
                    "INSERT INTO rejected_records ("
                    "run_id, raw_id, record_type, reason, payload"
                    ") VALUES ("
                    ":run_id, :raw_id, 'PAYMENT', :reason, CAST(:payload AS JSONB)"
                    ")"
                ),
                [
                    {
                        "run_id": run_id,
                        "raw_id": d.raw_id,
                        "reason": (
                            f"DUPLICATE_CONFLICT: transaction_id={d.record.transaction_id} "
                            f"differs on {', '.join(d.differing_fields)}"
                        ),
                        "payload": json.dumps(d.record.model_dump(mode="json")),
                    }
                    for d in conflicts
                ],
            )

    return DedupResult(
        run_id=run_id,
        inserted_count=len(to_insert),
        duplicate_skipped_count=len(skipped),
        conflict_count=len(conflicts),
    )
