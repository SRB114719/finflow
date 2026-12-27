from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from sqlalchemy import Engine, bindparam, text

from finflow.contracts import PaymentRecord, SettlementRecord
from finflow.reconciliation.engine import SettlementCandidate, reconcile_settlement_batch
from finflow.validation.validator import validate_payload


@dataclass(frozen=True)
class ReconciliationResult:
    run_id: int
    inserted_count: int
    matched_count: int
    duplicate_skipped_count: int
    break_count: int
    rejected_count: int


def reconcile_settlements_for_run(
    engine: Engine,
    run_id: int,
    *,
    fee_tolerance_paise: int = 0,
) -> ReconciliationResult:
    """Validate SETTLEMENT raw_records, persist settlements idempotently, and record breaks."""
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
                "WHERE run_id = :run_id AND record_type = 'SETTLEMENT' "
                "ORDER BY raw_id"
            ),
            {"run_id": run_id},
        ).all()

        candidates: list[SettlementCandidate] = []
        rejected_rows: list[dict[str, Any]] = []

        for raw_id, payload in raw_rows:
            parsed_payload = json.loads(payload) if isinstance(payload, str) else payload
            record, error = validate_payload("SETTLEMENT", parsed_payload)
            if error is None and isinstance(record, SettlementRecord):
                candidates.append(SettlementCandidate(raw_id=int(raw_id), record=record))
            else:
                safe_payload = (
                    dict(parsed_payload)
                    if isinstance(parsed_payload, Mapping)
                    else {"raw_value": parsed_payload}
                )
                rejected_rows.append(
                    {
                        "run_id": run_id,
                        "raw_id": int(raw_id),
                        "reason": error or "Invalid settlement payload",
                        "payload": json.dumps(safe_payload),
                    }
                )

        settlement_inserts: list[dict[str, Any]] = []
        break_inserts: list[dict[str, Any]] = []
        matched_count = 0
        duplicate_skipped_count = 0

        if candidates:
            unique_txn_ids = sorted({c.record.transaction_id for c in candidates})
            unique_settlement_ids = sorted({c.record.settlement_id for c in candidates})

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

            refund_rows = conn.execute(
                text(
                    "SELECT transaction_id, COALESCE(SUM(amount_paise), 0) "
                    "FROM refunds "
                    "WHERE transaction_id IN :transaction_ids AND status <> 'FAILED' "
                    "GROUP BY transaction_id"
                ).bindparams(bindparam("transaction_ids", expanding=True)),
                {"transaction_ids": unique_txn_ids},
            ).all()
            refunded_paise_by_txn: dict[str, int] = {
                str(row[0]): int(row[1]) for row in refund_rows
            }

            existing_settlement_rows = conn.execute(
                text(
                    "SELECT settlement_id, transaction_id, settled_amount_paise, "
                    "currency, settled_at "
                    "FROM settlements "
                    "WHERE settlement_id IN :settlement_ids"
                ).bindparams(bindparam("settlement_ids", expanding=True)),
                {"settlement_ids": unique_settlement_ids},
            ).all()

            existing_settlements_by_id: dict[str, SettlementRecord] = {}
            for row in existing_settlement_rows:
                existing = SettlementRecord(
                    settlement_id=row[0],
                    transaction_id=row[1],
                    settled_amount_paise=int(row[2]),
                    currency=row[3],
                    settled_at=row[4],
                )
                existing_settlements_by_id[existing.settlement_id] = existing

            decisions = reconcile_settlement_batch(
                candidates=candidates,
                payments_by_txn=payments_by_txn,
                refunded_paise_by_txn=refunded_paise_by_txn,
                existing_settlements_by_id=existing_settlements_by_id,
                fee_tolerance_paise=fee_tolerance_paise,
            )

            for decision in decisions:
                if decision.action == "DUPLICATE_SKIP":
                    duplicate_skipped_count += 1
                    continue

                if decision.action in ("MATCHED", "BREAK"):
                    if decision.action == "MATCHED":
                        matched_count += 1
                    settlement_inserts.append(
                        {
                            "settlement_id": decision.record.settlement_id,
                            "transaction_id": decision.record.transaction_id,
                            "run_id": run_id,
                            "raw_id": decision.raw_id,
                            "settled_amount_paise": decision.record.settled_amount_paise,
                            "currency": decision.record.currency,
                            "settled_at": decision.record.settled_at,
                            "reconciliation_status": decision.action,
                        }
                    )

                if decision.break_record is not None:
                    brk = decision.break_record
                    break_inserts.append(
                        {
                            "run_id": run_id,
                            "raw_id": brk.raw_id,
                            "settlement_id": brk.settlement_id,
                            "transaction_id": brk.transaction_id,
                            "break_type": brk.break_type,
                            "expected_amount_paise": brk.expected_amount_paise,
                            "actual_amount_paise": brk.actual_amount_paise,
                            "difference_paise": brk.difference_paise,
                            "details": brk.details,
                        }
                    )

                if decision.action == "CONFLICT" and decision.break_record is not None:
                    rejected_rows.append(
                        {
                            "run_id": run_id,
                            "raw_id": decision.raw_id,
                            "reason": decision.break_record.details,
                            "payload": json.dumps(decision.record.model_dump(mode="json")),
                        }
                    )

        if settlement_inserts:
            conn.execute(
                text(
                    "INSERT INTO settlements ("
                    "settlement_id, transaction_id, run_id, raw_id, "
                    "settled_amount_paise, currency, settled_at, reconciliation_status"
                    ") VALUES ("
                    ":settlement_id, :transaction_id, :run_id, :raw_id, "
                    ":settled_amount_paise, :currency, :settled_at, :reconciliation_status"
                    ") ON CONFLICT (settlement_id) DO NOTHING"
                ),
                settlement_inserts,
            )

        if break_inserts:
            conn.execute(
                text(
                    "INSERT INTO reconciliation_breaks ("
                    "run_id, raw_id, settlement_id, transaction_id, break_type, "
                    "expected_amount_paise, actual_amount_paise, difference_paise, details"
                    ") VALUES ("
                    ":run_id, :raw_id, :settlement_id, :transaction_id, :break_type, "
                    ":expected_amount_paise, :actual_amount_paise, :difference_paise, :details"
                    ") ON CONFLICT (run_id, raw_id) WHERE raw_id IS NOT NULL DO NOTHING"
                ),
                break_inserts,
            )

        if rejected_rows:
            conn.execute(
                text(
                    "INSERT INTO rejected_records ("
                    "run_id, raw_id, record_type, reason, payload"
                    ") VALUES ("
                    ":run_id, :raw_id, 'SETTLEMENT', :reason, CAST(:payload AS JSONB)"
                    ")"
                ),
                rejected_rows,
            )

    return ReconciliationResult(
        run_id=run_id,
        inserted_count=len(settlement_inserts),
        matched_count=matched_count,
        duplicate_skipped_count=duplicate_skipped_count,
        break_count=len(break_inserts),
        rejected_count=len(rejected_rows),
    )
