from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any

from sqlalchemy import Engine, text


@dataclass(frozen=True)
class PipelineRunSummary:
    run_id: int
    source_name: str
    status: str
    file_checksum: str | None
    started_at: datetime
    finished_at: datetime | None


@dataclass(frozen=True)
class BalanceSummary:
    payment_count: int
    gross_payments_paise: int
    refund_count: int
    total_refunds_paise: int
    net_balance_paise: int
    total_settled_paise: int


@dataclass(frozen=True)
class ReconciliationSummary:
    total_settlements: int
    matched_settlements: int
    break_settlements: int
    total_breaks: int
    breaks_by_type: dict[str, int]


@dataclass(frozen=True)
class ReconciliationBreakRow:
    break_id: int
    run_id: int
    settlement_id: str
    transaction_id: str
    break_type: str
    expected_amount_paise: int | None
    actual_amount_paise: int
    difference_paise: int | None
    details: str
    detected_at: datetime


@dataclass(frozen=True)
class RejectedRecordRow:
    rejected_id: int
    run_id: int
    raw_id: int | None
    record_type: str
    reason: str
    payload: Any
    rejected_at: datetime


@dataclass(frozen=True)
class DuplicateConflictRow:
    conflict_id: int
    run_id: int
    raw_id: int | None
    transaction_id: str
    differing_fields: tuple[str, ...]
    existing_payload: Any
    incoming_payload: Any
    detected_at: datetime


def fetch_pipeline_runs(engine: Engine, *, limit: int = 50) -> list[PipelineRunSummary]:
    """Fetch recent pipeline runs (read-only)."""
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                "SELECT run_id, source_name, status, file_checksum, started_at, finished_at "
                "FROM pipeline_runs "
                "ORDER BY run_id DESC "
                "LIMIT :limit"
            ),
            {"limit": limit},
        ).all()

    return [
        PipelineRunSummary(
            run_id=int(row[0]),
            source_name=str(row[1]),
            status=str(row[2]),
            file_checksum=str(row[3]) if row[3] is not None else None,
            started_at=row[4],
            finished_at=row[5],
        )
        for row in rows
    ]


def fetch_balance_summary(engine: Engine) -> BalanceSummary:
    """Compute gross payments, non-FAILED refunds, net balance, and settled totals in paise."""
    with engine.connect() as conn:
        pay_row = conn.execute(
            text("SELECT COUNT(*), COALESCE(SUM(amount_paise), 0) FROM payments")
        ).one()
        rfd_row = conn.execute(
            text(
                "SELECT COUNT(*), COALESCE(SUM(amount_paise), 0) "
                "FROM refunds WHERE status <> 'FAILED'"
            )
        ).one()
        stl_total = conn.execute(
            text("SELECT COALESCE(SUM(settled_amount_paise), 0) FROM settlements")
        ).scalar_one()

    payment_count = int(pay_row[0])
    gross_payments_paise = int(pay_row[1])
    refund_count = int(rfd_row[0])
    total_refunds_paise = int(rfd_row[1])
    total_settled_paise = int(stl_total)

    return BalanceSummary(
        payment_count=payment_count,
        gross_payments_paise=gross_payments_paise,
        refund_count=refund_count,
        total_refunds_paise=total_refunds_paise,
        net_balance_paise=gross_payments_paise - total_refunds_paise,
        total_settled_paise=total_settled_paise,
    )


def fetch_reconciliation_summary(engine: Engine) -> ReconciliationSummary:
    """Fetch settlement match/break counts and reconciliation break counts by break_type."""
    with engine.connect() as conn:
        stl_row = conn.execute(
            text(
                "SELECT "
                "COUNT(*), "
                "COALESCE(SUM(CASE WHEN reconciliation_status = 'MATCHED' THEN 1 ELSE 0 END), 0), "
                "COALESCE(SUM(CASE WHEN reconciliation_status = 'BREAK' THEN 1 ELSE 0 END), 0) "
                "FROM settlements"
            )
        ).one()
        break_rows = conn.execute(
            text(
                "SELECT break_type, COUNT(*) "
                "FROM reconciliation_breaks "
                "GROUP BY break_type "
                "ORDER BY break_type"
            )
        ).all()

    breaks_by_type = {str(row[0]): int(row[1]) for row in break_rows}
    return ReconciliationSummary(
        total_settlements=int(stl_row[0]),
        matched_settlements=int(stl_row[1]),
        break_settlements=int(stl_row[2]),
        total_breaks=sum(breaks_by_type.values()),
        breaks_by_type=breaks_by_type,
    )


def fetch_reconciliation_breaks(
    engine: Engine,
    *,
    run_id: int | None = None,
    break_type: str | None = None,
    limit: int = 100,
) -> list[ReconciliationBreakRow]:
    """Fetch reconciliation breaks with optional run_id and break_type filters."""
    clauses: list[str] = []
    params: dict[str, Any] = {"limit": limit}
    if run_id is not None:
        clauses.append("run_id = :run_id")
        params["run_id"] = run_id
    if break_type is not None:
        clauses.append("break_type = :break_type")
        params["break_type"] = break_type

    where_sql = f"WHERE {' AND '.join(clauses)} " if clauses else ""
    query = (
        "SELECT break_id, run_id, settlement_id, transaction_id, break_type, "
        "expected_amount_paise, actual_amount_paise, difference_paise, details, detected_at "
        "FROM reconciliation_breaks "
        f"{where_sql}"
        "ORDER BY break_id DESC "
        "LIMIT :limit"
    )

    with engine.connect() as conn:
        rows = conn.execute(text(query), params).all()

    return [
        ReconciliationBreakRow(
            break_id=int(row[0]),
            run_id=int(row[1]),
            settlement_id=str(row[2]),
            transaction_id=str(row[3]),
            break_type=str(row[4]),
            expected_amount_paise=int(row[5]) if row[5] is not None else None,
            actual_amount_paise=int(row[6]),
            difference_paise=int(row[7]) if row[7] is not None else None,
            details=str(row[8]),
            detected_at=row[9],
        )
        for row in rows
    ]


def fetch_rejected_records(
    engine: Engine,
    *,
    run_id: int | None = None,
    record_type: str | None = None,
    limit: int = 100,
) -> list[RejectedRecordRow]:
    """Fetch quarantined rejected_records with optional run_id and record_type filters."""
    clauses: list[str] = []
    params: dict[str, Any] = {"limit": limit}
    if run_id is not None:
        clauses.append("run_id = :run_id")
        params["run_id"] = run_id
    if record_type is not None:
        clauses.append("record_type = :record_type")
        params["record_type"] = record_type.strip().upper()

    where_sql = f"WHERE {' AND '.join(clauses)} " if clauses else ""
    query = (
        "SELECT rejected_id, run_id, raw_id, record_type, reason, payload, rejected_at "
        "FROM rejected_records "
        f"{where_sql}"
        "ORDER BY rejected_id DESC "
        "LIMIT :limit"
    )

    with engine.connect() as conn:
        rows = conn.execute(text(query), params).all()

    return [
        RejectedRecordRow(
            rejected_id=int(row[0]),
            run_id=int(row[1]),
            raw_id=int(row[2]) if row[2] is not None else None,
            record_type=str(row[3]),
            reason=str(row[4]),
            payload=row[5],
            rejected_at=row[6],
        )
        for row in rows
    ]


def fetch_duplicate_conflicts(
    engine: Engine,
    *,
    run_id: int | None = None,
    limit: int = 100,
) -> list[DuplicateConflictRow]:
    """Fetch duplicate_conflicts rows with optional run_id filter."""
    params: dict[str, Any] = {"limit": limit}
    where_sql = ""
    if run_id is not None:
        where_sql = "WHERE run_id = :run_id "
        params["run_id"] = run_id

    query = (
        "SELECT conflict_id, run_id, raw_id, transaction_id, differing_fields, "
        "existing_payload, incoming_payload, detected_at "
        "FROM duplicate_conflicts "
        f"{where_sql}"
        "ORDER BY conflict_id DESC "
        "LIMIT :limit"
    )

    with engine.connect() as conn:
        rows = conn.execute(text(query), params).all()

    return [
        DuplicateConflictRow(
            conflict_id=int(row[0]),
            run_id=int(row[1]),
            raw_id=int(row[2]) if row[2] is not None else None,
            transaction_id=str(row[3]),
            differing_fields=tuple(str(f) for f in (row[4] or ())),
            existing_payload=row[5],
            incoming_payload=row[6],
            detected_at=row[7],
        )
        for row in rows
    ]
