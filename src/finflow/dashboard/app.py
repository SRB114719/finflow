from __future__ import annotations

from dataclasses import dataclass

from sqlalchemy import Engine

from finflow.config import load_settings
from finflow.database.engine import check_connection, create_db_engine
from finflow.reporting.formatter import format_paise_inr, format_signed_paise_inr
from finflow.reporting.queries import (
    fetch_balance_summary,
    fetch_duplicate_conflicts,
    fetch_pipeline_runs,
    fetch_reconciliation_breaks,
    fetch_reconciliation_summary,
    fetch_rejected_records,
)


@dataclass(frozen=True)
class DashboardConnectionStatus:
    connected: bool
    message: str
    engine: Engine | None = None


def check_dashboard_connection(database_url: str | None = None) -> DashboardConnectionStatus:
    """Validate DATABASE_URL and PostgreSQL connectivity for the read-only dashboard."""
    resolved_url = database_url if database_url is not None else load_settings().database_url
    if not resolved_url:
        return DashboardConnectionStatus(
            connected=False,
            message=(
                "DATABASE_URL is not configured. Copy .env.example to .env, start PostgreSQL "
                "(e.g. `docker compose up -d`), and restart the dashboard."
            ),
        )

    engine = create_db_engine(resolved_url, connect_args={"connect_timeout": 2})
    if not check_connection(engine):
        engine.dispose()
        return DashboardConnectionStatus(
            connected=False,
            message=(
                "PostgreSQL is unreachable at the configured DATABASE_URL. "
                "Verify the database service is running and accepting connections."
            ),
        )

    return DashboardConnectionStatus(
        connected=True,
        message="Connected to PostgreSQL (read-only).",
        engine=engine,
    )


def render_dashboard() -> None:
    """Render the read-only FinFlow Streamlit dashboard."""
    import streamlit as st

    st.set_page_config(page_title="FinFlow — Financial Pipeline Dashboard", layout="wide")
    st.title("FinFlow — Read-Only Operations & Reconciliation Dashboard")
    st.caption("100% synthetic data · Monetary amounts stored and aggregated in integer paise.")

    status = check_dashboard_connection()
    if not status.connected or status.engine is None:
        st.warning(status.message)
        return

    engine = status.engine
    try:
        balance = fetch_balance_summary(engine)
        recon = fetch_reconciliation_summary(engine)
        runs = fetch_pipeline_runs(engine, limit=50)
        breaks = fetch_reconciliation_breaks(engine, limit=100)
        rejected = fetch_rejected_records(engine, limit=100)
        conflicts = fetch_duplicate_conflicts(engine, limit=100)
    finally:
        engine.dispose()

    # KPI Cards
    kpi_cols = st.columns(6)
    kpi_cols[0].metric("Payments", f"{balance.payment_count:,}")
    kpi_cols[1].metric("Gross Payments", format_paise_inr(balance.gross_payments_paise))
    kpi_cols[2].metric("Net Balance", format_paise_inr(balance.net_balance_paise))
    kpi_cols[3].metric("Total Settled", format_paise_inr(balance.total_settled_paise))
    kpi_cols[4].metric(
        "Matched / Breaks",
        f"{recon.matched_settlements:,} / {recon.total_breaks:,}",
    )
    kpi_cols[5].metric("Rejected / Conflicts", f"{len(rejected):,} / {len(conflicts):,}")

    # Break summary by type
    if recon.breaks_by_type:
        st.subheader("Reconciliation Breaks by Type")
        st.dataframe(
            [
                {"break_type": break_type, "count": count}
                for break_type, count in recon.breaks_by_type.items()
            ],
            use_container_width=True,
        )

    tab_runs, tab_breaks, tab_rejected, tab_conflicts = st.tabs(
        [
            f"Pipeline Runs ({len(runs)})",
            f"Reconciliation Breaks ({len(breaks)})",
            f"Rejected Records ({len(rejected)})",
            f"Duplicate Conflicts ({len(conflicts)})",
        ]
    )

    with tab_runs:
        st.dataframe(
            [
                {
                    "run_id": r.run_id,
                    "source_name": r.source_name,
                    "status": r.status,
                    "started_at": r.started_at.isoformat() if r.started_at else "",
                    "finished_at": r.finished_at.isoformat() if r.finished_at else "",
                    "file_checksum": (r.file_checksum or "")[:12],
                }
                for r in runs
            ],
            use_container_width=True,
        )

    with tab_breaks:
        st.dataframe(
            [
                {
                    "break_id": b.break_id,
                    "run_id": b.run_id,
                    "settlement_id": b.settlement_id,
                    "transaction_id": b.transaction_id,
                    "break_type": b.break_type,
                    "expected": (
                        format_paise_inr(b.expected_amount_paise)
                        if b.expected_amount_paise is not None
                        else "—"
                    ),
                    "actual": format_paise_inr(b.actual_amount_paise),
                    "difference": (
                        format_signed_paise_inr(b.difference_paise)
                        if b.difference_paise is not None
                        else "—"
                    ),
                    "details": b.details,
                }
                for b in breaks
            ],
            use_container_width=True,
        )

    with tab_rejected:
        st.dataframe(
            [
                {
                    "rejected_id": row.rejected_id,
                    "run_id": row.run_id,
                    "raw_id": row.raw_id,
                    "record_type": row.record_type,
                    "reason": row.reason,
                    "rejected_at": row.rejected_at.isoformat() if row.rejected_at else "",
                }
                for row in rejected
            ],
            use_container_width=True,
        )

    with tab_conflicts:
        st.dataframe(
            [
                {
                    "conflict_id": c.conflict_id,
                    "run_id": c.run_id,
                    "transaction_id": c.transaction_id,
                    "differing_fields": ", ".join(c.differing_fields),
                    "detected_at": c.detected_at.isoformat() if c.detected_at else "",
                }
                for c in conflicts
            ],
            use_container_width=True,
        )


if __name__ == "__main__":
    render_dashboard()
