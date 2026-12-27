from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from finflow.config import load_settings
from finflow.database.engine import create_db_engine
from finflow.database.migrate import apply_migrations
from finflow.dedup.loader import deduplicate_and_load_payments
from finflow.ingestion.raw_loader import ingest_csv_to_raw
from finflow.reconciliation.loader import reconcile_settlements_for_run
from finflow.refunds.loader import process_refunds_for_run
from finflow.validation.quarantine import validate_and_quarantine_run

try:
    from airflow import DAG
    from airflow.operators.python import PythonOperator
except ImportError:  # pragma: no cover - optional dependency
    DAG = None  # type: ignore[assignment]
    PythonOperator = None  # type: ignore[assignment]

DAG_ID = "finflow_daily_pipeline"
DEFAULT_ARGS: dict[str, Any] = {
    "owner": "finflow",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}
TASK_ORDER: tuple[str, ...] = (
    "apply_migrations",
    "ingest_payments",
    "validate_payments",
    "deduplicate_payments",
    "ingest_refunds",
    "process_refunds",
    "ingest_settlements",
    "reconcile_settlements",
)


def _sample_path(filename: str) -> Path:
    return load_settings().samples_dir / filename


def task_apply_migrations() -> list[str]:
    engine = create_db_engine()
    try:
        return apply_migrations(engine)
    finally:
        engine.dispose()


def task_ingest_csv(filename: str, record_type: str, source_name: str) -> int:
    engine = create_db_engine()
    try:
        result = ingest_csv_to_raw(
            engine=engine,
            file_path=_sample_path(filename),
            record_type=record_type,
            source_name=source_name,
        )
        return result.run_id
    finally:
        engine.dispose()


def task_validate_payments(**context: Any) -> dict[str, int]:
    run_id = int(context["ti"].xcom_pull(task_ids="ingest_payments"))
    engine = create_db_engine()
    try:
        result = validate_and_quarantine_run(
            engine=engine,
            run_id=run_id,
            load_valid_payments=False,
        )
        return {
            "run_id": result.run_id,
            "valid": result.valid_count,
            "rejected": result.rejected_count,
        }
    finally:
        engine.dispose()


def task_deduplicate_payments(**context: Any) -> dict[str, int]:
    run_id = int(context["ti"].xcom_pull(task_ids="ingest_payments"))
    engine = create_db_engine()
    try:
        result = deduplicate_and_load_payments(engine=engine, run_id=run_id)
        return {
            "run_id": result.run_id,
            "inserted": result.inserted_count,
            "duplicate_skipped": result.duplicate_skipped_count,
            "conflicts": result.conflict_count,
        }
    finally:
        engine.dispose()


def task_process_refunds(**context: Any) -> dict[str, int]:
    run_id = int(context["ti"].xcom_pull(task_ids="ingest_refunds"))
    engine = create_db_engine()
    try:
        result = process_refunds_for_run(engine=engine, run_id=run_id)
        return {
            "run_id": result.run_id,
            "inserted": result.inserted_count,
            "duplicate_skipped": result.duplicate_skipped_count,
            "rejected": result.rejected_count,
        }
    finally:
        engine.dispose()


def task_reconcile_settlements(**context: Any) -> dict[str, int]:
    run_id = int(context["ti"].xcom_pull(task_ids="ingest_settlements"))
    engine = create_db_engine()
    try:
        result = reconcile_settlements_for_run(engine=engine, run_id=run_id)
        return {
            "run_id": result.run_id,
            "inserted": result.inserted_count,
            "matched": result.matched_count,
            "breaks": result.break_count,
            "rejected": result.rejected_count,
        }
    finally:
        engine.dispose()


def build_dag() -> Any:
    """Build the Airflow DAG when apache-airflow is installed; otherwise return None."""
    if DAG is None or PythonOperator is None:
        return None

    with DAG(
        dag_id=DAG_ID,
        description=(
            "Daily FinFlow synthetic payment, refund, and settlement reconciliation pipeline"
        ),
        default_args=DEFAULT_ARGS,
        start_date=datetime(2026, 1, 1, tzinfo=UTC),
        schedule="@daily",
        catchup=False,
        tags=["finflow", "payments", "reconciliation"],
    ) as dag:
        t_migrate = PythonOperator(
            task_id="apply_migrations",
            python_callable=task_apply_migrations,
        )
        t_ingest_payments = PythonOperator(
            task_id="ingest_payments",
            python_callable=task_ingest_csv,
            op_kwargs={
                "filename": "payments.csv",
                "record_type": "PAYMENT",
                "source_name": "airflow:payments",
            },
        )
        t_validate_payments = PythonOperator(
            task_id="validate_payments",
            python_callable=task_validate_payments,
        )
        t_dedup_payments = PythonOperator(
            task_id="deduplicate_payments",
            python_callable=task_deduplicate_payments,
        )
        t_ingest_refunds = PythonOperator(
            task_id="ingest_refunds",
            python_callable=task_ingest_csv,
            op_kwargs={
                "filename": "refunds.csv",
                "record_type": "REFUND",
                "source_name": "airflow:refunds",
            },
        )
        t_process_refunds = PythonOperator(
            task_id="process_refunds",
            python_callable=task_process_refunds,
        )
        t_ingest_settlements = PythonOperator(
            task_id="ingest_settlements",
            python_callable=task_ingest_csv,
            op_kwargs={
                "filename": "settlements.csv",
                "record_type": "SETTLEMENT",
                "source_name": "airflow:settlements",
            },
        )
        t_reconcile_settlements = PythonOperator(
            task_id="reconcile_settlements",
            python_callable=task_reconcile_settlements,
        )

        (
            t_migrate
            >> t_ingest_payments
            >> t_validate_payments
            >> t_dedup_payments
            >> t_ingest_refunds
            >> t_process_refunds
            >> t_ingest_settlements
            >> t_reconcile_settlements
        )

    return dag


dag = build_dag()
