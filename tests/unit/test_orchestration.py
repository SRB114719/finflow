from __future__ import annotations

import importlib.util
from datetime import timedelta
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest

from finflow.config import PROJECT_ROOT
from finflow.dedup.loader import DedupResult
from finflow.ingestion.raw_loader import IngestionResult
from finflow.orchestration import cli as orch_cli
from finflow.orchestration import runner
from finflow.reconciliation.loader import ReconciliationResult
from finflow.refunds.loader import RefundLoadResult
from finflow.validation.quarantine import QuarantineResult


def _load_dag_module() -> ModuleType:
    dag_path = PROJECT_ROOT / "dags" / "finflow_daily_pipeline.py"
    spec = importlib.util.spec_from_file_location("finflow_daily_pipeline", dag_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_run_pipeline_batch_chains_all_stages_in_order(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    call_order: list[str] = []

    def fake_apply_migrations(engine: Any) -> list[str]:
        call_order.append("apply_migrations")
        return ["001_initial_schema.sql"]

    def fake_ingest_csv_to_raw(
        engine: Any,
        file_path: Path,
        record_type: str,
        *,
        source_name: str | None = None,
    ) -> IngestionResult:
        call_order.append(f"ingest:{record_type}")
        run_ids = {"PAYMENT": 101, "REFUND": 102, "SETTLEMENT": 103}
        return IngestionResult(
            run_id=run_ids[record_type],
            source_name=source_name or file_path.name,
            record_type=record_type,
            file_checksum="abc123",
            rows_loaded=10,
            status="COMPLETED",
        )

    def fake_validate_and_quarantine(
        engine: Any,
        run_id: int,
        *,
        load_valid_payments: bool = True,
    ) -> QuarantineResult:
        assert run_id == 101
        assert load_valid_payments is False
        call_order.append("validate:PAYMENT")
        return QuarantineResult(run_id=run_id, valid_count=8, rejected_count=2)

    def fake_deduplicate(engine: Any, run_id: int) -> DedupResult:
        assert run_id == 101
        call_order.append("dedup:PAYMENT")
        return DedupResult(
            run_id=run_id,
            inserted_count=7,
            duplicate_skipped_count=1,
            conflict_count=0,
        )

    def fake_refunds(engine: Any, run_id: int) -> RefundLoadResult:
        assert run_id == 102
        call_order.append("refunds:REFUND")
        return RefundLoadResult(
            run_id=run_id,
            inserted_count=3,
            duplicate_skipped_count=0,
            rejected_count=1,
        )

    def fake_reconcile(
        engine: Any,
        run_id: int,
        *,
        fee_tolerance_paise: int = 0,
    ) -> ReconciliationResult:
        assert run_id == 103
        assert fee_tolerance_paise == 150
        call_order.append("reconcile:SETTLEMENT")
        return ReconciliationResult(
            run_id=run_id,
            inserted_count=6,
            matched_count=5,
            duplicate_skipped_count=0,
            break_count=1,
            rejected_count=0,
        )

    monkeypatch.setattr(runner, "apply_migrations", fake_apply_migrations)
    monkeypatch.setattr(runner, "ingest_csv_to_raw", fake_ingest_csv_to_raw)
    monkeypatch.setattr(runner, "validate_and_quarantine_run", fake_validate_and_quarantine)
    monkeypatch.setattr(runner, "deduplicate_and_load_payments", fake_deduplicate)
    monkeypatch.setattr(runner, "process_refunds_for_run", fake_refunds)
    monkeypatch.setattr(runner, "reconcile_settlements_for_run", fake_reconcile)

    config = runner.PipelineBatchConfig(
        payments_csv=tmp_path / "payments.csv",
        refunds_csv=tmp_path / "refunds.csv",
        settlements_csv=tmp_path / "settlements.csv",
        source_prefix="unit_batch",
        fee_tolerance_paise=150,
    )

    summary = runner.run_pipeline_batch(engine=object(), config=config)  # type: ignore[arg-type]

    assert call_order == [
        "apply_migrations",
        "ingest:PAYMENT",
        "validate:PAYMENT",
        "dedup:PAYMENT",
        "ingest:REFUND",
        "refunds:REFUND",
        "ingest:SETTLEMENT",
        "reconcile:SETTLEMENT",
    ]
    assert summary.applied_migrations == ("001_initial_schema.sql",)
    assert summary.payments_validation.rejected_count == 2
    assert summary.payments_dedup.inserted_count == 7
    assert summary.refunds_processing.rejected_count == 1
    assert summary.settlements_reconciliation.matched_count == 5
    assert summary.settlements_reconciliation.break_count == 1


def test_orchestration_cli_parse_args_defaults_and_overrides() -> None:
    default_args = orch_cli.parse_args([])
    assert default_args.payments_file.name == "payments.csv"
    assert default_args.refunds_file.name == "refunds.csv"
    assert default_args.settlements_file.name == "settlements.csv"
    assert default_args.skip_migrations is False

    custom_args = orch_cli.parse_args(
        ["--source-prefix", "nightly", "--fee-tolerance-paise", "100", "--skip-migrations"]
    )
    assert custom_args.source_prefix == "nightly"
    assert custom_args.fee_tolerance_paise == 100
    assert custom_args.skip_migrations is True


def test_airflow_dag_module_imports_cleanly_without_airflow() -> None:
    dag_module = _load_dag_module()
    assert dag_module.DAG_ID == "finflow_daily_pipeline"
    assert dag_module.DEFAULT_ARGS["retries"] == 2
    assert dag_module.DEFAULT_ARGS["retry_delay"] == timedelta(minutes=5)
    assert dag_module.TASK_ORDER == (
        "apply_migrations",
        "ingest_payments",
        "validate_payments",
        "deduplicate_payments",
        "ingest_refunds",
        "process_refunds",
        "ingest_settlements",
        "reconcile_settlements",
    )
    if dag_module.DAG is None:
        assert dag_module.dag is None
    else:
        assert dag_module.dag.dag_id == "finflow_daily_pipeline"
