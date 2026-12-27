from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from sqlalchemy import Engine

from finflow.config import load_settings
from finflow.database.migrate import apply_migrations
from finflow.dedup.loader import DedupResult, deduplicate_and_load_payments
from finflow.ingestion.raw_loader import IngestionResult, ingest_csv_to_raw
from finflow.reconciliation.loader import ReconciliationResult, reconcile_settlements_for_run
from finflow.refunds.loader import RefundLoadResult, process_refunds_for_run
from finflow.validation.quarantine import QuarantineResult, validate_and_quarantine_run


@dataclass(frozen=True)
class PipelineBatchConfig:
    payments_csv: Path
    refunds_csv: Path
    settlements_csv: Path
    source_prefix: str = "finflow_batch"
    fee_tolerance_paise: int = 0
    apply_migrations_first: bool = True

    @classmethod
    def from_samples(
        cls,
        *,
        source_prefix: str = "finflow_samples",
        fee_tolerance_paise: int = 0,
        apply_migrations_first: bool = True,
    ) -> PipelineBatchConfig:
        samples_dir = load_settings().samples_dir
        return cls(
            payments_csv=samples_dir / "payments.csv",
            refunds_csv=samples_dir / "refunds.csv",
            settlements_csv=samples_dir / "settlements.csv",
            source_prefix=source_prefix,
            fee_tolerance_paise=fee_tolerance_paise,
            apply_migrations_first=apply_migrations_first,
        )


@dataclass(frozen=True)
class PipelineBatchSummary:
    applied_migrations: tuple[str, ...]
    payments_ingestion: IngestionResult
    payments_validation: QuarantineResult
    payments_dedup: DedupResult
    refunds_ingestion: IngestionResult
    refunds_processing: RefundLoadResult
    settlements_ingestion: IngestionResult
    settlements_reconciliation: ReconciliationResult


def run_pipeline_batch(
    engine: Engine,
    config: PipelineBatchConfig,
) -> PipelineBatchSummary:
    """Execute the full M3 -> M4 -> M5 -> M6 -> M7 FinFlow pipeline for a CSV batch."""
    applied: list[str] = []
    if config.apply_migrations_first:
        applied = apply_migrations(engine)

    # 1. Payments: M3 raw ingest -> M4 validation/quarantine -> M5 dedup & load
    payments_ingestion = ingest_csv_to_raw(
        engine=engine,
        file_path=config.payments_csv,
        record_type="PAYMENT",
        source_name=f"{config.source_prefix}:payments",
    )
    payments_validation = validate_and_quarantine_run(
        engine=engine,
        run_id=payments_ingestion.run_id,
        load_valid_payments=False,
    )
    payments_dedup = deduplicate_and_load_payments(
        engine=engine,
        run_id=payments_ingestion.run_id,
    )

    # 2. Refunds: M3 raw ingest -> M6 refund validation & invariant loading
    refunds_ingestion = ingest_csv_to_raw(
        engine=engine,
        file_path=config.refunds_csv,
        record_type="REFUND",
        source_name=f"{config.source_prefix}:refunds",
    )
    refunds_processing = process_refunds_for_run(
        engine=engine,
        run_id=refunds_ingestion.run_id,
    )

    # 3. Settlements: M3 raw ingest -> M7 settlement reconciliation
    settlements_ingestion = ingest_csv_to_raw(
        engine=engine,
        file_path=config.settlements_csv,
        record_type="SETTLEMENT",
        source_name=f"{config.source_prefix}:settlements",
    )
    settlements_reconciliation = reconcile_settlements_for_run(
        engine=engine,
        run_id=settlements_ingestion.run_id,
        fee_tolerance_paise=config.fee_tolerance_paise,
    )

    return PipelineBatchSummary(
        applied_migrations=tuple(applied),
        payments_ingestion=payments_ingestion,
        payments_validation=payments_validation,
        payments_dedup=payments_dedup,
        refunds_ingestion=refunds_ingestion,
        refunds_processing=refunds_processing,
        settlements_ingestion=settlements_ingestion,
        settlements_reconciliation=settlements_reconciliation,
    )
