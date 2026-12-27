from __future__ import annotations

import argparse
from collections.abc import Sequence
from pathlib import Path

from finflow.config import load_settings
from finflow.database.engine import create_db_engine
from finflow.orchestration.runner import PipelineBatchConfig, run_pipeline_batch


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    samples_dir = load_settings().samples_dir
    parser = argparse.ArgumentParser(
        description="Run the end-to-end FinFlow pipeline (M3 -> M4 -> M5 -> M6 -> M7)."
    )
    parser.add_argument(
        "--payments-file",
        type=Path,
        default=samples_dir / "payments.csv",
        help="Path to payments CSV (defaults to data/samples/payments.csv).",
    )
    parser.add_argument(
        "--refunds-file",
        type=Path,
        default=samples_dir / "refunds.csv",
        help="Path to refunds CSV (defaults to data/samples/refunds.csv).",
    )
    parser.add_argument(
        "--settlements-file",
        type=Path,
        default=samples_dir / "settlements.csv",
        help="Path to settlements CSV (defaults to data/samples/settlements.csv).",
    )
    parser.add_argument(
        "--source-prefix",
        type=str,
        default="finflow_cli",
        help="Prefix for pipeline_runs.source_name entries.",
    )
    parser.add_argument(
        "--fee-tolerance-paise",
        type=int,
        default=0,
        help="Optional integer-paise under-settlement band classified as FEE_DISCREPANCY.",
    )
    parser.add_argument(
        "--database-url",
        type=str,
        default=None,
        help="Optional database URL override (defaults to DATABASE_URL).",
    )
    parser.add_argument(
        "--skip-migrations",
        action="store_true",
        help="Skip applying pending SQL migrations before running the pipeline.",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    config = PipelineBatchConfig(
        payments_csv=args.payments_file,
        refunds_csv=args.refunds_file,
        settlements_csv=args.settlements_file,
        source_prefix=args.source_prefix,
        fee_tolerance_paise=args.fee_tolerance_paise,
        apply_migrations_first=not args.skip_migrations,
    )

    engine = create_db_engine(args.database_url)
    try:
        summary = run_pipeline_batch(engine=engine, config=config)
    finally:
        engine.dispose()

    print(
        "FinFlow pipeline completed:\n"
        f"  Payments    (run_id={summary.payments_ingestion.run_id}): "
        f"raw={summary.payments_ingestion.rows_loaded}, "
        f"rejected={summary.payments_validation.rejected_count}, "
        f"inserted={summary.payments_dedup.inserted_count}, "
        f"dups_skipped={summary.payments_dedup.duplicate_skipped_count}, "
        f"conflicts={summary.payments_dedup.conflict_count}\n"
        f"  Refunds     (run_id={summary.refunds_ingestion.run_id}): "
        f"raw={summary.refunds_ingestion.rows_loaded}, "
        f"inserted={summary.refunds_processing.inserted_count}, "
        f"dups_skipped={summary.refunds_processing.duplicate_skipped_count}, "
        f"rejected={summary.refunds_processing.rejected_count}\n"
        f"  Settlements (run_id={summary.settlements_ingestion.run_id}): "
        f"raw={summary.settlements_ingestion.rows_loaded}, "
        f"inserted={summary.settlements_reconciliation.inserted_count}, "
        f"matched={summary.settlements_reconciliation.matched_count}, "
        f"breaks={summary.settlements_reconciliation.break_count}, "
        f"rejected={summary.settlements_reconciliation.rejected_count}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
