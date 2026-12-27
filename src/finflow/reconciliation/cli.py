from __future__ import annotations

import argparse
from collections.abc import Sequence

from finflow.database.engine import create_db_engine
from finflow.database.migrate import apply_migrations
from finflow.reconciliation.loader import reconcile_settlements_for_run


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Reconcile SETTLEMENT raw_records for a pipeline run."
    )
    parser.add_argument(
        "--run-id",
        required=True,
        type=int,
        help="Pipeline run_id whose SETTLEMENT raw_records should be reconciled.",
    )
    parser.add_argument(
        "--database-url",
        type=str,
        default=None,
        help="Optional database URL override (defaults to DATABASE_URL).",
    )
    parser.add_argument(
        "--fee-tolerance-paise",
        type=int,
        default=0,
        help="Optional integer-paise under-settlement band classified as FEE_DISCREPANCY.",
    )
    parser.add_argument(
        "--skip-migrations",
        action="store_true",
        help="Skip running pending SQL migrations before reconciliation.",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    engine = create_db_engine(args.database_url)
    try:
        if not args.skip_migrations:
            apply_migrations(engine)
        result = reconcile_settlements_for_run(
            engine=engine,
            run_id=args.run_id,
            fee_tolerance_paise=args.fee_tolerance_paise,
        )
    finally:
        engine.dispose()

    print(
        f"Reconciliation complete: run_id={result.run_id}, "
        f"inserted={result.inserted_count}, matched={result.matched_count}, "
        f"duplicate_skipped={result.duplicate_skipped_count}, "
        f"breaks={result.break_count}, rejected={result.rejected_count}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
