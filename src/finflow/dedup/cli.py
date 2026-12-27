from __future__ import annotations

import argparse
from collections.abc import Sequence

from finflow.database.engine import create_db_engine
from finflow.database.migrate import apply_migrations
from finflow.dedup.loader import deduplicate_and_load_payments


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Deduplicate valid PAYMENT raw_records for a pipeline run and load payments."
    )
    parser.add_argument(
        "--run-id",
        required=True,
        type=int,
        help="Pipeline run_id whose PAYMENT raw_records should be deduplicated.",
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
        help="Skip running pending SQL migrations before deduplication.",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    engine = create_db_engine(args.database_url)
    try:
        if not args.skip_migrations:
            apply_migrations(engine)
        result = deduplicate_and_load_payments(engine=engine, run_id=args.run_id)
    finally:
        engine.dispose()

    print(
        f"Deduplication complete: run_id={result.run_id}, "
        f"inserted={result.inserted_count}, "
        f"duplicate_skipped={result.duplicate_skipped_count}, "
        f"conflicts={result.conflict_count}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
