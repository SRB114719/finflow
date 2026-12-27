from __future__ import annotations

import argparse
from collections.abc import Sequence
from pathlib import Path

from finflow.database.engine import create_db_engine
from finflow.database.migrate import apply_migrations
from finflow.ingestion.raw_loader import ingest_csv_to_raw


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Ingest a CSV file into FinFlow raw_records tied to a pipeline_runs entry."
    )
    parser.add_argument(
        "--file",
        required=True,
        type=Path,
        dest="file_path",
        help="Path to the CSV file to ingest.",
    )
    parser.add_argument(
        "--record-type",
        required=True,
        type=str,
        help="Record type (payment, refund, or settlement).",
    )
    parser.add_argument(
        "--source-name",
        type=str,
        default=None,
        help="Optional source label for pipeline_runs (defaults to the CSV filename).",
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
        help="Skip running pending SQL migrations before ingestion.",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    engine = create_db_engine(args.database_url)
    try:
        if not args.skip_migrations:
            apply_migrations(engine)
        result = ingest_csv_to_raw(
            engine=engine,
            file_path=args.file_path,
            record_type=args.record_type,
            source_name=args.source_name,
        )
    finally:
        engine.dispose()

    print(
        f"Ingestion {result.status}: run_id={result.run_id}, "
        f"record_type={result.record_type}, rows_loaded={result.rows_loaded}, "
        f"checksum={result.file_checksum}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
