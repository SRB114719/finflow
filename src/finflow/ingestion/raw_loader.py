from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path

from sqlalchemy import Engine, text

from finflow.ingestion.csv_reader import read_csv_file

ALLOWED_RECORD_TYPES: frozenset[str] = frozenset({"PAYMENT", "REFUND", "SETTLEMENT"})


@dataclass(frozen=True)
class IngestionResult:
    run_id: int
    source_name: str
    record_type: str
    file_checksum: str
    rows_loaded: int
    status: str


def normalize_record_type(record_type: str) -> str:
    normalized = record_type.strip().upper()
    if normalized not in ALLOWED_RECORD_TYPES:
        allowed = ", ".join(sorted(ALLOWED_RECORD_TYPES))
        raise ValueError(
            f"Unsupported record_type {record_type!r}. Expected one of: {allowed}"
        )
    return normalized


def ingest_csv_to_raw(
    engine: Engine,
    file_path: Path | str,
    record_type: str,
    *,
    source_name: str | None = None,
) -> IngestionResult:
    """Ingest a CSV file into raw_records tied to a tracked pipeline_runs entry."""
    normalized_type = normalize_record_type(record_type)
    csv_result = read_csv_file(file_path)
    resolved_source = (
        source_name.strip() if source_name and source_name.strip() else csv_result.file_path.name
    )

    with engine.begin() as conn:
        run_id = int(
            conn.execute(
                text(
                    "INSERT INTO pipeline_runs (source_name, status, file_checksum) "
                    "VALUES (:source_name, 'RUNNING', :file_checksum) "
                    "RETURNING run_id"
                ),
                {
                    "source_name": resolved_source,
                    "file_checksum": csv_result.checksum_sha256,
                },
            ).scalar_one()
        )

    try:
        with engine.begin() as conn:
            if csv_result.rows:
                conn.execute(
                    text(
                        "INSERT INTO raw_records "
                        "(run_id, record_type, source_row_number, payload) "
                        "VALUES (:run_id, :record_type, :source_row_number, "
                        "CAST(:payload AS JSONB))"
                    ),
                    [
                        {
                            "run_id": run_id,
                            "record_type": normalized_type,
                            "source_row_number": row.source_row_number,
                            "payload": json.dumps(row.payload),
                        }
                        for row in csv_result.rows
                    ],
                )
            conn.execute(
                text(
                    "UPDATE pipeline_runs "
                    "SET status = 'COMPLETED', finished_at = NOW() "
                    "WHERE run_id = :run_id"
                ),
                {"run_id": run_id},
            )
    except Exception:
        with engine.begin() as fail_conn:
            fail_conn.execute(
                text(
                    "UPDATE pipeline_runs "
                    "SET status = 'FAILED', finished_at = NOW() "
                    "WHERE run_id = :run_id"
                ),
                {"run_id": run_id},
            )
        raise

    return IngestionResult(
        run_id=run_id,
        source_name=resolved_source,
        record_type=normalized_type,
        file_checksum=csv_result.checksum_sha256,
        rows_loaded=len(csv_result.rows),
        status="COMPLETED",
    )
