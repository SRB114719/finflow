from __future__ import annotations

import csv
import hashlib
from dataclasses import dataclass
from pathlib import Path

_EXTRA_COLUMNS_KEY = "__finflow_extra_columns__"


class CSVReadError(Exception):
    """Base exception for CSV ingestion errors."""


class CSVFileNotFoundError(CSVReadError, FileNotFoundError):
    """Raised when a target CSV file does not exist or is not a regular file."""


class MalformedCSVError(CSVReadError, ValueError):
    """Raised when a CSV file is empty, unreadable, or structurally malformed."""


@dataclass(frozen=True)
class RawCSVRow:
    source_row_number: int
    payload: dict[str, str]


@dataclass(frozen=True)
class CSVReadResult:
    file_path: Path
    checksum_sha256: str
    headers: tuple[str, ...]
    rows: list[RawCSVRow]


def compute_file_checksum(file_path: Path | str) -> str:
    """Compute a deterministic SHA-256 hex digest for a file."""
    path = Path(file_path)
    if not path.exists() or not path.is_file():
        raise CSVFileNotFoundError(f"CSV file not found: {path}")

    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(65_536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def read_csv_file(file_path: Path | str) -> CSVReadResult:
    """Read a CSV file into raw string dict payloads with 1-based row numbers.

    Header-only CSV files are handled cleanly and return an empty ``rows`` list.
    """
    path = Path(file_path)
    if not path.exists() or not path.is_file():
        raise CSVFileNotFoundError(f"CSV file not found: {path}")

    checksum = compute_file_checksum(path)

    try:
        with path.open("r", encoding="utf-8-sig", newline="") as handle:
            reader = csv.DictReader(handle, restkey=_EXTRA_COLUMNS_KEY, restval=None)
            fieldnames = reader.fieldnames
            if not fieldnames:
                raise MalformedCSVError(f"CSV file is empty or missing headers: {path}")

            if any(name is None or not name.strip() for name in fieldnames):
                raise MalformedCSVError(f"CSV header contains an empty column name: {path}")

            headers = tuple(fieldnames)
            if len(set(headers)) != len(headers):
                raise MalformedCSVError(f"CSV header contains duplicate column names: {path}")

            rows: list[RawCSVRow] = []
            for source_row_number, raw_row in enumerate(reader, start=1):
                if _EXTRA_COLUMNS_KEY in raw_row:
                    raise MalformedCSVError(
                        f"Malformed CSV row {source_row_number} in {path}: "
                        "row has more columns than header"
                    )
                if any(value is None for value in raw_row.values()):
                    raise MalformedCSVError(
                        f"Malformed CSV row {source_row_number} in {path}: "
                        "row has fewer columns than header"
                    )
                payload = {str(key): str(value) for key, value in raw_row.items()}
                rows.append(RawCSVRow(source_row_number=source_row_number, payload=payload))
    except (csv.Error, UnicodeDecodeError) as exc:
        raise MalformedCSVError(f"Failed to parse CSV file {path}: {exc}") from exc

    return CSVReadResult(
        file_path=path,
        checksum_sha256=checksum,
        headers=headers,
        rows=rows,
    )
