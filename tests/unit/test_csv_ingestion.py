from __future__ import annotations

import hashlib
import json
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy.exc import SQLAlchemyError

from finflow.ingestion.cli import parse_args
from finflow.ingestion.csv_reader import (
    CSVFileNotFoundError,
    MalformedCSVError,
    compute_file_checksum,
    read_csv_file,
)
from finflow.ingestion.raw_loader import ingest_csv_to_raw, normalize_record_type


def test_read_csv_file_produces_one_based_rows_and_checksum(tmp_path: Path) -> None:
    csv_path = tmp_path / "payments.csv"
    content = (
        "transaction_id,order_id,amount_paise\n"
        "TXN-001,ORD-001,10000\n"
        "TXN-002,ORD-002,25000\n"
    )
    csv_path.write_text(content, encoding="utf-8")

    result = read_csv_file(csv_path)
    assert result.file_path == csv_path
    assert result.headers == ("transaction_id", "order_id", "amount_paise")
    assert result.checksum_sha256 == hashlib.sha256(csv_path.read_bytes()).hexdigest()
    assert result.checksum_sha256 == compute_file_checksum(csv_path)
    assert len(result.rows) == 2
    assert result.rows[0].source_row_number == 1
    assert result.rows[0].payload == {
        "transaction_id": "TXN-001",
        "order_id": "ORD-001",
        "amount_paise": "10000",
    }
    assert result.rows[1].source_row_number == 2
    assert result.rows[1].payload["amount_paise"] == "25000"


def test_read_csv_file_handles_header_only_empty_csv(tmp_path: Path) -> None:
    csv_path = tmp_path / "empty_payments.csv"
    csv_path.write_text("transaction_id,order_id,amount_paise\n", encoding="utf-8")

    result = read_csv_file(csv_path)
    assert result.headers == ("transaction_id", "order_id", "amount_paise")
    assert result.rows == []
    assert len(result.checksum_sha256) == 64


def test_read_csv_file_raises_for_missing_file(tmp_path: Path) -> None:
    with pytest.raises(CSVFileNotFoundError, match="CSV file not found"):
        read_csv_file(tmp_path / "does_not_exist.csv")


def test_read_csv_file_raises_for_zero_byte_file(tmp_path: Path) -> None:
    csv_path = tmp_path / "blank.csv"
    csv_path.write_text("", encoding="utf-8")

    with pytest.raises(MalformedCSVError, match="empty or missing headers"):
        read_csv_file(csv_path)


@pytest.mark.parametrize(
    "header_line",
    [
        "transaction_id,,amount_paise\n",
        "transaction_id,transaction_id,amount_paise\n",
    ],
)
def test_read_csv_file_raises_for_invalid_headers(tmp_path: Path, header_line: str) -> None:
    csv_path = tmp_path / "bad_header.csv"
    csv_path.write_text(header_line, encoding="utf-8")

    with pytest.raises(MalformedCSVError):
        read_csv_file(csv_path)


@pytest.mark.parametrize(
    "body",
    [
        "TXN-001,ORD-001\n",
        "TXN-001,ORD-001,10000,EXTRA\n",
    ],
)
def test_read_csv_file_raises_for_mismatched_row_columns(tmp_path: Path, body: str) -> None:
    csv_path = tmp_path / "malformed.csv"
    csv_path.write_text(f"transaction_id,order_id,amount_paise\n{body}", encoding="utf-8")

    with pytest.raises(MalformedCSVError, match="Malformed CSV row 1"):
        read_csv_file(csv_path)


def test_normalize_record_type() -> None:
    assert normalize_record_type("payment") == "PAYMENT"
    assert normalize_record_type(" Refund ") == "REFUND"
    assert normalize_record_type("SETTLEMENT") == "SETTLEMENT"
    with pytest.raises(ValueError, match="Unsupported record_type"):
        normalize_record_type("invoice")


class _FakeScalarResult:
    def __init__(self, value: int) -> None:
        self._value = value

    def scalar_one(self) -> int:
        return self._value


class _FakeConn:
    def __init__(self, log: list[tuple[str, Any]], *, fail_on_raw_insert: bool = False) -> None:
        self._log = log
        self._fail_on_raw_insert = fail_on_raw_insert

    def execute(self, statement: Any, params: Any = None) -> _FakeScalarResult:
        sql = str(statement)
        self._log.append((sql, params))
        if "INSERT INTO pipeline_runs" in sql:
            return _FakeScalarResult(42)
        if "INSERT INTO raw_records" in sql and self._fail_on_raw_insert:
            raise SQLAlchemyError("simulated DB failure")
        return _FakeScalarResult(0)


class _FakeEngine:
    def __init__(self, *, fail_on_raw_insert: bool = False) -> None:
        self.fail_on_raw_insert = fail_on_raw_insert
        self.executed: list[tuple[str, Any]] = []
        self.rolled_back_transactions = 0
        self.committed_transactions = 0

    @contextmanager
    def begin(self) -> Generator[_FakeConn, None, None]:
        conn = _FakeConn(self.executed, fail_on_raw_insert=self.fail_on_raw_insert)
        try:
            yield conn
        except Exception:
            self.rolled_back_transactions += 1
            raise
        else:
            self.committed_transactions += 1


def test_ingest_csv_to_raw_records_run_and_completes(tmp_path: Path) -> None:
    csv_path = tmp_path / "payments.csv"
    csv_path.write_text("transaction_id,amount_paise\nTXN-1,5000\n", encoding="utf-8")
    fake_engine = _FakeEngine()

    result = ingest_csv_to_raw(fake_engine, csv_path, "payment")  # type: ignore[arg-type]

    assert result.run_id == 42
    assert result.record_type == "PAYMENT"
    assert result.source_name == "payments.csv"
    assert result.rows_loaded == 1
    assert result.status == "COMPLETED"
    assert fake_engine.committed_transactions == 2
    assert fake_engine.rolled_back_transactions == 0

    raw_insert_params = fake_engine.executed[1][1]
    assert len(raw_insert_params) == 1
    assert raw_insert_params[0]["source_row_number"] == 1
    assert json.loads(raw_insert_params[0]["payload"]) == {
        "transaction_id": "TXN-1",
        "amount_paise": "5000",
    }
    assert "SET status = 'COMPLETED'" in fake_engine.executed[2][0]


def test_ingest_csv_to_raw_rolls_back_and_marks_failed_on_db_error(tmp_path: Path) -> None:
    csv_path = tmp_path / "payments.csv"
    csv_path.write_text("transaction_id,amount_paise\nTXN-1,5000\n", encoding="utf-8")
    fake_engine = _FakeEngine(fail_on_raw_insert=True)

    with pytest.raises(SQLAlchemyError, match="simulated DB failure"):
        ingest_csv_to_raw(fake_engine, csv_path, "payment")  # type: ignore[arg-type]

    assert fake_engine.rolled_back_transactions == 1
    assert fake_engine.committed_transactions == 2  # RUNNING insert + FAILED update
    assert "SET status = 'FAILED'" in fake_engine.executed[-1][0]


def test_cli_parse_args() -> None:
    args = parse_args(["--file", "data/samples/payments.csv", "--record-type", "payment"])
    assert args.file_path == Path("data/samples/payments.csv")
    assert args.record_type == "payment"
    assert args.skip_migrations is False
