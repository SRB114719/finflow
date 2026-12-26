from __future__ import annotations

import argparse
import csv
import random
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from pathlib import Path

from finflow.config import settings
from finflow.contracts import (
    DatasetManifest,
    InjectedAnomalies,
    PaymentMethod,
    PaymentRecord,
    PaymentStatus,
    RefundRecord,
    RefundStatus,
    SettlementRecord,
)

REFERENCE_START_UTC = datetime(2026, 1, 1, 0, 0, 0, tzinfo=UTC)

PAYMENT_METHODS: tuple[PaymentMethod, ...] = ("UPI", "CARD", "NETBANKING", "WALLET")
PAYMENT_STATUSES: tuple[PaymentStatus, ...] = ("SUCCESS", "FAILED", "PENDING")
PAYMENT_STATUS_WEIGHTS: tuple[int, ...] = (80, 12, 8)
REFUND_STATUSES: tuple[RefundStatus, ...] = ("SUCCESS", "INITIATED", "FAILED")
REFUND_STATUS_WEIGHTS: tuple[int, ...] = (75, 15, 10)

PAYMENT_FIELDNAMES = [
    "transaction_id",
    "order_id",
    "amount_paise",
    "currency",
    "status",
    "payment_method",
    "event_timestamp",
]
REFUND_FIELDNAMES = [
    "refund_id",
    "transaction_id",
    "refund_amount_paise",
    "currency",
    "status",
    "event_timestamp",
]
SETTLEMENT_FIELDNAMES = [
    "settlement_id",
    "transaction_id",
    "settled_amount_paise",
    "currency",
    "settled_at",
]


def _serialize_record(record: PaymentRecord | RefundRecord | SettlementRecord) -> dict[str, object]:
    data = record.model_dump()
    for key, value in data.items():
        if isinstance(value, datetime):
            data[key] = value.isoformat()
    return data


def _write_csv(path: Path, fieldnames: list[str], rows: list[dict[str, object]]) -> None:
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def generate_dataset(
    output_dir: Path | str,
    seed: int | None = None,
    num_payments: int = 100,
    currency: str | None = None,
) -> DatasetManifest:
    """Generate deterministic synthetic CSVs and an anomaly manifest.json."""
    if num_payments < 20:
        raise ValueError("num_payments must be at least 20 to inject all anomaly categories")

    resolved_seed = settings.default_seed if seed is None else seed
    resolved_currency = (settings.currency if currency is None else currency).strip().upper()
    rng = random.Random(resolved_seed)

    target_dir = Path(output_dir)
    target_dir.mkdir(parents=True, exist_ok=True)

    # 1. Generate clean baseline payments
    clean_payments: list[PaymentRecord] = []
    for idx in range(1, num_payments + 1):
        status = rng.choices(PAYMENT_STATUSES, weights=PAYMENT_STATUS_WEIGHTS, k=1)[0]
        event_ts = REFERENCE_START_UTC + timedelta(seconds=rng.randint(0, 7 * 86_400))
        record = PaymentRecord(
            transaction_id=f"TXN-{idx:06d}",
            order_id=f"ORD-{idx:06d}",
            amount_paise=rng.randint(1_000, 500_000),
            currency=resolved_currency,
            status=status,
            payment_method=rng.choice(PAYMENT_METHODS),
            event_timestamp=event_ts,
        )
        clean_payments.append(record)

    # Guarantee at least 10 SUCCESS payments for non-overlapping anomaly injection
    success_indices = [i for i, p in enumerate(clean_payments) if p.status == "SUCCESS"]
    if len(success_indices) < 10:
        for i, p in enumerate(clean_payments):
            if p.status != "SUCCESS":
                clean_payments[i] = p.model_copy(update={"status": "SUCCESS"})
                success_indices.append(i)
                if len(success_indices) >= 10:
                    break

    success_payments = [clean_payments[i] for i in success_indices]
    reserved = rng.sample(success_payments, 8)
    over_refund_single = reserved[0]
    over_refund_cumulative = reserved[1]
    under_settled = reserved[2]
    over_settled = reserved[3]
    missing_settlement = reserved[4]
    duplicate_targets = reserved[5:8]
    reserved_ids = {p.transaction_id for p in reserved}

    # 2. Generate clean baseline refunds + injected over-refunds
    refund_records: list[RefundRecord] = []
    successful_refunds_by_txn: dict[str, int] = defaultdict(int)
    refund_seq = 1

    clean_refund_candidates = [p for p in success_payments if p.transaction_id not in reserved_ids]
    num_clean_refunds = min(
        max(2, len(clean_refund_candidates) // 6),
        len(clean_refund_candidates),
    )
    for payment in rng.sample(clean_refund_candidates, num_clean_refunds):
        refund_amount = rng.randint(1, payment.amount_paise)
        refund_status = rng.choices(REFUND_STATUSES, weights=REFUND_STATUS_WEIGHTS, k=1)[0]
        refund_ts = payment.event_timestamp + timedelta(minutes=rng.randint(5, 1_440))
        refund = RefundRecord(
            refund_id=f"RFD-{refund_seq:06d}",
            transaction_id=payment.transaction_id,
            refund_amount_paise=refund_amount,
            currency=resolved_currency,
            status=refund_status,
            event_timestamp=refund_ts,
        )
        refund_seq += 1
        refund_records.append(refund)
        if refund_status == "SUCCESS":
            successful_refunds_by_txn[payment.transaction_id] += refund_amount

    # Inject single over-refund (refund_amount_paise > payment.amount_paise)
    single_over_amount = over_refund_single.amount_paise + rng.randint(500, 5_000)
    refund_records.append(
        RefundRecord(
            refund_id=f"RFD-{refund_seq:06d}",
            transaction_id=over_refund_single.transaction_id,
            refund_amount_paise=single_over_amount,
            currency=resolved_currency,
            status="SUCCESS",
            event_timestamp=over_refund_single.event_timestamp + timedelta(minutes=30),
        )
    )
    refund_seq += 1
    successful_refunds_by_txn[over_refund_single.transaction_id] += single_over_amount

    # Inject cumulative over-refund (two valid refunds whose sum exceeds payment.amount_paise)
    half_amount = over_refund_cumulative.amount_paise // 2
    part_one = half_amount + rng.randint(100, 400)
    part_two = half_amount + rng.randint(100, 400)
    for offset_minutes, part_amount in ((20, part_one), (60, part_two)):
        refund_records.append(
            RefundRecord(
                refund_id=f"RFD-{refund_seq:06d}",
                transaction_id=over_refund_cumulative.transaction_id,
                refund_amount_paise=part_amount,
                currency=resolved_currency,
                status="SUCCESS",
                event_timestamp=over_refund_cumulative.event_timestamp
                + timedelta(minutes=offset_minutes),
            )
        )
        refund_seq += 1
        successful_refunds_by_txn[over_refund_cumulative.transaction_id] += part_amount

    over_refund_transaction_ids = [
        over_refund_single.transaction_id,
        over_refund_cumulative.transaction_id,
    ]

    # 3. Generate settlements (clean + under-settled + over-settled + missing + orphan)
    settlement_records: list[SettlementRecord] = []
    settlement_seq = 1
    for payment in success_payments:
        if payment.transaction_id == missing_settlement.transaction_id:
            continue

        expected_net = max(
            0, payment.amount_paise - successful_refunds_by_txn[payment.transaction_id]
        )
        if payment.transaction_id == under_settled.transaction_id:
            delta = rng.randint(100, min(2_500, expected_net))
            settled_amount = expected_net - delta
        elif payment.transaction_id == over_settled.transaction_id:
            settled_amount = expected_net + rng.randint(100, 3_500)
        else:
            settled_amount = expected_net

        settlement_records.append(
            SettlementRecord(
                settlement_id=f"STL-{settlement_seq:06d}",
                transaction_id=payment.transaction_id,
                settled_amount_paise=settled_amount,
                currency=resolved_currency,
                settled_at=payment.event_timestamp + timedelta(hours=rng.randint(1, 48)),
            )
        )
        settlement_seq += 1

    orphan_settlement = SettlementRecord(
        settlement_id="STL-ORPHAN-000001",
        transaction_id="TXN-ORPHAN-999999",
        settled_amount_paise=rng.randint(1_000, 50_000),
        currency=resolved_currency,
        settled_at=REFERENCE_START_UTC + timedelta(days=2),
    )
    settlement_records.append(orphan_settlement)

    # 4. Assemble payment rows with duplicates and invalid rows
    payment_rows: list[dict[str, object]] = [_serialize_record(p) for p in clean_payments]

    duplicate_transaction_ids: list[str] = []
    for dup_payment in duplicate_targets:
        payment_rows.append(_serialize_record(dup_payment))
        duplicate_transaction_ids.append(dup_payment.transaction_id)

    invalid_rows: list[dict[str, object]] = [
        {
            "transaction_id": "TXN-INVALID-0001",
            "order_id": "ORD-INVALID-0001",
            "amount_paise": -5000,
            "currency": resolved_currency,
            "status": "SUCCESS",
            "payment_method": "UPI",
            "event_timestamp": (REFERENCE_START_UTC + timedelta(hours=1)).isoformat(),
        },
        {
            "transaction_id": "TXN-INVALID-0002",
            "order_id": "ORD-INVALID-0002",
            "amount_paise": "1250.50",
            "currency": resolved_currency,
            "status": "SUCCESS",
            "payment_method": "CARD",
            "event_timestamp": (REFERENCE_START_UTC + timedelta(hours=2)).isoformat(),
        },
        {
            "transaction_id": "TXN-INVALID-0003",
            "order_id": "ORD-INVALID-0003",
            "amount_paise": 15000,
            "currency": resolved_currency,
            "status": "CHARGEBACK",
            "payment_method": "NETBANKING",
            "event_timestamp": (REFERENCE_START_UTC + timedelta(hours=3)).isoformat(),
        },
        {
            "transaction_id": "TXN-INVALID-0004",
            "order_id": "",
            "amount_paise": 25000,
            "currency": "IN",
            "status": "FAILED",
            "payment_method": "WALLET",
            "event_timestamp": (REFERENCE_START_UTC + timedelta(hours=4)).isoformat(),
        },
    ]

    invalid_row_indices: list[int] = []
    for row in invalid_rows:
        invalid_row_indices.append(len(payment_rows))
        payment_rows.append(row)

    refund_rows = [_serialize_record(r) for r in refund_records]
    settlement_rows = [_serialize_record(s) for s in settlement_records]

    # 5. Write CSVs and manifest.json
    _write_csv(target_dir / "payments.csv", PAYMENT_FIELDNAMES, payment_rows)
    _write_csv(target_dir / "refunds.csv", REFUND_FIELDNAMES, refund_rows)
    _write_csv(target_dir / "settlements.csv", SETTLEMENT_FIELDNAMES, settlement_rows)

    manifest = DatasetManifest(
        seed=resolved_seed,
        currency=resolved_currency,
        reference_start_utc=REFERENCE_START_UTC,
        files={
            "payments": "payments.csv",
            "refunds": "refunds.csv",
            "settlements": "settlements.csv",
        },
        row_counts={
            "payments": len(payment_rows),
            "refunds": len(refund_rows),
            "settlements": len(settlement_rows),
        },
        anomalies=InjectedAnomalies(
            duplicate_payment_rows=len(duplicate_transaction_ids),
            duplicate_transaction_ids=duplicate_transaction_ids,
            invalid_payment_rows=len(invalid_row_indices),
            invalid_payment_row_indices=invalid_row_indices,
            over_refund_transaction_ids=over_refund_transaction_ids,
            settlement_mismatch_transaction_ids=[
                under_settled.transaction_id,
                over_settled.transaction_id,
            ],
            missing_settlement_transaction_ids=[missing_settlement.transaction_id],
            orphan_settlement_ids=[orphan_settlement.settlement_id],
        ),
    )

    manifest_path = target_dir / "manifest.json"
    manifest_path.write_text(manifest.model_dump_json(indent=2) + "\n", encoding="utf-8")
    return manifest


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Generate deterministic synthetic financial CSVs and manifest.json."
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=settings.default_seed,
        help="Random seed for deterministic generation.",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=settings.samples_dir,
        help="Directory where CSVs and manifest.json will be written.",
    )
    parser.add_argument(
        "--num-payments",
        type=int,
        default=100,
        help="Number of baseline clean payments to generate (minimum 20).",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    manifest = generate_dataset(
        output_dir=args.output_dir,
        seed=args.seed,
        num_payments=args.num_payments,
    )
    print(
        f"Generated FinFlow dataset in {args.output_dir} "
        f"(seed={manifest.seed}, payments={manifest.row_counts['payments']}, "
        f"refunds={manifest.row_counts['refunds']}, "
        f"settlements={manifest.row_counts['settlements']})"
    )


if __name__ == "__main__":
    main()
