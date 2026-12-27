-- FinFlow M7: Settlements ledger and reconciliation_breaks audit table (integer paise BIGINT).

CREATE TABLE IF NOT EXISTS settlements (
    settlement_pk BIGSERIAL PRIMARY KEY,
    settlement_id TEXT NOT NULL CHECK (length(trim(settlement_id)) > 0),
    transaction_id TEXT NOT NULL CHECK (length(trim(transaction_id)) > 0),
    run_id BIGINT NOT NULL REFERENCES pipeline_runs (run_id) ON DELETE RESTRICT,
    raw_id BIGINT REFERENCES raw_records (raw_id) ON DELETE SET NULL,
    settled_amount_paise BIGINT NOT NULL CHECK (settled_amount_paise >= 0),
    currency CHAR(3) NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    settled_at TIMESTAMPTZ NOT NULL,
    reconciliation_status TEXT NOT NULL CHECK (reconciliation_status IN ('MATCHED', 'BREAK')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_settlements_settlement_id UNIQUE (settlement_id)
);

CREATE TABLE IF NOT EXISTS reconciliation_breaks (
    break_id BIGSERIAL PRIMARY KEY,
    run_id BIGINT NOT NULL REFERENCES pipeline_runs (run_id) ON DELETE CASCADE,
    raw_id BIGINT REFERENCES raw_records (raw_id) ON DELETE SET NULL,
    settlement_id TEXT NOT NULL CHECK (length(trim(settlement_id)) > 0),
    transaction_id TEXT NOT NULL CHECK (length(trim(transaction_id)) > 0),
    break_type TEXT NOT NULL CHECK (
        break_type IN (
            'MISSING_PAYMENT',
            'AMOUNT_MISMATCH',
            'CURRENCY_MISMATCH',
            'FEE_DISCREPANCY',
            'SETTLEMENT_CONFLICT'
        )
    ),
    expected_amount_paise BIGINT,
    actual_amount_paise BIGINT NOT NULL CHECK (actual_amount_paise >= 0),
    difference_paise BIGINT,
    details TEXT NOT NULL CHECK (length(trim(details)) > 0),
    detected_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_settlements_transaction_id ON settlements (transaction_id);
CREATE INDEX IF NOT EXISTS idx_settlements_run_id ON settlements (run_id);
CREATE INDEX IF NOT EXISTS idx_settlements_settled_at ON settlements (settled_at);

CREATE INDEX IF NOT EXISTS idx_reconciliation_breaks_run_id ON reconciliation_breaks (run_id);
CREATE INDEX IF NOT EXISTS idx_reconciliation_breaks_type ON reconciliation_breaks (break_type);
CREATE INDEX IF NOT EXISTS idx_reconciliation_breaks_txn_id
    ON reconciliation_breaks (transaction_id);

CREATE UNIQUE INDEX IF NOT EXISTS uq_reconciliation_breaks_run_raw
    ON reconciliation_breaks (run_id, raw_id)
    WHERE raw_id IS NOT NULL;
