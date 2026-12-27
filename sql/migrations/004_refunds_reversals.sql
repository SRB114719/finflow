-- FinFlow M6: Refunds and reversals table with integer paise (BIGINT) and FK/CHECK invariants.

CREATE TABLE IF NOT EXISTS refunds (
    refund_pk BIGSERIAL PRIMARY KEY,
    refund_id TEXT NOT NULL CHECK (length(trim(refund_id)) > 0),
    transaction_id TEXT NOT NULL REFERENCES payments (transaction_id) ON DELETE RESTRICT,
    run_id BIGINT NOT NULL REFERENCES pipeline_runs (run_id) ON DELETE RESTRICT,
    raw_id BIGINT REFERENCES raw_records (raw_id) ON DELETE SET NULL,
    amount_paise BIGINT NOT NULL CHECK (amount_paise > 0),
    currency CHAR(3) NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    status TEXT NOT NULL CHECK (status IN ('INITIATED', 'SUCCESS', 'FAILED')),
    event_timestamp TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_refunds_refund_id UNIQUE (refund_id)
);

CREATE INDEX IF NOT EXISTS idx_refunds_transaction_id ON refunds (transaction_id);
CREATE INDEX IF NOT EXISTS idx_refunds_run_id ON refunds (run_id);
CREATE INDEX IF NOT EXISTS idx_refunds_event_timestamp ON refunds (event_timestamp);
