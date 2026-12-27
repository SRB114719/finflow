-- FinFlow M2: Initial schema with integer paise (BIGINT) and strict DB constraints.

CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id BIGSERIAL PRIMARY KEY,
    source_name TEXT NOT NULL CHECK (length(trim(source_name)) > 0),
    status TEXT NOT NULL CHECK (status IN ('RUNNING', 'SUCCESS', 'FAILED')),
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS raw_records (
    raw_id BIGSERIAL PRIMARY KEY,
    run_id BIGINT NOT NULL REFERENCES pipeline_runs (run_id) ON DELETE CASCADE,
    record_type TEXT NOT NULL CHECK (record_type IN ('PAYMENT', 'REFUND', 'SETTLEMENT')),
    source_row_number INTEGER NOT NULL CHECK (source_row_number > 0),
    payload JSONB NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS payments (
    payment_id BIGSERIAL PRIMARY KEY,
    run_id BIGINT NOT NULL REFERENCES pipeline_runs (run_id) ON DELETE RESTRICT,
    transaction_id TEXT NOT NULL CHECK (length(trim(transaction_id)) > 0),
    order_id TEXT NOT NULL CHECK (length(trim(order_id)) > 0),
    amount_paise BIGINT NOT NULL CHECK (amount_paise > 0),
    currency CHAR(3) NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    status TEXT NOT NULL CHECK (status IN ('SUCCESS', 'FAILED', 'PENDING')),
    payment_method TEXT NOT NULL CHECK (payment_method IN ('UPI', 'CARD', 'NETBANKING', 'WALLET')),
    event_timestamp TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_payments_transaction_id UNIQUE (transaction_id)
);

CREATE TABLE IF NOT EXISTS rejected_records (
    rejected_id BIGSERIAL PRIMARY KEY,
    run_id BIGINT NOT NULL REFERENCES pipeline_runs (run_id) ON DELETE CASCADE,
    raw_id BIGINT REFERENCES raw_records (raw_id) ON DELETE SET NULL,
    record_type TEXT NOT NULL CHECK (record_type IN ('PAYMENT', 'REFUND', 'SETTLEMENT')),
    reason TEXT NOT NULL CHECK (length(trim(reason)) > 0),
    payload JSONB NOT NULL,
    rejected_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_raw_records_run_id ON raw_records (run_id);
CREATE INDEX IF NOT EXISTS idx_payments_run_id ON payments (run_id);
CREATE INDEX IF NOT EXISTS idx_payments_event_timestamp ON payments (event_timestamp);
CREATE INDEX IF NOT EXISTS idx_rejected_records_run_id ON rejected_records (run_id);
