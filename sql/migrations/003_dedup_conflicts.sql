-- FinFlow M5: Track conflicting duplicate payments for explicit audit and idempotency.

CREATE TABLE IF NOT EXISTS duplicate_conflicts (
    conflict_id BIGSERIAL PRIMARY KEY,
    run_id BIGINT NOT NULL REFERENCES pipeline_runs (run_id) ON DELETE CASCADE,
    raw_id BIGINT REFERENCES raw_records (raw_id) ON DELETE SET NULL,
    transaction_id TEXT NOT NULL CHECK (length(trim(transaction_id)) > 0),
    differing_fields TEXT[] NOT NULL CHECK (cardinality(differing_fields) > 0),
    existing_payload JSONB NOT NULL,
    incoming_payload JSONB NOT NULL,
    detected_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_duplicate_conflicts_run_id
    ON duplicate_conflicts (run_id);

CREATE INDEX IF NOT EXISTS idx_duplicate_conflicts_transaction_id
    ON duplicate_conflicts (transaction_id);

CREATE UNIQUE INDEX IF NOT EXISTS uq_duplicate_conflicts_run_raw
    ON duplicate_conflicts (run_id, raw_id)
    WHERE raw_id IS NOT NULL;
