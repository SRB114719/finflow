-- FinFlow M3: Allow COMPLETED status on pipeline_runs and store source file checksum.

UPDATE pipeline_runs
SET status = 'COMPLETED'
WHERE status = 'SUCCESS';

ALTER TABLE pipeline_runs
    DROP CONSTRAINT IF EXISTS pipeline_runs_status_check;

ALTER TABLE pipeline_runs
    ADD CONSTRAINT pipeline_runs_status_check
    CHECK (status IN ('RUNNING', 'COMPLETED', 'FAILED'));

ALTER TABLE pipeline_runs
    ADD COLUMN IF NOT EXISTS file_checksum TEXT;
