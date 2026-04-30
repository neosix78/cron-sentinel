-- job_runs: tracks executions for idempotency + debug + recovery.
-- Logical identity: (job_name, scheduled_for, input_hash)

CREATE TABLE IF NOT EXISTS schema_meta (
    key    TEXT PRIMARY KEY,
    value  TEXT NOT NULL
);

INSERT OR IGNORE INTO schema_meta (key, value) VALUES ('schema_version', '1');

CREATE TABLE IF NOT EXISTS job_runs (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    job_name           TEXT    NOT NULL,
    scheduled_for      TEXT    NOT NULL,        -- ISO date or datetime (chosen tz)
    input_hash         TEXT    NOT NULL,        -- sha256 of canonical_input
    trigger_type       TEXT    NOT NULL CHECK (trigger_type IN ('cron','manual','chain','retry')),
    status             TEXT    NOT NULL CHECK (status IN ('running','success','failed','skipped')),
    envelope_status    TEXT    NULL     CHECK (envelope_status IN ('ok','warn','fail') OR envelope_status IS NULL),
    started_at         TEXT    NOT NULL,        -- ISO datetime UTC
    finished_at        TEXT    NULL,
    side_effect_hash   TEXT    NULL,
    error_code         TEXT    NULL,
    retryable          INTEGER NULL,            -- 0/1/null; derived from envelope.errors
    envelope_json      TEXT    NULL,            -- snapshot of the ValidationEnvelope
    created_at         TEXT    NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_job_runs_identity
    ON job_runs (job_name, scheduled_for, input_hash);

CREATE INDEX IF NOT EXISTS ix_job_runs_status_started
    ON job_runs (status, started_at);

CREATE INDEX IF NOT EXISTS ix_job_runs_job_status
    ON job_runs (job_name, status, started_at DESC);

CREATE INDEX IF NOT EXISTS ix_job_runs_side_effect
    ON job_runs (side_effect_hash)
    WHERE side_effect_hash IS NOT NULL;
