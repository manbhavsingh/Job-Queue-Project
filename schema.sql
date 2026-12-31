-- V2 schema for a new database/schema. Never silently interpret V1 markers
-- as successful delivery; use a fresh database (see README migration note).
CREATE TABLE IF NOT EXISTS jobs (
    id BIGSERIAL PRIMARY KEY,
    idempotency_key TEXT UNIQUE NOT NULL CHECK (length(trim(idempotency_key)) > 0),
    job_type TEXT NOT NULL,
    payload JSONB NOT NULL CHECK (jsonb_typeof(payload) = 'object'),
    status TEXT NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending','processing','completed','dead_letter')),
    attempts INT NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    max_attempts INT NOT NULL DEFAULT 5 CHECK (max_attempts BETWEEN 1 AND 20),
    locked_by TEXT,
    lease_token UUID,
    lease_expires_at TIMESTAMPTZ,
    available_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    result JSONB,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CHECK (
        (status = 'processing' AND locked_by IS NOT NULL
            AND lease_token IS NOT NULL AND lease_expires_at IS NOT NULL)
        OR (status <> 'processing' AND locked_by IS NULL
            AND lease_token IS NULL AND lease_expires_at IS NULL)
    )
);
CREATE INDEX IF NOT EXISTS idx_jobs_pending_v2 ON jobs (available_at, id)
    WHERE status = 'pending';
CREATE INDEX IF NOT EXISTS idx_jobs_lease_v2 ON jobs (lease_expires_at)
    WHERE status = 'processing';

-- Committed together with completion, never before an external operation.
CREATE TABLE IF NOT EXISTS job_outbox (
    job_id BIGINT PRIMARY KEY REFERENCES jobs(id),
    event_id UUID UNIQUE NOT NULL,
    job_type TEXT NOT NULL,
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    delivered_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS idx_outbox_pending ON job_outbox (created_at, job_id)
    WHERE delivered_at IS NULL;

-- A deliberately simulated downstream receiver, not real email or payments.
-- No FK to the outbox: it represents a separate transactional boundary.
CREATE TABLE IF NOT EXISTS demo_deliveries (
    event_id UUID PRIMARY KEY,
    job_id BIGINT NOT NULL,
    job_type TEXT NOT NULL,
    payload JSONB NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
