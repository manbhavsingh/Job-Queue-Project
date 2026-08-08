-- schema.sql
-- Distributed Job Queue with Exactly-Once (effectively-once) Semantics

CREATE TABLE IF NOT EXISTS jobs (
    id              BIGSERIAL PRIMARY KEY,

    -- Client sets this. Two submissions with the same key = same job.
    -- This is how we get exactly-once at the SUBMISSION layer (dedup on enqueue).
    idempotency_key TEXT UNIQUE NOT NULL,

    job_type        TEXT NOT NULL,
    payload         JSONB NOT NULL,

    status          TEXT NOT NULL DEFAULT 'pending'
                    CHECK (status IN ('pending','processing','completed','failed','dead_letter')),

    attempts        INT NOT NULL DEFAULT 0,
    max_attempts    INT NOT NULL DEFAULT 5,

    -- LEASE fields: this is how we detect a crashed worker.
    -- A worker "checks out" a job for X seconds. If it doesn't finish
    -- and renew before lease_expires_at, the job is considered abandoned
    -- and becomes pickable again. This is the same idea as a Kafka
    -- consumer's session timeout, or a Redis-based distributed lock's TTL.
    locked_by         TEXT,
    lease_expires_at  TIMESTAMPTZ,

    result          JSONB,
    last_error      TEXT,

    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Speeds up the "give me the next available job" query, which is the
-- hottest query path in the whole system.
CREATE INDEX IF NOT EXISTS idx_jobs_status_created
    ON jobs (status, created_at)
    WHERE status = 'pending';

CREATE INDEX IF NOT EXISTS idx_jobs_lease
    ON jobs (lease_expires_at)
    WHERE status = 'processing';
