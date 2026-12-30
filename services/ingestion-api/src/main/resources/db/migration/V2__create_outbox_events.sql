CREATE TABLE IF NOT EXISTS outbox_events (
    id UUID PRIMARY KEY,
    event_type VARCHAR(64) NOT NULL,
    topic VARCHAR(255) NOT NULL,
    job_id UUID REFERENCES object_types(job_id) ON UPDATE SET NULL ON DELETE SET NULL,
    payload JSONB NOT NULL,
    attributes JSONB NOT NULL DEFAULT '{}'::jsonb,
    status VARCHAR(32) NOT NULL CHECK (status IN ('pending', 'processing', 'published', 'failed')),
    attempt_count INT NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    max_attempts INT NOT NULL DEFAULT 10 CHECK (max_attempts >= 1),
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    locked_until TIMESTAMPTZ,
    published_at TIMESTAMPTZ,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 1. Poll pending events in scheduled order
CREATE INDEX IF NOT EXISTS idx_outbox_events_pending_schedule
    ON outbox_events (next_attempt_at ASC, created_at ASC)
    WHERE status = 'pending';

-- 2. Reclaim processing events whose lease has expired
CREATE INDEX IF NOT EXISTS idx_outbox_events_processing_lease
    ON outbox_events (locked_until ASC)
    WHERE status = 'processing';

-- 3. Clean up published events past retention period
CREATE INDEX IF NOT EXISTS idx_outbox_events_published_cleanup
    ON outbox_events (published_at ASC)
    WHERE status = 'published';

-- 4. Prevent sequential scans when object_types.job_id is updated or deleted
CREATE INDEX IF NOT EXISTS idx_outbox_events_job_id
    ON outbox_events (job_id);
