ALTER TABLE objects
    DROP CONSTRAINT IF EXISTS objects_status_check;

ALTER TABLE objects
    ADD CONSTRAINT objects_status_check
    CHECK (status IN ('quarantined', 'active', 'rejected', 'archived', 'deleted'));

ALTER TABLE objects
    ADD COLUMN IF NOT EXISTS upload_expires_at TIMESTAMPTZ;

CREATE INDEX IF NOT EXISTS idx_objects_quarantined_expiry
    ON objects (upload_expires_at ASC)
    WHERE status = 'quarantined' AND upload_expires_at IS NOT NULL;
