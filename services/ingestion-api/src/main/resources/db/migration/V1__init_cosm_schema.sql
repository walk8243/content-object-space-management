CREATE TABLE IF NOT EXISTS spaces (
    id UUID PRIMARY KEY,
    slug VARCHAR(64) NOT NULL UNIQUE,
    name VARCHAR(255) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS objects (
    id UUID PRIMARY KEY,
    space_id UUID NOT NULL REFERENCES spaces(id),
    name VARCHAR(255) NOT NULL,
    original_content_type VARCHAR(128) NOT NULL,
    status VARCHAR(32) NOT NULL CHECK (status IN ('active', 'archived', 'deleted')),
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_objects_space_created_at
    ON objects (space_id, created_at DESC);

CREATE TABLE IF NOT EXISTS object_types (
    id UUID PRIMARY KEY,
    object_id UUID NOT NULL REFERENCES objects(id) ON DELETE CASCADE,
    type_name VARCHAR(64) NOT NULL,
    job_id UUID NOT NULL UNIQUE,
    status VARCHAR(32) NOT NULL CHECK (status IN ('pending', 'processing', 'ready', 'failed')),
    storage_bucket VARCHAR(255) NOT NULL,
    storage_object_key TEXT,
    filename VARCHAR(255),
    content_type VARCHAR(128),
    size_bytes BIGINT,
    error_message TEXT,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_object_types_object_type_name UNIQUE (object_id, type_name)
);

CREATE INDEX IF NOT EXISTS idx_object_types_object_id
    ON object_types (object_id);

INSERT INTO spaces (id, slug, name)
VALUES ('00000000-0000-0000-0000-000000000001', 'default', 'Default Space')
ON CONFLICT (id) DO NOTHING;
