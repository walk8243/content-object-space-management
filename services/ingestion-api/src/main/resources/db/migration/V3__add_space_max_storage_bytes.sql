ALTER TABLE spaces
    ADD COLUMN max_storage_bytes BIGINT
    CONSTRAINT chk_spaces_max_storage_bytes_range
    CHECK (max_storage_bytes IS NULL OR (max_storage_bytes > 0 AND max_storage_bytes <= 9007199254740991));
