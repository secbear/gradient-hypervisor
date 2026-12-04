ALTER TABLE launch ADD COLUMN registration_pending INTEGER NOT NULL DEFAULT 0;
ALTER TABLE launch ADD COLUMN cleanup_outcome TEXT;
