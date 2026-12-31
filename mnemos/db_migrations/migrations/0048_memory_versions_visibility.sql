-- Freeze group tenancy on snapshots; ACLs remain normalized in memory_acl and
-- are joined through memory_versions.memory_id.
-- Versions that exist before the column get no group: the one they were taken
-- under was not recorded.
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = 'memory_versions'::regclass
                 AND attname = 'group_id' AND NOT attisdropped) THEN
    ALTER TABLE memory_versions ADD COLUMN group_id TEXT;
  END IF;
END;
$$;
CREATE INDEX IF NOT EXISTS idx_mv_group ON memory_versions(group_id);
CREATE OR REPLACE FUNCTION mnemos_version_group_snapshot() RETURNS trigger AS $$
BEGIN
  IF NEW.group_id IS NULL THEN
    SELECT group_id INTO NEW.group_id FROM memories WHERE id = NEW.memory_id;
  END IF;
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;
BEGIN;
DROP TRIGGER IF EXISTS trg_memory_version_group_snapshot ON memory_versions;
CREATE TRIGGER trg_memory_version_group_snapshot BEFORE INSERT ON memory_versions
FOR EACH ROW EXECUTE FUNCTION mnemos_version_group_snapshot();
COMMIT;
