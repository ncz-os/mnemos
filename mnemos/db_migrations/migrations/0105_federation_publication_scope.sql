BEGIN;
UPDATE federation_change_clock SET value = value WHERE id = 1;
LOCK TABLE memories IN SHARE ROW EXCLUSIVE MODE;

-- 0105. Evaluate publication for each side of a memory change.
-- Only sequenced events can already have reached a polling peer.
-- Queue each previously sequenced audience before clearing pending audiences.
-- A pending withdrawal survives a retry and is sequenced by the publisher.
INSERT INTO federation_changes(memory_id,changed_at,old_namespace,old_category,
                               old_public,old_exportable,new_public,new_exportable,event_kind)
SELECT p.memory_id, clock_timestamp(), p.audience_ns, p.audience_cat,
       MAX(p.was_public), 1, 0, 0, 'withdrawal'
  FROM (
    SELECT memory_id, seq, new_namespace AS audience_ns, new_category AS audience_cat, new_public AS was_public
      FROM federation_changes WHERE seq IS NOT NULL AND new_exportable = 1
    UNION ALL
    SELECT memory_id, seq, old_namespace, old_category, old_public
      FROM federation_changes WHERE seq IS NOT NULL AND old_exportable = 1
  ) p
  JOIN memories m ON m.id = p.memory_id
  LEFT JOIN federation_changes w ON w.memory_id = p.memory_id AND w.event_kind = 'withdrawal'
       AND w.old_exportable = 1 AND w.old_public >= p.was_public
       AND (w.old_namespace = p.audience_ns OR (w.old_namespace IS NULL AND p.audience_ns IS NULL))
       AND (w.old_category = p.audience_cat OR (w.old_category IS NULL AND p.audience_cat IS NULL))
       AND (w.seq IS NULL OR w.seq >= p.seq)
 WHERE w.event_id IS NULL AND m.federation_source IS NULL
   AND (m.namespace = 'vault' OR NOT (COALESCE(m.metadata::jsonb -> 'secret_vaulted', 'null'::jsonb) IN ('null'::jsonb, 'false'::jsonb, '0'::jsonb, '""'::jsonb, '[]'::jsonb, '{}'::jsonb)))
 GROUP BY p.memory_id, p.audience_ns, p.audience_cat;

-- Preserve explicit withdrawals and the sequenced audiences queued above.
UPDATE federation_changes
   SET old_public = 0, old_exportable = 0, new_public = 0, new_exportable = 0
 WHERE seq IS NULL AND COALESCE(event_kind, 'content') <> 'withdrawal'
   AND (old_exportable = 1 OR new_exportable = 1)
   AND EXISTS (SELECT 1 FROM memories m WHERE m.id = federation_changes.memory_id
     AND m.federation_source IS NULL
     AND (m.namespace = 'vault' OR NOT (COALESCE(m.metadata::jsonb -> 'secret_vaulted', 'null'::jsonb) IN ('null'::jsonb, 'false'::jsonb, '0'::jsonb, '""'::jsonb, '[]'::jsonb, '{}'::jsonb))));

-- Evaluate publication scope when each memory changes.
CREATE OR REPLACE FUNCTION fed_journal_insert_fn() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF (NEW.federation_source IS NULL AND (NEW.namespace IS NULL OR NEW.namespace<>'vault')) THEN
 INSERT INTO federation_changes(memory_id,changed_at,old_namespace,old_category,old_public,old_exportable,new_namespace,new_category,new_public,new_exportable,event_kind) VALUES(NEW.id,clock_timestamp(),NULL,NULL,0,0,NEW.namespace,NEW.category,
    CASE WHEN MOD(NEW.permission_mode,10)>=4 AND COALESCE(NEW.metadata::jsonb -> 'secret_vaulted', 'null'::jsonb) IN ('null'::jsonb, 'false'::jsonb, '0'::jsonb, '""'::jsonb, '[]'::jsonb, '{}'::jsonb) THEN 1 ELSE 0 END,
    CASE WHEN NEW.federation_source IS NULL AND COALESCE(NEW.metadata::jsonb -> 'secret_vaulted', 'null'::jsonb) IN ('null'::jsonb, 'false'::jsonb, '0'::jsonb, '""'::jsonb, '[]'::jsonb, '{}'::jsonb) AND (NEW.namespace IS NULL OR NEW.namespace<>'vault') AND NEW.deleted_at IS NULL AND NEW.archived_at IS NULL AND NEW.consolidated_into IS NULL THEN 1 ELSE 0 END,'content');
 END IF;
 RETURN NULL;
END;
$$;

CREATE OR REPLACE FUNCTION fed_journal_update_fn() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
 content_changed BOOLEAN;
BEGIN
 IF ((OLD.federation_source IS NULL AND (OLD.namespace IS NULL OR OLD.namespace<>'vault')) OR (NEW.federation_source IS NULL AND (NEW.namespace IS NULL OR NEW.namespace<>'vault'))) AND (OLD.federation_source::text IS DISTINCT FROM NEW.federation_source::text OR OLD.content::text IS DISTINCT FROM NEW.content::text OR OLD.category::text IS DISTINCT FROM NEW.category::text OR OLD.namespace::text IS DISTINCT FROM NEW.namespace::text OR OLD.owner_id::text IS DISTINCT FROM NEW.owner_id::text OR OLD.permission_mode::text IS DISTINCT FROM NEW.permission_mode::text OR OLD.deleted_at::text IS DISTINCT FROM NEW.deleted_at::text OR OLD.archived_at::text IS DISTINCT FROM NEW.archived_at::text OR OLD.consolidated_into::text IS DISTINCT FROM NEW.consolidated_into::text OR OLD.embedding::text IS DISTINCT FROM NEW.embedding::text OR OLD.metadata::text IS DISTINCT FROM NEW.metadata::text OR OLD.verbatim_content::text IS DISTINCT FROM NEW.verbatim_content::text OR OLD.recall_count::text IS DISTINCT FROM NEW.recall_count::text OR OLD.last_recalled_at::text IS DISTINCT FROM NEW.last_recalled_at::text) THEN
 content_changed := (OLD.federation_source::text IS DISTINCT FROM NEW.federation_source::text OR OLD.content::text IS DISTINCT FROM NEW.content::text OR OLD.category::text IS DISTINCT FROM NEW.category::text OR OLD.namespace::text IS DISTINCT FROM NEW.namespace::text OR OLD.owner_id::text IS DISTINCT FROM NEW.owner_id::text OR OLD.permission_mode::text IS DISTINCT FROM NEW.permission_mode::text OR OLD.deleted_at::text IS DISTINCT FROM NEW.deleted_at::text OR OLD.archived_at::text IS DISTINCT FROM NEW.archived_at::text OR OLD.consolidated_into::text IS DISTINCT FROM NEW.consolidated_into::text OR OLD.embedding::text IS DISTINCT FROM NEW.embedding::text OR OLD.metadata::text IS DISTINCT FROM NEW.metadata::text OR OLD.verbatim_content::text IS DISTINCT FROM NEW.verbatim_content::text);
 IF content_changed THEN
  DELETE FROM federation_changes WHERE memory_id = NEW.id AND seq IS NULL AND event_kind = 'metadata';
  INSERT INTO federation_changes(memory_id,changed_at,old_namespace,old_category,old_public,old_exportable,new_namespace,new_category,new_public,new_exportable,event_kind) VALUES(NEW.id,clock_timestamp(),OLD.namespace,OLD.category,
    CASE WHEN MOD(OLD.permission_mode,10)>=4 AND COALESCE(OLD.metadata::jsonb -> 'secret_vaulted', 'null'::jsonb) IN ('null'::jsonb, 'false'::jsonb, '0'::jsonb, '""'::jsonb, '[]'::jsonb, '{}'::jsonb) THEN 1 ELSE 0 END,
    CASE WHEN OLD.federation_source IS NULL AND COALESCE(OLD.metadata::jsonb -> 'secret_vaulted', 'null'::jsonb) IN ('null'::jsonb, 'false'::jsonb, '0'::jsonb, '""'::jsonb, '[]'::jsonb, '{}'::jsonb) AND (OLD.namespace IS NULL OR OLD.namespace<>'vault') AND OLD.deleted_at IS NULL AND OLD.archived_at IS NULL AND OLD.consolidated_into IS NULL THEN 1 ELSE 0 END,NEW.namespace,NEW.category,
    CASE WHEN MOD(NEW.permission_mode,10)>=4 AND COALESCE(NEW.metadata::jsonb -> 'secret_vaulted', 'null'::jsonb) IN ('null'::jsonb, 'false'::jsonb, '0'::jsonb, '""'::jsonb, '[]'::jsonb, '{}'::jsonb) THEN 1 ELSE 0 END,
    CASE WHEN NEW.federation_source IS NULL AND COALESCE(NEW.metadata::jsonb -> 'secret_vaulted', 'null'::jsonb) IN ('null'::jsonb, 'false'::jsonb, '0'::jsonb, '""'::jsonb, '[]'::jsonb, '{}'::jsonb) AND (NEW.namespace IS NULL OR NEW.namespace<>'vault') AND NEW.deleted_at IS NULL AND NEW.archived_at IS NULL AND NEW.consolidated_into IS NULL THEN 1 ELSE 0 END,'content');
 ELSE
  DELETE FROM federation_changes WHERE memory_id = NEW.id AND seq IS NULL AND event_kind = 'metadata';
 END IF;
 END IF;
 RETURN NULL;
END;
$$;

CREATE OR REPLACE FUNCTION fed_journal_delete_fn() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF (OLD.federation_source IS NULL AND (OLD.namespace IS NULL OR OLD.namespace<>'vault')) THEN
 INSERT INTO federation_changes(memory_id,changed_at,old_namespace,old_category,old_public,old_exportable,new_namespace,new_category,new_public,new_exportable,event_kind) VALUES(OLD.id,clock_timestamp(),OLD.namespace,OLD.category,
    CASE WHEN MOD(OLD.permission_mode,10)>=4 AND COALESCE(OLD.metadata::jsonb -> 'secret_vaulted', 'null'::jsonb) IN ('null'::jsonb, 'false'::jsonb, '0'::jsonb, '""'::jsonb, '[]'::jsonb, '{}'::jsonb) THEN 1 ELSE 0 END,
    CASE WHEN OLD.federation_source IS NULL AND COALESCE(OLD.metadata::jsonb -> 'secret_vaulted', 'null'::jsonb) IN ('null'::jsonb, 'false'::jsonb, '0'::jsonb, '""'::jsonb, '[]'::jsonb, '{}'::jsonb) AND (OLD.namespace IS NULL OR OLD.namespace<>'vault') AND OLD.deleted_at IS NULL AND OLD.archived_at IS NULL AND OLD.consolidated_into IS NULL THEN 1 ELSE 0 END,NULL,NULL,0,0,'content');
 END IF;
 RETURN NULL;
END;
$$;

DROP TRIGGER IF EXISTS fed_journal_insert ON memories;
CREATE TRIGGER fed_journal_insert AFTER INSERT ON memories FOR EACH ROW EXECUTE FUNCTION fed_journal_insert_fn();
DROP TRIGGER IF EXISTS fed_journal_update ON memories;
CREATE TRIGGER fed_journal_update AFTER UPDATE ON memories FOR EACH ROW EXECUTE FUNCTION fed_journal_update_fn();
DROP TRIGGER IF EXISTS fed_journal_delete ON memories;
CREATE TRIGGER fed_journal_delete AFTER DELETE ON memories FOR EACH ROW EXECUTE FUNCTION fed_journal_delete_fn();
COMMIT;
