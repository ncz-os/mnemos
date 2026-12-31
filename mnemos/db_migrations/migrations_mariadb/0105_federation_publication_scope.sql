CREATE TRIGGER IF NOT EXISTS fed_journal_update_scope AFTER UPDATE OF federation_source,content,category,namespace,owner_id,permission_mode,deleted_at,archived_at,consolidated_into,metadata,verbatim_content,recall_count,last_recalled_at ON memories FOR EACH ROW
BEGIN
 IF ((OLD.federation_source IS NULL AND (OLD.namespace IS NULL OR OLD.namespace<>'vault')) OR (NEW.federation_source IS NULL AND (NEW.namespace IS NULL OR NEW.namespace<>'vault'))) AND (NOT (OLD.federation_source <=> NEW.federation_source) OR NOT (OLD.content <=> NEW.content) OR NOT (OLD.category <=> NEW.category) OR NOT (OLD.namespace <=> NEW.namespace) OR NOT (OLD.owner_id <=> NEW.owner_id) OR NOT (OLD.permission_mode <=> NEW.permission_mode) OR NOT (OLD.deleted_at <=> NEW.deleted_at) OR NOT (OLD.archived_at <=> NEW.archived_at) OR NOT (OLD.consolidated_into <=> NEW.consolidated_into) OR NOT (OLD.metadata <=> NEW.metadata) OR NOT (OLD.verbatim_content <=> NEW.verbatim_content) OR NOT (OLD.recall_count <=> NEW.recall_count) OR NOT (OLD.last_recalled_at <=> NEW.last_recalled_at)) THEN
  IF (NOT (OLD.federation_source <=> NEW.federation_source) OR NOT (OLD.content <=> NEW.content) OR NOT (OLD.category <=> NEW.category) OR NOT (OLD.namespace <=> NEW.namespace) OR NOT (OLD.owner_id <=> NEW.owner_id) OR NOT (OLD.permission_mode <=> NEW.permission_mode) OR NOT (OLD.deleted_at <=> NEW.deleted_at) OR NOT (OLD.archived_at <=> NEW.archived_at) OR NOT (OLD.consolidated_into <=> NEW.consolidated_into) OR NOT (OLD.metadata <=> NEW.metadata) OR NOT (OLD.verbatim_content <=> NEW.verbatim_content)) THEN
   DELETE FROM federation_changes WHERE memory_id = NEW.id AND seq IS NULL AND event_kind = 'metadata';
   INSERT INTO federation_changes(memory_id,changed_at,old_namespace,old_category,old_public,old_exportable,new_namespace,new_category,new_public,new_exportable,event_kind) VALUES (NEW.id,UTC_TIMESTAMP(6),OLD.namespace,OLD.category,
    CASE WHEN MOD(OLD.permission_mode,10)>=4 AND (CASE WHEN JSON_VALID(OLD.metadata) THEN JSON_EXTRACT(OLD.metadata, '$.secret_vaulted') IS NULL OR CAST(JSON_EXTRACT(OLD.metadata, '$.secret_vaulted') AS BINARY) IN ('null','false','0','0.0','""','[]','{}') ELSE COALESCE(INSTR(OLD.metadata, 'secret_vaulted'), 0) = 0 END) THEN 1 ELSE 0 END,
    CASE WHEN OLD.federation_source IS NULL AND (CASE WHEN JSON_VALID(OLD.metadata) THEN JSON_EXTRACT(OLD.metadata, '$.secret_vaulted') IS NULL OR CAST(JSON_EXTRACT(OLD.metadata, '$.secret_vaulted') AS BINARY) IN ('null','false','0','0.0','""','[]','{}') ELSE COALESCE(INSTR(OLD.metadata, 'secret_vaulted'), 0) = 0 END) AND (OLD.namespace IS NULL OR OLD.namespace<>'vault') AND OLD.deleted_at IS NULL AND OLD.archived_at IS NULL AND OLD.consolidated_into IS NULL THEN 1 ELSE 0 END,NEW.namespace,NEW.category,
    CASE WHEN MOD(NEW.permission_mode,10)>=4 AND (CASE WHEN JSON_VALID(NEW.metadata) THEN JSON_EXTRACT(NEW.metadata, '$.secret_vaulted') IS NULL OR CAST(JSON_EXTRACT(NEW.metadata, '$.secret_vaulted') AS BINARY) IN ('null','false','0','0.0','""','[]','{}') ELSE COALESCE(INSTR(NEW.metadata, 'secret_vaulted'), 0) = 0 END) THEN 1 ELSE 0 END,
    CASE WHEN NEW.federation_source IS NULL AND (CASE WHEN JSON_VALID(NEW.metadata) THEN JSON_EXTRACT(NEW.metadata, '$.secret_vaulted') IS NULL OR CAST(JSON_EXTRACT(NEW.metadata, '$.secret_vaulted') AS BINARY) IN ('null','false','0','0.0','""','[]','{}') ELSE COALESCE(INSTR(NEW.metadata, 'secret_vaulted'), 0) = 0 END) AND (NEW.namespace IS NULL OR NEW.namespace<>'vault') AND NEW.deleted_at IS NULL AND NEW.archived_at IS NULL AND NEW.consolidated_into IS NULL THEN 1 ELSE 0 END,'content');
  ELSE
   DELETE FROM federation_changes WHERE memory_id = NEW.id AND seq IS NULL AND event_kind = 'metadata';
  END IF;
 END IF;
END;
DROP TRIGGER IF EXISTS fed_journal_update;

CREATE TRIGGER IF NOT EXISTS fed_journal_insert_scope AFTER INSERT ON memories FOR EACH ROW
BEGIN
 IF (NEW.federation_source IS NULL AND (NEW.namespace IS NULL OR NEW.namespace<>'vault')) THEN
  INSERT INTO federation_changes(memory_id,changed_at,old_namespace,old_category,old_public,old_exportable,new_namespace,new_category,new_public,new_exportable,event_kind) VALUES (NEW.id,UTC_TIMESTAMP(6),NULL,NULL,0,0,NEW.namespace,NEW.category,
    CASE WHEN MOD(NEW.permission_mode,10)>=4 AND (CASE WHEN JSON_VALID(NEW.metadata) THEN JSON_EXTRACT(NEW.metadata, '$.secret_vaulted') IS NULL OR CAST(JSON_EXTRACT(NEW.metadata, '$.secret_vaulted') AS BINARY) IN ('null','false','0','0.0','""','[]','{}') ELSE COALESCE(INSTR(NEW.metadata, 'secret_vaulted'), 0) = 0 END) THEN 1 ELSE 0 END,
    CASE WHEN NEW.federation_source IS NULL AND (CASE WHEN JSON_VALID(NEW.metadata) THEN JSON_EXTRACT(NEW.metadata, '$.secret_vaulted') IS NULL OR CAST(JSON_EXTRACT(NEW.metadata, '$.secret_vaulted') AS BINARY) IN ('null','false','0','0.0','""','[]','{}') ELSE COALESCE(INSTR(NEW.metadata, 'secret_vaulted'), 0) = 0 END) AND (NEW.namespace IS NULL OR NEW.namespace<>'vault') AND NEW.deleted_at IS NULL AND NEW.archived_at IS NULL AND NEW.consolidated_into IS NULL THEN 1 ELSE 0 END,'content');
 END IF;
END;
DROP TRIGGER IF EXISTS fed_journal_insert;

CREATE TRIGGER IF NOT EXISTS fed_journal_delete_scope AFTER DELETE ON memories FOR EACH ROW
BEGIN
 IF (OLD.federation_source IS NULL AND (OLD.namespace IS NULL OR OLD.namespace<>'vault')) THEN
  INSERT INTO federation_changes(memory_id,changed_at,old_namespace,old_category,old_public,old_exportable,new_namespace,new_category,new_public,new_exportable,event_kind) VALUES (OLD.id,UTC_TIMESTAMP(6),OLD.namespace,OLD.category,
    CASE WHEN MOD(OLD.permission_mode,10)>=4 AND (CASE WHEN JSON_VALID(OLD.metadata) THEN JSON_EXTRACT(OLD.metadata, '$.secret_vaulted') IS NULL OR CAST(JSON_EXTRACT(OLD.metadata, '$.secret_vaulted') AS BINARY) IN ('null','false','0','0.0','""','[]','{}') ELSE COALESCE(INSTR(OLD.metadata, 'secret_vaulted'), 0) = 0 END) THEN 1 ELSE 0 END,
    CASE WHEN OLD.federation_source IS NULL AND (CASE WHEN JSON_VALID(OLD.metadata) THEN JSON_EXTRACT(OLD.metadata, '$.secret_vaulted') IS NULL OR CAST(JSON_EXTRACT(OLD.metadata, '$.secret_vaulted') AS BINARY) IN ('null','false','0','0.0','""','[]','{}') ELSE COALESCE(INSTR(OLD.metadata, 'secret_vaulted'), 0) = 0 END) AND (OLD.namespace IS NULL OR OLD.namespace<>'vault') AND OLD.deleted_at IS NULL AND OLD.archived_at IS NULL AND OLD.consolidated_into IS NULL THEN 1 ELSE 0 END,NULL,NULL,0,0,'content');
 END IF;
END;
DROP TRIGGER IF EXISTS fed_journal_delete;

CREATE TRIGGER IF NOT EXISTS fed_embedding_insert_scope AFTER INSERT ON memory_embeddings FOR EACH ROW
INSERT INTO federation_changes(memory_id,changed_at,old_namespace,old_category,old_public,old_exportable,new_namespace,new_category,new_public,new_exportable)
 SELECT m.id,UTC_TIMESTAMP(6),m.namespace,m.category,
 CASE WHEN MOD(m.permission_mode,10)>=4 THEN 1 ELSE 0 END,1,
 m.namespace,m.category,CASE WHEN MOD(m.permission_mode,10)>=4 THEN 1 ELSE 0 END,1
 FROM memories m WHERE m.id=NEW.memory_id AND m.federation_source IS NULL
 AND (CASE WHEN JSON_VALID(m.metadata) THEN JSON_EXTRACT(m.metadata, '$.secret_vaulted') IS NULL OR CAST(JSON_EXTRACT(m.metadata, '$.secret_vaulted') AS BINARY) IN ('null','false','0','0.0','""','[]','{}') ELSE COALESCE(INSTR(m.metadata, 'secret_vaulted'), 0) = 0 END)
 AND m.namespace<>'vault' AND m.deleted_at IS NULL AND m.archived_at IS NULL
 AND m.consolidated_into IS NULL;
DROP TRIGGER IF EXISTS fed_embedding_insert;

CREATE TRIGGER IF NOT EXISTS fed_embedding_update_scope AFTER UPDATE ON memory_embeddings FOR EACH ROW
INSERT INTO federation_changes(memory_id,changed_at,old_namespace,old_category,old_public,old_exportable,new_namespace,new_category,new_public,new_exportable)
 SELECT m.id,UTC_TIMESTAMP(6),m.namespace,m.category,
 CASE WHEN MOD(m.permission_mode,10)>=4 THEN 1 ELSE 0 END,1,
 m.namespace,m.category,CASE WHEN MOD(m.permission_mode,10)>=4 THEN 1 ELSE 0 END,1
 FROM memories m WHERE m.id=NEW.memory_id AND m.federation_source IS NULL
 AND (CASE WHEN JSON_VALID(m.metadata) THEN JSON_EXTRACT(m.metadata, '$.secret_vaulted') IS NULL OR CAST(JSON_EXTRACT(m.metadata, '$.secret_vaulted') AS BINARY) IN ('null','false','0','0.0','""','[]','{}') ELSE COALESCE(INSTR(m.metadata, 'secret_vaulted'), 0) = 0 END)
 AND m.namespace<>'vault' AND m.deleted_at IS NULL AND m.archived_at IS NULL
 AND m.consolidated_into IS NULL;
DROP TRIGGER IF EXISTS fed_embedding_update;

CREATE TRIGGER IF NOT EXISTS fed_embedding_delete_scope AFTER DELETE ON memory_embeddings FOR EACH ROW
INSERT INTO federation_changes(memory_id,changed_at,old_namespace,old_category,old_public,old_exportable,new_namespace,new_category,new_public,new_exportable)
 SELECT m.id,UTC_TIMESTAMP(6),m.namespace,m.category,
 CASE WHEN MOD(m.permission_mode,10)>=4 THEN 1 ELSE 0 END,1,
 m.namespace,m.category,CASE WHEN MOD(m.permission_mode,10)>=4 THEN 1 ELSE 0 END,1
 FROM memories m WHERE m.id=OLD.memory_id AND m.federation_source IS NULL
 AND (CASE WHEN JSON_VALID(m.metadata) THEN JSON_EXTRACT(m.metadata, '$.secret_vaulted') IS NULL OR CAST(JSON_EXTRACT(m.metadata, '$.secret_vaulted') AS BINARY) IN ('null','false','0','0.0','""','[]','{}') ELSE COALESCE(INSTR(m.metadata, 'secret_vaulted'), 0) = 0 END)
 AND m.namespace<>'vault' AND m.deleted_at IS NULL AND m.archived_at IS NULL
 AND m.consolidated_into IS NULL;
DROP TRIGGER IF EXISTS fed_embedding_delete;

SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;
START TRANSACTION;
UPDATE federation_change_clock SET value = value WHERE id = 1;
SELECT id FROM memories FOR UPDATE;
-- 0105. Evaluate publication for each side of a memory change.
-- Only sequenced events can already have reached a polling peer.
-- Queue each previously sequenced audience before clearing pending audiences.
-- A pending withdrawal survives a retry and is sequenced by the publisher.
INSERT INTO federation_changes(memory_id,changed_at,old_namespace,old_category,
                               old_public,old_exportable,new_public,new_exportable,event_kind)
SELECT p.memory_id, UTC_TIMESTAMP(6), p.audience_ns, p.audience_cat,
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
       AND CAST(w.old_namespace AS BINARY) <=> CAST(p.audience_ns AS BINARY)
       AND CAST(w.old_category AS BINARY) <=> CAST(p.audience_cat AS BINARY)
       AND (w.seq IS NULL OR w.seq >= p.seq)
 WHERE w.event_id IS NULL AND m.federation_source IS NULL
   AND (m.namespace = 'vault' OR NOT ((CASE WHEN JSON_VALID(m.metadata) THEN JSON_EXTRACT(m.metadata, '$.secret_vaulted') IS NULL OR CAST(JSON_EXTRACT(m.metadata, '$.secret_vaulted') AS BINARY) IN ('null','false','0','0.0','""','[]','{}') ELSE COALESCE(INSTR(m.metadata, 'secret_vaulted'), 0) = 0 END)))
 GROUP BY p.memory_id, p.audience_ns, p.audience_cat, CAST(p.audience_ns AS BINARY), CAST(p.audience_cat AS BINARY);

-- Preserve explicit withdrawals and the sequenced audiences queued above.
UPDATE federation_changes
   SET old_public = 0, old_exportable = 0, new_public = 0, new_exportable = 0
 WHERE seq IS NULL AND COALESCE(event_kind, 'content') <> 'withdrawal'
   AND (old_exportable = 1 OR new_exportable = 1)
   AND EXISTS (SELECT 1 FROM memories m WHERE m.id = federation_changes.memory_id
     AND m.federation_source IS NULL
     AND (m.namespace = 'vault' OR NOT ((CASE WHEN JSON_VALID(m.metadata) THEN JSON_EXTRACT(m.metadata, '$.secret_vaulted') IS NULL OR CAST(JSON_EXTRACT(m.metadata, '$.secret_vaulted') AS BINARY) IN ('null','false','0','0.0','""','[]','{}') ELSE COALESCE(INSTR(m.metadata, 'secret_vaulted'), 0) = 0 END))));

COMMIT;
