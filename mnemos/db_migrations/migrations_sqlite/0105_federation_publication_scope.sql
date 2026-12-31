BEGIN IMMEDIATE;

-- 0105. Evaluate publication for each side of a memory change.
-- Only sequenced events can already have reached a polling peer.
-- Queue each previously sequenced audience before clearing pending audiences.
-- A pending withdrawal survives a retry and is sequenced by the publisher.
INSERT INTO federation_changes(memory_id,changed_at,old_namespace,old_category,
                               old_public,old_exportable,new_public,new_exportable,event_kind)
SELECT p.memory_id, strftime('%Y-%m-%dT%H:%M:%f+00:00','now'), p.audience_ns, p.audience_cat,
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
   AND (m.namespace = 'vault' OR NOT ((CASE WHEN JSON_VALID(m.metadata) THEN CASE JSON_TYPE(m.metadata, '$.secret_vaulted') WHEN 'array' THEN JSON(JSON_EXTRACT(m.metadata, '$.secret_vaulted')) = '[]' WHEN 'object' THEN JSON(JSON_EXTRACT(m.metadata, '$.secret_vaulted')) = '{}' ELSE COALESCE(JSON_EXTRACT(m.metadata, '$.secret_vaulted'), 0) IN (0, '') END ELSE COALESCE(INSTR(m.metadata, 'secret_vaulted'), 0) = 0 END)))
 GROUP BY p.memory_id, p.audience_ns, p.audience_cat;

-- Preserve explicit withdrawals and the sequenced audiences queued above.
UPDATE federation_changes
   SET old_public = 0, old_exportable = 0, new_public = 0, new_exportable = 0
 WHERE seq IS NULL AND COALESCE(event_kind, 'content') <> 'withdrawal'
   AND (old_exportable = 1 OR new_exportable = 1)
   AND EXISTS (SELECT 1 FROM memories m WHERE m.id = federation_changes.memory_id
     AND m.federation_source IS NULL
     AND (m.namespace = 'vault' OR NOT ((CASE WHEN JSON_VALID(m.metadata) THEN CASE JSON_TYPE(m.metadata, '$.secret_vaulted') WHEN 'array' THEN JSON(JSON_EXTRACT(m.metadata, '$.secret_vaulted')) = '[]' WHEN 'object' THEN JSON(JSON_EXTRACT(m.metadata, '$.secret_vaulted')) = '{}' ELSE COALESCE(JSON_EXTRACT(m.metadata, '$.secret_vaulted'), 0) IN (0, '') END ELSE COALESCE(INSTR(m.metadata, 'secret_vaulted'), 0) = 0 END))));

-- Evaluate publication scope when each memory changes.
DROP TRIGGER IF EXISTS fed_journal_update;
DROP TRIGGER IF EXISTS fed_journal_update_content;
DROP TRIGGER IF EXISTS fed_journal_update_metadata;

CREATE TRIGGER fed_journal_update_content AFTER UPDATE OF federation_source,content,category,namespace,owner_id,permission_mode,deleted_at,archived_at,consolidated_into,embedding,metadata,verbatim_content ON memories
WHEN ((OLD.federation_source IS NULL AND (OLD.namespace IS NULL OR OLD.namespace<>'vault'))
   OR (NEW.federation_source IS NULL AND (NEW.namespace IS NULL OR NEW.namespace<>'vault')))
 AND (OLD.federation_source IS NOT NEW.federation_source
   OR OLD.content IS NOT NEW.content
   OR OLD.category IS NOT NEW.category
   OR OLD.namespace IS NOT NEW.namespace
   OR OLD.owner_id IS NOT NEW.owner_id
   OR OLD.permission_mode IS NOT NEW.permission_mode
   OR OLD.deleted_at IS NOT NEW.deleted_at
   OR OLD.archived_at IS NOT NEW.archived_at
   OR OLD.consolidated_into IS NOT NEW.consolidated_into
   OR OLD.embedding IS NOT NEW.embedding
   OR OLD.metadata IS NOT NEW.metadata
   OR OLD.verbatim_content IS NOT NEW.verbatim_content)
BEGIN
 INSERT INTO federation_changes(memory_id,changed_at,old_namespace,old_category,old_public,old_exportable,new_namespace,new_category,new_public,new_exportable,event_kind) SELECT NEW.id,strftime('%Y-%m-%dT%H:%M:%f+00:00','now'),OLD.namespace,OLD.category,
    CASE WHEN (OLD.permission_mode % 10)>=4 AND (CASE WHEN JSON_VALID(OLD.metadata) THEN CASE JSON_TYPE(OLD.metadata, '$.secret_vaulted') WHEN 'array' THEN JSON(JSON_EXTRACT(OLD.metadata, '$.secret_vaulted')) = '[]' WHEN 'object' THEN JSON(JSON_EXTRACT(OLD.metadata, '$.secret_vaulted')) = '{}' ELSE COALESCE(JSON_EXTRACT(OLD.metadata, '$.secret_vaulted'), 0) IN (0, '') END ELSE COALESCE(INSTR(OLD.metadata, 'secret_vaulted'), 0) = 0 END) THEN 1 ELSE 0 END,
    CASE WHEN OLD.federation_source IS NULL AND (CASE WHEN JSON_VALID(OLD.metadata) THEN CASE JSON_TYPE(OLD.metadata, '$.secret_vaulted') WHEN 'array' THEN JSON(JSON_EXTRACT(OLD.metadata, '$.secret_vaulted')) = '[]' WHEN 'object' THEN JSON(JSON_EXTRACT(OLD.metadata, '$.secret_vaulted')) = '{}' ELSE COALESCE(JSON_EXTRACT(OLD.metadata, '$.secret_vaulted'), 0) IN (0, '') END ELSE COALESCE(INSTR(OLD.metadata, 'secret_vaulted'), 0) = 0 END) AND (OLD.namespace IS NULL OR OLD.namespace<>'vault') AND OLD.deleted_at IS NULL AND OLD.archived_at IS NULL AND OLD.consolidated_into IS NULL THEN 1 ELSE 0 END,NEW.namespace,NEW.category,
    CASE WHEN (NEW.permission_mode % 10)>=4 AND (CASE WHEN JSON_VALID(NEW.metadata) THEN CASE JSON_TYPE(NEW.metadata, '$.secret_vaulted') WHEN 'array' THEN JSON(JSON_EXTRACT(NEW.metadata, '$.secret_vaulted')) = '[]' WHEN 'object' THEN JSON(JSON_EXTRACT(NEW.metadata, '$.secret_vaulted')) = '{}' ELSE COALESCE(JSON_EXTRACT(NEW.metadata, '$.secret_vaulted'), 0) IN (0, '') END ELSE COALESCE(INSTR(NEW.metadata, 'secret_vaulted'), 0) = 0 END) THEN 1 ELSE 0 END,
    CASE WHEN NEW.federation_source IS NULL AND (CASE WHEN JSON_VALID(NEW.metadata) THEN CASE JSON_TYPE(NEW.metadata, '$.secret_vaulted') WHEN 'array' THEN JSON(JSON_EXTRACT(NEW.metadata, '$.secret_vaulted')) = '[]' WHEN 'object' THEN JSON(JSON_EXTRACT(NEW.metadata, '$.secret_vaulted')) = '{}' ELSE COALESCE(JSON_EXTRACT(NEW.metadata, '$.secret_vaulted'), 0) IN (0, '') END ELSE COALESCE(INSTR(NEW.metadata, 'secret_vaulted'), 0) = 0 END) AND (NEW.namespace IS NULL OR NEW.namespace<>'vault') AND NEW.deleted_at IS NULL AND NEW.archived_at IS NULL AND NEW.consolidated_into IS NULL THEN 1 ELSE 0 END,'content';
END;

CREATE TRIGGER fed_journal_update_metadata AFTER UPDATE OF recall_count,last_recalled_at ON memories
WHEN ((OLD.federation_source IS NULL AND (OLD.namespace IS NULL OR OLD.namespace<>'vault'))
   OR (NEW.federation_source IS NULL AND (NEW.namespace IS NULL OR NEW.namespace<>'vault')))
 AND (OLD.recall_count IS NOT NEW.recall_count
   OR OLD.last_recalled_at IS NOT NEW.last_recalled_at)
 AND NOT (OLD.federation_source IS NOT NEW.federation_source
   OR OLD.content IS NOT NEW.content
   OR OLD.category IS NOT NEW.category
   OR OLD.namespace IS NOT NEW.namespace
   OR OLD.owner_id IS NOT NEW.owner_id
   OR OLD.permission_mode IS NOT NEW.permission_mode
   OR OLD.deleted_at IS NOT NEW.deleted_at
   OR OLD.archived_at IS NOT NEW.archived_at
   OR OLD.consolidated_into IS NOT NEW.consolidated_into
   OR OLD.embedding IS NOT NEW.embedding
   OR OLD.metadata IS NOT NEW.metadata
   OR OLD.verbatim_content IS NOT NEW.verbatim_content)
BEGIN
 DELETE FROM federation_changes
  WHERE memory_id = NEW.id AND seq IS NULL AND event_kind = 'metadata';
END;

DROP TRIGGER IF EXISTS fed_journal_insert;
CREATE TRIGGER fed_journal_insert AFTER INSERT ON memories WHEN (NEW.federation_source IS NULL AND (NEW.namespace IS NULL OR NEW.namespace<>'vault'))
BEGIN
 INSERT INTO federation_changes(memory_id,changed_at,old_namespace,old_category,old_public,old_exportable,new_namespace,new_category,new_public,new_exportable,event_kind) SELECT NEW.id,strftime('%Y-%m-%dT%H:%M:%f+00:00','now'),NULL,NULL,0,0,NEW.namespace,NEW.category,
    CASE WHEN (NEW.permission_mode % 10)>=4 AND (CASE WHEN JSON_VALID(NEW.metadata) THEN CASE JSON_TYPE(NEW.metadata, '$.secret_vaulted') WHEN 'array' THEN JSON(JSON_EXTRACT(NEW.metadata, '$.secret_vaulted')) = '[]' WHEN 'object' THEN JSON(JSON_EXTRACT(NEW.metadata, '$.secret_vaulted')) = '{}' ELSE COALESCE(JSON_EXTRACT(NEW.metadata, '$.secret_vaulted'), 0) IN (0, '') END ELSE COALESCE(INSTR(NEW.metadata, 'secret_vaulted'), 0) = 0 END) THEN 1 ELSE 0 END,
    CASE WHEN NEW.federation_source IS NULL AND (CASE WHEN JSON_VALID(NEW.metadata) THEN CASE JSON_TYPE(NEW.metadata, '$.secret_vaulted') WHEN 'array' THEN JSON(JSON_EXTRACT(NEW.metadata, '$.secret_vaulted')) = '[]' WHEN 'object' THEN JSON(JSON_EXTRACT(NEW.metadata, '$.secret_vaulted')) = '{}' ELSE COALESCE(JSON_EXTRACT(NEW.metadata, '$.secret_vaulted'), 0) IN (0, '') END ELSE COALESCE(INSTR(NEW.metadata, 'secret_vaulted'), 0) = 0 END) AND (NEW.namespace IS NULL OR NEW.namespace<>'vault') AND NEW.deleted_at IS NULL AND NEW.archived_at IS NULL AND NEW.consolidated_into IS NULL THEN 1 ELSE 0 END,'content';
END;
DROP TRIGGER IF EXISTS fed_journal_delete;
CREATE TRIGGER fed_journal_delete AFTER DELETE ON memories WHEN (OLD.federation_source IS NULL AND (OLD.namespace IS NULL OR OLD.namespace<>'vault'))
BEGIN
 INSERT INTO federation_changes(memory_id,changed_at,old_namespace,old_category,old_public,old_exportable,new_namespace,new_category,new_public,new_exportable,event_kind) SELECT OLD.id,strftime('%Y-%m-%dT%H:%M:%f+00:00','now'),OLD.namespace,OLD.category,
    CASE WHEN (OLD.permission_mode % 10)>=4 AND (CASE WHEN JSON_VALID(OLD.metadata) THEN CASE JSON_TYPE(OLD.metadata, '$.secret_vaulted') WHEN 'array' THEN JSON(JSON_EXTRACT(OLD.metadata, '$.secret_vaulted')) = '[]' WHEN 'object' THEN JSON(JSON_EXTRACT(OLD.metadata, '$.secret_vaulted')) = '{}' ELSE COALESCE(JSON_EXTRACT(OLD.metadata, '$.secret_vaulted'), 0) IN (0, '') END ELSE COALESCE(INSTR(OLD.metadata, 'secret_vaulted'), 0) = 0 END) THEN 1 ELSE 0 END,
    CASE WHEN OLD.federation_source IS NULL AND (CASE WHEN JSON_VALID(OLD.metadata) THEN CASE JSON_TYPE(OLD.metadata, '$.secret_vaulted') WHEN 'array' THEN JSON(JSON_EXTRACT(OLD.metadata, '$.secret_vaulted')) = '[]' WHEN 'object' THEN JSON(JSON_EXTRACT(OLD.metadata, '$.secret_vaulted')) = '{}' ELSE COALESCE(JSON_EXTRACT(OLD.metadata, '$.secret_vaulted'), 0) IN (0, '') END ELSE COALESCE(INSTR(OLD.metadata, 'secret_vaulted'), 0) = 0 END) AND (OLD.namespace IS NULL OR OLD.namespace<>'vault') AND OLD.deleted_at IS NULL AND OLD.archived_at IS NULL AND OLD.consolidated_into IS NULL THEN 1 ELSE 0 END,NULL,NULL,0,0,'content';
END;
COMMIT;
