-- 0074: final federation journal trigger shape for MariaDB nodes that keep
-- canonical vectors in the memory_embeddings join table.
--
-- MariaDB has no memories.embedding column, so 0072's update trigger (which
-- compares OLD.embedding/NEW.embedding) never fires here. This migration
-- provisions the event_kind column and its index (the MariaDB ordered runner
-- does not replay migrations_mysql/0072), applies the 0072 trigger shape
-- minus the embedding comparison, and reinstates the memory_embeddings
-- triggers that cover explicit vector mutations.
--
-- 0072 contract (all dialects): event_kind distinguishes published rows.
-- Content events are inserted with event_kind='content'; metadata-only writes
-- append NOTHING (the inner ELSE branch deletes pending metadata rows left by
-- pre-0072 nodes, then inserts nothing). The trigger never writes
-- event_kind='metadata' — that value exists only for legacy/pending rows
-- that the absorption DELETE cleans up.
--
-- Every statement is replay-safe (IF NOT EXISTS / DROP IF EXISTS), so this
-- file can be applied whether or not the inline provisioning path in
-- MariadbBackend.open() has already done the work.

ALTER TABLE federation_changes ADD COLUMN IF NOT EXISTS event_kind VARCHAR(16) COLLATE utf8mb4_unicode_ci DEFAULT 'content';

CREATE INDEX IF NOT EXISTS idx_fed_changes_memory_event ON federation_changes(memory_id, event_id);

DROP TRIGGER IF EXISTS fed_journal_update;
CREATE TRIGGER fed_journal_update AFTER UPDATE OF federation_source,content,category,namespace,owner_id,permission_mode,deleted_at,archived_at,consolidated_into,metadata,verbatim_content,recall_count,last_recalled_at ON memories FOR EACH ROW
BEGIN
 IF ((OLD.federation_source IS NULL AND (OLD.namespace IS NULL OR OLD.namespace<>'vault')) OR (NEW.federation_source IS NULL AND (NEW.namespace IS NULL OR NEW.namespace<>'vault'))) AND (NOT (OLD.federation_source <=> NEW.federation_source) OR NOT (OLD.content <=> NEW.content) OR NOT (OLD.category <=> NEW.category) OR NOT (OLD.namespace <=> NEW.namespace) OR NOT (OLD.owner_id <=> NEW.owner_id) OR NOT (OLD.permission_mode <=> NEW.permission_mode) OR NOT (OLD.deleted_at <=> NEW.deleted_at) OR NOT (OLD.archived_at <=> NEW.archived_at) OR NOT (OLD.consolidated_into <=> NEW.consolidated_into) OR NOT (OLD.metadata <=> NEW.metadata) OR NOT (OLD.verbatim_content <=> NEW.verbatim_content) OR NOT (OLD.recall_count <=> NEW.recall_count) OR NOT (OLD.last_recalled_at <=> NEW.last_recalled_at)) THEN
  IF (NOT (OLD.federation_source <=> NEW.federation_source) OR NOT (OLD.content <=> NEW.content) OR NOT (OLD.category <=> NEW.category) OR NOT (OLD.namespace <=> NEW.namespace) OR NOT (OLD.owner_id <=> NEW.owner_id) OR NOT (OLD.permission_mode <=> NEW.permission_mode) OR NOT (OLD.deleted_at <=> NEW.deleted_at) OR NOT (OLD.archived_at <=> NEW.archived_at) OR NOT (OLD.consolidated_into <=> NEW.consolidated_into) OR NOT (OLD.metadata <=> NEW.metadata) OR NOT (OLD.verbatim_content <=> NEW.verbatim_content)) THEN
   -- A content event carries the current state, which already supersedes any
   -- pending metadata-only row for this memory: publishing both would deliver
   -- the same row twice. Absorb first, then append the single content event.
   DELETE FROM federation_changes WHERE memory_id = NEW.id AND seq IS NULL AND event_kind = 'metadata';
   INSERT INTO federation_changes(memory_id,changed_at,old_namespace,old_category,old_public,old_exportable,new_namespace,new_category,new_public,new_exportable,event_kind) VALUES (NEW.id,UTC_TIMESTAMP(6),OLD.namespace,OLD.category,CASE WHEN MOD(OLD.permission_mode,10)>=4 THEN 1 ELSE 0 END,CASE WHEN OLD.federation_source IS NULL AND (OLD.namespace IS NULL OR OLD.namespace<>'vault') AND OLD.deleted_at IS NULL AND OLD.archived_at IS NULL AND OLD.consolidated_into IS NULL THEN 1 ELSE 0 END,NEW.namespace,NEW.category,CASE WHEN MOD(NEW.permission_mode,10)>=4 THEN 1 ELSE 0 END,CASE WHEN NEW.federation_source IS NULL AND (NEW.namespace IS NULL OR NEW.namespace<>'vault') AND NEW.deleted_at IS NULL AND NEW.archived_at IS NULL AND NEW.consolidated_into IS NULL THEN 1 ELSE 0 END,'content');
  ELSE
   DELETE FROM federation_changes WHERE memory_id = NEW.id AND seq IS NULL AND event_kind = 'metadata';
  END IF;
 END IF;
END;

-- Inserts and deletes always carry content.
DROP TRIGGER IF EXISTS fed_journal_insert;
CREATE TRIGGER fed_journal_insert AFTER INSERT ON memories FOR EACH ROW
BEGIN
 IF (NEW.federation_source IS NULL AND (NEW.namespace IS NULL OR NEW.namespace<>'vault')) THEN
  INSERT INTO federation_changes(memory_id,changed_at,old_namespace,old_category,old_public,old_exportable,new_namespace,new_category,new_public,new_exportable,event_kind) VALUES (NEW.id,UTC_TIMESTAMP(6),NULL,NULL,0,0,NEW.namespace,NEW.category,CASE WHEN MOD(NEW.permission_mode,10)>=4 THEN 1 ELSE 0 END,CASE WHEN NEW.federation_source IS NULL AND (NEW.namespace IS NULL OR NEW.namespace<>'vault') AND NEW.deleted_at IS NULL AND NEW.archived_at IS NULL AND NEW.consolidated_into IS NULL THEN 1 ELSE 0 END,'content');
 END IF;
END;

DROP TRIGGER IF EXISTS fed_journal_delete;
CREATE TRIGGER fed_journal_delete AFTER DELETE ON memories FOR EACH ROW
BEGIN
 IF (OLD.federation_source IS NULL AND (OLD.namespace IS NULL OR OLD.namespace<>'vault')) THEN
  INSERT INTO federation_changes(memory_id,changed_at,old_namespace,old_category,old_public,old_exportable,new_namespace,new_category,new_public,new_exportable,event_kind) VALUES (OLD.id,UTC_TIMESTAMP(6),OLD.namespace,OLD.category,CASE WHEN MOD(OLD.permission_mode,10)>=4 THEN 1 ELSE 0 END,CASE WHEN OLD.federation_source IS NULL AND (OLD.namespace IS NULL OR OLD.namespace<>'vault') AND OLD.deleted_at IS NULL AND OLD.archived_at IS NULL AND OLD.consolidated_into IS NULL THEN 1 ELSE 0 END,NULL,NULL,0,0,'content');
 END IF;
END;

-- The memories triggers above never see embedding writes (the column does not
-- exist); these cover explicit vector mutations on the join table.
DROP TRIGGER IF EXISTS fed_embedding_insert;
CREATE TRIGGER fed_embedding_insert AFTER INSERT ON memory_embeddings FOR EACH ROW
INSERT INTO federation_changes(memory_id,changed_at,old_namespace,old_category,old_public,old_exportable,new_namespace,new_category,new_public,new_exportable)
 SELECT m.id,UTC_TIMESTAMP(6),m.namespace,m.category,
 CASE WHEN MOD(m.permission_mode,10)>=4 THEN 1 ELSE 0 END,1,
 m.namespace,m.category,CASE WHEN MOD(m.permission_mode,10)>=4 THEN 1 ELSE 0 END,1
 FROM memories m WHERE m.id=NEW.memory_id AND m.federation_source IS NULL
 AND m.namespace<>'vault' AND m.deleted_at IS NULL AND m.archived_at IS NULL
 AND m.consolidated_into IS NULL;

DROP TRIGGER IF EXISTS fed_embedding_update;
CREATE TRIGGER fed_embedding_update AFTER UPDATE ON memory_embeddings FOR EACH ROW
INSERT INTO federation_changes(memory_id,changed_at,old_namespace,old_category,old_public,old_exportable,new_namespace,new_category,new_public,new_exportable)
 SELECT m.id,UTC_TIMESTAMP(6),m.namespace,m.category,
 CASE WHEN MOD(m.permission_mode,10)>=4 THEN 1 ELSE 0 END,1,
 m.namespace,m.category,CASE WHEN MOD(m.permission_mode,10)>=4 THEN 1 ELSE 0 END,1
 FROM memories m WHERE m.id=NEW.memory_id AND m.federation_source IS NULL
 AND m.namespace<>'vault' AND m.deleted_at IS NULL AND m.archived_at IS NULL
 AND m.consolidated_into IS NULL;

DROP TRIGGER IF EXISTS fed_embedding_delete;
CREATE TRIGGER fed_embedding_delete AFTER DELETE ON memory_embeddings FOR EACH ROW
INSERT INTO federation_changes(memory_id,changed_at,old_namespace,old_category,old_public,old_exportable,new_namespace,new_category,new_public,new_exportable)
 SELECT m.id,UTC_TIMESTAMP(6),m.namespace,m.category,
 CASE WHEN MOD(m.permission_mode,10)>=4 THEN 1 ELSE 0 END,1,
 m.namespace,m.category,CASE WHEN MOD(m.permission_mode,10)>=4 THEN 1 ELSE 0 END,1
 FROM memories m WHERE m.id=OLD.memory_id AND m.federation_source IS NULL
 AND m.namespace<>'vault' AND m.deleted_at IS NULL AND m.archived_at IS NULL
 AND m.consolidated_into IS NULL;
