-- 0074: apply the MariaDB-specific embedding triggers on MySQL nodes that
-- use the separate-embeddings layout (migrations_mysql).
--
-- MariaDB stores canonical vectors in the memory_embeddings join table rather
-- than in memories.embedding. When a MySQL/MariaDB node is provisioned with
-- separate_embeddings=True the memories table has no embedding column, so
-- 0062/0068/0072's embedding comparison is stripped from the main journal
-- triggers (see the separate_embeddings path in _ensure_mysql_federation_journal).
-- The shared helper file (mariadb_helpers/federation_journal_mariadb_embeddings.sql)
-- defines the three memory_embeddings triggers that cover explicit vector
-- mutations; this migration applies that same helper on existing databases
-- via an ordered runner, matching what fresh nodes get from the inline path.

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
