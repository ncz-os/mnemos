-- 0072: do not journal writes that cannot change federated content (Db2).
-- Mirror of migrations/0072_federation_journal_metadata_only.sql; see that
-- file and docs/FEDERATION_JOURNAL.md for the rationale and the measured
-- cause breakdown.
--
-- Db2 has no <=> operator: null-safe comparison is IS DISTINCT FROM (CLOB
-- columns compare fine on Db2 12.1; VECTOR does not, so it uses VECTOR_DISTANCE).
-- Db2 has no ELSIF: the split is computed into two INTEGER flags first and
-- branched with IF / ELSEIF. The COMPOUND statement is closed with END@ (no
-- trailing slash-protocol terminator).

ALTER TABLE federation_changes ADD COLUMN event_kind VARCHAR(16) DEFAULT 'content'@
CREATE INDEX idx_fed_changes_memory_event ON federation_changes(memory_id, event_id)@

CREATE OR REPLACE TRIGGER fed_journal_update AFTER UPDATE OF federation_source,content,category,namespace,owner_id,permission_mode,deleted_at,archived_at,consolidated_into,embedding,metadata,verbatim_content,recall_count,last_recalled_at ON memories REFERENCING OLD AS o NEW AS n FOR EACH ROW MODE DB2SQL
BEGIN ATOMIC
 DECLARE v_is_content INTEGER;
 DECLARE v_content INTEGER;
 DECLARE v_metadata INTEGER;
 SET v_content = CASE WHEN (o.federation_source IS NULL AND (o.namespace IS NULL OR o.namespace<>'vault') OR n.federation_source IS NULL AND (n.namespace IS NULL OR n.namespace<>'vault'))
                       AND (o.federation_source IS DISTINCT FROM n.federation_source
                         OR o.category IS DISTINCT FROM n.category
                         OR o.namespace IS DISTINCT FROM n.namespace
                         OR o.owner_id IS DISTINCT FROM n.owner_id
                         OR o.permission_mode IS DISTINCT FROM n.permission_mode
                         OR o.deleted_at IS DISTINCT FROM n.deleted_at
                         OR o.archived_at IS DISTINCT FROM n.archived_at
                         OR o.consolidated_into IS DISTINCT FROM n.consolidated_into
                         OR o.content IS DISTINCT FROM n.content
                         OR o.metadata IS DISTINCT FROM n.metadata
                         OR o.verbatim_content IS DISTINCT FROM n.verbatim_content
                         OR (o.embedding IS NULL AND n.embedding IS NOT NULL OR o.embedding IS NOT NULL AND n.embedding IS NULL OR o.embedding IS NOT NULL AND n.embedding IS NOT NULL AND VECTOR_DISTANCE(o.embedding,n.embedding,EUCLIDEAN) <> 0))
                      THEN 1 ELSE 0 END;
 SET v_metadata = CASE WHEN (o.federation_source IS NULL AND (o.namespace IS NULL OR o.namespace<>'vault') OR n.federation_source IS NULL AND (n.namespace IS NULL OR n.namespace<>'vault'))
                        AND v_content = 0
                        AND (o.recall_count IS DISTINCT FROM n.recall_count OR o.last_recalled_at IS DISTINCT FROM n.last_recalled_at)
                       THEN 1 ELSE 0 END;
 SET v_is_content = CASE WHEN v_content = 1 THEN 1 ELSE 0 END;

 IF v_is_content = 1 THEN
  -- A content event carries the current state, which already supersedes any
  -- pending metadata-only row for this memory: publishing both would deliver
  -- the same row twice. Absorb first, then append the single content event.
  DELETE FROM federation_changes WHERE seq IS NULL AND event_kind = 'metadata' AND memory_id = n.id;
  INSERT INTO federation_changes(memory_id,changed_at,old_namespace,old_category,old_public,old_exportable,new_namespace,new_category,new_public,new_exportable,event_kind)
   SELECT n.id,CURRENT_TIMESTAMP - CURRENT_TIMEZONE,o.namespace,o.category,CASE WHEN MOD(o.permission_mode,10)>=4 THEN 1 ELSE 0 END,CASE WHEN o.federation_source IS NULL AND (o.namespace IS NULL OR o.namespace<>'vault') AND o.deleted_at IS NULL AND o.archived_at IS NULL AND o.consolidated_into IS NULL THEN 1 ELSE 0 END,n.namespace,n.category,CASE WHEN MOD(n.permission_mode,10)>=4 THEN 1 ELSE 0 END,CASE WHEN n.federation_source IS NULL AND (n.namespace IS NULL OR n.namespace<>'vault') AND n.deleted_at IS NULL AND n.archived_at IS NULL AND n.consolidated_into IS NULL THEN 1 ELSE 0 END,'content'
   FROM SYSIBM.SYSDUMMY1;
 ELSEIF v_metadata = 1 THEN
  DELETE FROM federation_changes WHERE seq IS NULL AND event_kind = 'metadata' AND memory_id = n.id;
 END IF;
END@
