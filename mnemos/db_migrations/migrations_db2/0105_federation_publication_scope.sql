--#SET TERMINATOR @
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
  DELETE FROM federation_changes WHERE seq IS NULL AND event_kind = 'metadata' AND memory_id = n.id;
  INSERT INTO federation_changes(memory_id,changed_at,old_namespace,old_category,old_public,old_exportable,new_namespace,new_category,new_public,new_exportable,event_kind)
   SELECT n.id,CURRENT_TIMESTAMP - CURRENT_TIMEZONE,o.namespace,o.category,
    CASE WHEN MOD(o.permission_mode,10)>=4 AND (o.metadata IS NULL OR COALESCE(JSON_QUERY(o.metadata, '$.secret_vaulted' RETURNING VARCHAR(4000) WITH UNCONDITIONAL ARRAY WRAPPER EMPTY ARRAY ON EMPTY NULL ON ERROR), '[true]') IN ('[]','[null]','[false]','[0]','[0.0]','[""]','[[]]','[{}]')) THEN 1 ELSE 0 END,
    CASE WHEN o.federation_source IS NULL AND (o.metadata IS NULL OR COALESCE(JSON_QUERY(o.metadata, '$.secret_vaulted' RETURNING VARCHAR(4000) WITH UNCONDITIONAL ARRAY WRAPPER EMPTY ARRAY ON EMPTY NULL ON ERROR), '[true]') IN ('[]','[null]','[false]','[0]','[0.0]','[""]','[[]]','[{}]')) AND (o.namespace IS NULL OR o.namespace<>'vault') AND o.deleted_at IS NULL AND o.archived_at IS NULL AND o.consolidated_into IS NULL THEN 1 ELSE 0 END,n.namespace,n.category,
    CASE WHEN MOD(n.permission_mode,10)>=4 AND (n.metadata IS NULL OR COALESCE(JSON_QUERY(n.metadata, '$.secret_vaulted' RETURNING VARCHAR(4000) WITH UNCONDITIONAL ARRAY WRAPPER EMPTY ARRAY ON EMPTY NULL ON ERROR), '[true]') IN ('[]','[null]','[false]','[0]','[0.0]','[""]','[[]]','[{}]')) THEN 1 ELSE 0 END,
    CASE WHEN n.federation_source IS NULL AND (n.metadata IS NULL OR COALESCE(JSON_QUERY(n.metadata, '$.secret_vaulted' RETURNING VARCHAR(4000) WITH UNCONDITIONAL ARRAY WRAPPER EMPTY ARRAY ON EMPTY NULL ON ERROR), '[true]') IN ('[]','[null]','[false]','[0]','[0.0]','[""]','[[]]','[{}]')) AND (n.namespace IS NULL OR n.namespace<>'vault') AND n.deleted_at IS NULL AND n.archived_at IS NULL AND n.consolidated_into IS NULL THEN 1 ELSE 0 END,'content'
   FROM SYSIBM.SYSDUMMY1;
 ELSEIF v_metadata = 1 THEN
  DELETE FROM federation_changes WHERE seq IS NULL AND event_kind = 'metadata' AND memory_id = n.id;
 END IF;
END@

CREATE OR REPLACE TRIGGER fed_journal_insert AFTER INSERT ON memories REFERENCING NEW AS n FOR EACH ROW MODE DB2SQL
WHEN ((n.federation_source IS NULL AND (n.namespace IS NULL OR n.namespace<>'vault')))
BEGIN ATOMIC
 INSERT INTO federation_changes(memory_id,changed_at,old_namespace,old_category,old_public,old_exportable,new_namespace,new_category,new_public,new_exportable) SELECT n.id,CURRENT_TIMESTAMP - CURRENT_TIMEZONE,NULL,NULL,0,0,n.namespace,n.category,
    CASE WHEN MOD(n.permission_mode,10)>=4 AND (n.metadata IS NULL OR COALESCE(JSON_QUERY(n.metadata, '$.secret_vaulted' RETURNING VARCHAR(4000) WITH UNCONDITIONAL ARRAY WRAPPER EMPTY ARRAY ON EMPTY NULL ON ERROR), '[true]') IN ('[]','[null]','[false]','[0]','[0.0]','[""]','[[]]','[{}]')) THEN 1 ELSE 0 END,
    CASE WHEN n.federation_source IS NULL AND (n.metadata IS NULL OR COALESCE(JSON_QUERY(n.metadata, '$.secret_vaulted' RETURNING VARCHAR(4000) WITH UNCONDITIONAL ARRAY WRAPPER EMPTY ARRAY ON EMPTY NULL ON ERROR), '[true]') IN ('[]','[null]','[false]','[0]','[0.0]','[""]','[[]]','[{}]')) AND (n.namespace IS NULL OR n.namespace<>'vault') AND n.deleted_at IS NULL AND n.archived_at IS NULL AND n.consolidated_into IS NULL THEN 1 ELSE 0 END FROM SYSIBM.SYSDUMMY1;
END@

CREATE OR REPLACE TRIGGER fed_journal_delete AFTER DELETE ON memories REFERENCING OLD AS o  FOR EACH ROW MODE DB2SQL
WHEN ((o.federation_source IS NULL AND (o.namespace IS NULL OR o.namespace<>'vault')))
BEGIN ATOMIC
 INSERT INTO federation_changes(memory_id,changed_at,old_namespace,old_category,old_public,old_exportable,new_namespace,new_category,new_public,new_exportable) SELECT o.id,CURRENT_TIMESTAMP - CURRENT_TIMEZONE,o.namespace,o.category,
    CASE WHEN MOD(o.permission_mode,10)>=4 AND (o.metadata IS NULL OR COALESCE(JSON_QUERY(o.metadata, '$.secret_vaulted' RETURNING VARCHAR(4000) WITH UNCONDITIONAL ARRAY WRAPPER EMPTY ARRAY ON EMPTY NULL ON ERROR), '[true]') IN ('[]','[null]','[false]','[0]','[0.0]','[""]','[[]]','[{}]')) THEN 1 ELSE 0 END,
    CASE WHEN o.federation_source IS NULL AND (o.metadata IS NULL OR COALESCE(JSON_QUERY(o.metadata, '$.secret_vaulted' RETURNING VARCHAR(4000) WITH UNCONDITIONAL ARRAY WRAPPER EMPTY ARRAY ON EMPTY NULL ON ERROR), '[true]') IN ('[]','[null]','[false]','[0]','[0.0]','[""]','[[]]','[{}]')) AND (o.namespace IS NULL OR o.namespace<>'vault') AND o.deleted_at IS NULL AND o.archived_at IS NULL AND o.consolidated_into IS NULL THEN 1 ELSE 0 END,NULL,NULL,0,0 FROM SYSIBM.SYSDUMMY1;
END@

UPDATE federation_change_clock SET value = value WHERE id = 1@
LOCK TABLE memories IN SHARE MODE@
-- 0105. Evaluate publication for each side of a memory change.
-- Only sequenced events can already have reached a polling peer.
-- Queue each previously sequenced audience before clearing pending audiences.
-- A pending withdrawal survives a retry and is sequenced by the publisher.
INSERT INTO federation_changes(memory_id,changed_at,old_namespace,old_category,
                               old_public,old_exportable,new_public,new_exportable,event_kind)
SELECT p.memory_id, CURRENT_TIMESTAMP - CURRENT_TIMEZONE, p.audience_ns, p.audience_cat,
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
   AND (m.namespace = 'vault' OR NOT ((m.metadata IS NULL OR COALESCE(JSON_QUERY(m.metadata, '$.secret_vaulted' RETURNING VARCHAR(4000) WITH UNCONDITIONAL ARRAY WRAPPER EMPTY ARRAY ON EMPTY NULL ON ERROR), '[true]') IN ('[]','[null]','[false]','[0]','[0.0]','[""]','[[]]','[{}]'))))
 GROUP BY p.memory_id, p.audience_ns, p.audience_cat@

-- Preserve explicit withdrawals and the sequenced audiences queued above.
UPDATE federation_changes
   SET old_public = 0, old_exportable = 0, new_public = 0, new_exportable = 0
 WHERE seq IS NULL AND COALESCE(event_kind, 'content') <> 'withdrawal'
   AND (old_exportable = 1 OR new_exportable = 1)
   AND EXISTS (SELECT 1 FROM memories m WHERE m.id = federation_changes.memory_id
     AND m.federation_source IS NULL
     AND (m.namespace = 'vault' OR NOT ((m.metadata IS NULL OR COALESCE(JSON_QUERY(m.metadata, '$.secret_vaulted' RETURNING VARCHAR(4000) WITH UNCONDITIONAL ARRAY WRAPPER EMPTY ARRAY ON EMPTY NULL ON ERROR), '[true]') IN ('[]','[null]','[false]','[0]','[0.0]','[""]','[[]]','[{}]')))))@
