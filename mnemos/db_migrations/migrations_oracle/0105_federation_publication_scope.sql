CREATE OR REPLACE TRIGGER fed_journal_update AFTER UPDATE ON memories FOR EACH ROW
DECLARE
 v_content NUMBER := 0;
 v_metadata NUMBER := 0;
BEGIN
 IF ((:OLD.federation_source IS NULL AND (:OLD.namespace IS NULL OR :OLD.namespace<>'vault')) OR (:NEW.federation_source IS NULL AND (:NEW.namespace IS NULL OR :NEW.namespace<>'vault'))) THEN
  IF (:OLD.federation_source <> :NEW.federation_source OR (:OLD.federation_source IS NULL AND :NEW.federation_source IS NOT NULL) OR (:OLD.federation_source IS NOT NULL AND :NEW.federation_source IS NULL))
   OR (:OLD.category <> :NEW.category OR (:OLD.category IS NULL AND :NEW.category IS NOT NULL) OR (:OLD.category IS NOT NULL AND :NEW.category IS NULL))
   OR (:OLD.namespace <> :NEW.namespace OR (:OLD.namespace IS NULL AND :NEW.namespace IS NOT NULL) OR (:OLD.namespace IS NOT NULL AND :NEW.namespace IS NULL))
   OR (:OLD.owner_id <> :NEW.owner_id OR (:OLD.owner_id IS NULL AND :NEW.owner_id IS NOT NULL) OR (:OLD.owner_id IS NOT NULL AND :NEW.owner_id IS NULL))
   OR (:OLD.permission_mode <> :NEW.permission_mode OR (:OLD.permission_mode IS NULL AND :NEW.permission_mode IS NOT NULL) OR (:OLD.permission_mode IS NOT NULL AND :NEW.permission_mode IS NULL))
   OR (:OLD.deleted_at <> :NEW.deleted_at OR (:OLD.deleted_at IS NULL AND :NEW.deleted_at IS NOT NULL) OR (:OLD.deleted_at IS NOT NULL AND :NEW.deleted_at IS NULL))
   OR (:OLD.archived_at <> :NEW.archived_at OR (:OLD.archived_at IS NULL AND :NEW.archived_at IS NOT NULL) OR (:OLD.archived_at IS NOT NULL AND :NEW.archived_at IS NULL))
   OR (:OLD.consolidated_into <> :NEW.consolidated_into OR (:OLD.consolidated_into IS NULL AND :NEW.consolidated_into IS NOT NULL) OR (:OLD.consolidated_into IS NOT NULL AND :NEW.consolidated_into IS NULL))
   OR (DBMS_LOB.COMPARE(:OLD.content, :NEW.content) <> 0 OR (:OLD.content IS NULL AND :NEW.content IS NOT NULL) OR (:OLD.content IS NOT NULL AND :NEW.content IS NULL))
   OR (DBMS_LOB.COMPARE(:OLD.metadata, :NEW.metadata) <> 0 OR (:OLD.metadata IS NULL AND :NEW.metadata IS NOT NULL) OR (:OLD.metadata IS NOT NULL AND :NEW.metadata IS NULL))
   OR (DBMS_LOB.COMPARE(:OLD.verbatim_content, :NEW.verbatim_content) <> 0 OR (:OLD.verbatim_content IS NULL AND :NEW.verbatim_content IS NOT NULL) OR (:OLD.verbatim_content IS NOT NULL AND :NEW.verbatim_content IS NULL)) THEN
   v_content := 1;
  ELSIF UPDATING('embedding') THEN
   SELECT CASE WHEN :OLD.embedding IS NULL AND :NEW.embedding IS NOT NULL THEN 1 WHEN :OLD.embedding IS NOT NULL AND :NEW.embedding IS NULL THEN 1 WHEN VECTOR_DISTANCE(:OLD.embedding, :NEW.embedding, EUCLIDEAN) <> 0 THEN 1 ELSE 0 END INTO v_content FROM dual;
  ELSIF (:OLD.recall_count <> :NEW.recall_count OR (:OLD.recall_count IS NULL AND :NEW.recall_count IS NOT NULL) OR (:OLD.recall_count IS NOT NULL AND :NEW.recall_count IS NULL))
   OR (:OLD.last_recalled_at <> :NEW.last_recalled_at OR (:OLD.last_recalled_at IS NULL AND :NEW.last_recalled_at IS NOT NULL) OR (:OLD.last_recalled_at IS NOT NULL AND :NEW.last_recalled_at IS NULL))
   OR (NOT (UPDATING('federation_source') OR UPDATING('content') OR UPDATING('category') OR UPDATING('namespace') OR UPDATING('owner_id') OR UPDATING('permission_mode') OR UPDATING('deleted_at') OR UPDATING('archived_at') OR UPDATING('consolidated_into') OR UPDATING('embedding') OR UPDATING('metadata') OR UPDATING('verbatim_content'))) THEN
   v_metadata := 1;
  END IF;
  IF v_content = 1 THEN
   DELETE FROM federation_changes WHERE seq IS NULL AND event_kind = 'metadata' AND memory_id = :NEW.id;
   INSERT INTO federation_changes(memory_id,changed_at,old_namespace,old_category,old_public,old_exportable,new_namespace,new_category,new_public,new_exportable,event_kind) VALUES(:NEW.id,SYS_EXTRACT_UTC(SYSTIMESTAMP),:OLD.namespace,:OLD.category,
    CASE WHEN MOD(:OLD.permission_mode,10)>=4 AND (:OLD.metadata IS NULL OR COALESCE(JSON_QUERY(:OLD.metadata, '$.secret_vaulted' WITH WRAPPER NULL ON ERROR EMPTY ARRAY ON EMPTY), '[true]') IN ('[]','[null]','[false]','[0]','[0.0]','[""]','[[]]','[{}]')) THEN 1 ELSE 0 END,
    CASE WHEN :OLD.federation_source IS NULL AND (:OLD.metadata IS NULL OR COALESCE(JSON_QUERY(:OLD.metadata, '$.secret_vaulted' WITH WRAPPER NULL ON ERROR EMPTY ARRAY ON EMPTY), '[true]') IN ('[]','[null]','[false]','[0]','[0.0]','[""]','[[]]','[{}]')) AND (:OLD.namespace IS NULL OR :OLD.namespace<>'vault') AND :OLD.deleted_at IS NULL AND :OLD.archived_at IS NULL AND :OLD.consolidated_into IS NULL THEN 1 ELSE 0 END,:NEW.namespace,:NEW.category,
    CASE WHEN MOD(:NEW.permission_mode,10)>=4 AND (:NEW.metadata IS NULL OR COALESCE(JSON_QUERY(:NEW.metadata, '$.secret_vaulted' WITH WRAPPER NULL ON ERROR EMPTY ARRAY ON EMPTY), '[true]') IN ('[]','[null]','[false]','[0]','[0.0]','[""]','[[]]','[{}]')) THEN 1 ELSE 0 END,
    CASE WHEN :NEW.federation_source IS NULL AND (:NEW.metadata IS NULL OR COALESCE(JSON_QUERY(:NEW.metadata, '$.secret_vaulted' WITH WRAPPER NULL ON ERROR EMPTY ARRAY ON EMPTY), '[true]') IN ('[]','[null]','[false]','[0]','[0.0]','[""]','[[]]','[{}]')) AND (:NEW.namespace IS NULL OR :NEW.namespace<>'vault') AND :NEW.deleted_at IS NULL AND :NEW.archived_at IS NULL AND :NEW.consolidated_into IS NULL THEN 1 ELSE 0 END,'content');
  ELSIF v_metadata = 1 THEN
   DELETE FROM federation_changes WHERE seq IS NULL AND event_kind = 'metadata' AND memory_id = :NEW.id;
  END IF;
 END IF;
END;
/

CREATE OR REPLACE TRIGGER fed_journal_insert AFTER INSERT ON memories FOR EACH ROW
BEGIN
 IF (:NEW.federation_source IS NULL AND (:NEW.namespace IS NULL OR :NEW.namespace<>'vault')) THEN
 INSERT INTO federation_changes(memory_id,changed_at,old_namespace,old_category,old_public,old_exportable,new_namespace,new_category,new_public,new_exportable) VALUES(:NEW.id,SYS_EXTRACT_UTC(SYSTIMESTAMP),NULL,NULL,0,0,:NEW.namespace,:NEW.category,
    CASE WHEN MOD(:NEW.permission_mode,10)>=4 AND (:NEW.metadata IS NULL OR COALESCE(JSON_QUERY(:NEW.metadata, '$.secret_vaulted' WITH WRAPPER NULL ON ERROR EMPTY ARRAY ON EMPTY), '[true]') IN ('[]','[null]','[false]','[0]','[0.0]','[""]','[[]]','[{}]')) THEN 1 ELSE 0 END,
    CASE WHEN :NEW.federation_source IS NULL AND (:NEW.metadata IS NULL OR COALESCE(JSON_QUERY(:NEW.metadata, '$.secret_vaulted' WITH WRAPPER NULL ON ERROR EMPTY ARRAY ON EMPTY), '[true]') IN ('[]','[null]','[false]','[0]','[0.0]','[""]','[[]]','[{}]')) AND (:NEW.namespace IS NULL OR :NEW.namespace<>'vault') AND :NEW.deleted_at IS NULL AND :NEW.archived_at IS NULL AND :NEW.consolidated_into IS NULL THEN 1 ELSE 0 END);
 END IF;
END;
/

CREATE OR REPLACE TRIGGER fed_journal_delete AFTER DELETE ON memories FOR EACH ROW
BEGIN
 IF (:OLD.federation_source IS NULL AND (:OLD.namespace IS NULL OR :OLD.namespace<>'vault')) THEN
 INSERT INTO federation_changes(memory_id,changed_at,old_namespace,old_category,old_public,old_exportable,new_namespace,new_category,new_public,new_exportable) VALUES(:OLD.id,SYS_EXTRACT_UTC(SYSTIMESTAMP),:OLD.namespace,:OLD.category,
    CASE WHEN MOD(:OLD.permission_mode,10)>=4 AND (:OLD.metadata IS NULL OR COALESCE(JSON_QUERY(:OLD.metadata, '$.secret_vaulted' WITH WRAPPER NULL ON ERROR EMPTY ARRAY ON EMPTY), '[true]') IN ('[]','[null]','[false]','[0]','[0.0]','[""]','[[]]','[{}]')) THEN 1 ELSE 0 END,
    CASE WHEN :OLD.federation_source IS NULL AND (:OLD.metadata IS NULL OR COALESCE(JSON_QUERY(:OLD.metadata, '$.secret_vaulted' WITH WRAPPER NULL ON ERROR EMPTY ARRAY ON EMPTY), '[true]') IN ('[]','[null]','[false]','[0]','[0.0]','[""]','[[]]','[{}]')) AND (:OLD.namespace IS NULL OR :OLD.namespace<>'vault') AND :OLD.deleted_at IS NULL AND :OLD.archived_at IS NULL AND :OLD.consolidated_into IS NULL THEN 1 ELSE 0 END,NULL,NULL,0,0);
 END IF;
END;
/

UPDATE federation_change_clock SET value = value WHERE id = 1;
LOCK TABLE memories IN SHARE MODE;
-- 0105. Evaluate publication for each side of a memory change.
-- Only sequenced events can already have reached a polling peer.
-- Queue each previously sequenced audience before clearing pending audiences.
-- A pending withdrawal survives a retry and is sequenced by the publisher.
INSERT INTO federation_changes(memory_id,changed_at,old_namespace,old_category,
                               old_public,old_exportable,new_public,new_exportable,event_kind)
SELECT p.memory_id, SYS_EXTRACT_UTC(SYSTIMESTAMP), p.audience_ns, p.audience_cat,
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
   AND (m.namespace = 'vault' OR NOT ((m.metadata IS NULL OR COALESCE(JSON_QUERY(m.metadata, '$.secret_vaulted' WITH WRAPPER NULL ON ERROR EMPTY ARRAY ON EMPTY), '[true]') IN ('[]','[null]','[false]','[0]','[0.0]','[""]','[[]]','[{}]'))))
 GROUP BY p.memory_id, p.audience_ns, p.audience_cat;

-- Preserve explicit withdrawals and the sequenced audiences queued above.
UPDATE federation_changes
   SET old_public = 0, old_exportable = 0, new_public = 0, new_exportable = 0
 WHERE seq IS NULL AND COALESCE(event_kind, 'content') <> 'withdrawal'
   AND (old_exportable = 1 OR new_exportable = 1)
   AND EXISTS (SELECT 1 FROM memories m WHERE m.id = federation_changes.memory_id
     AND m.federation_source IS NULL
     AND (m.namespace = 'vault' OR NOT ((m.metadata IS NULL OR COALESCE(JSON_QUERY(m.metadata, '$.secret_vaulted' WITH WRAPPER NULL ON ERROR EMPTY ARRAY ON EMPTY), '[true]') IN ('[]','[null]','[false]','[0]','[0.0]','[""]','[[]]','[{}]')))));

COMMIT;
