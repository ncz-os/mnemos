-- 0092: Oracle retrieval-weight materialization and transition ledger.
-- No COLLATE clauses are used: Oracle STANDARD string sizes reject them.
DECLARE
  v_count NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_count FROM user_tab_columns
   WHERE table_name='MEMORIES' AND column_name='RETRIEVAL_WEIGHT';
  IF v_count=0 THEN EXECUTE IMMEDIATE 'ALTER TABLE memories ADD (retrieval_weight NUMBER(6,4))'; END IF;
END;
/

DECLARE
  v_count NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_count FROM user_tables WHERE table_name='MEMORY_RETRIEVAL_WEIGHT_TRANSITIONS';
  IF v_count=0 THEN
    EXECUTE IMMEDIATE q'[
      CREATE TABLE memory_retrieval_weight_transitions (
        transition_id RAW(16) NOT NULL,
        memory_id VARCHAR2(128 BYTE) NOT NULL,
        audit_memory_key RAW(16) NOT NULL,
        owner_id VARCHAR2(128 BYTE) NOT NULL,
        namespace VARCHAR2(128 BYTE) NOT NULL,
        direction VARCHAR2(16 BYTE) NOT NULL,
        signal_source VARCHAR2(64 BYTE) NOT NULL,
        signal_id VARCHAR2(256 BYTE) NOT NULL,
        subject_id VARCHAR2(256 BYTE) NOT NULL,
        observed_at TIMESTAMP WITH TIME ZONE NOT NULL,
        effective_at TIMESTAMP WITH TIME ZONE NOT NULL,
        from_weight NUMBER(6,4) NOT NULL,
        to_weight NUMBER(6,4) NOT NULL,
        delta NUMBER(6,4) NOT NULL,
        policy_version NUMBER(10) NOT NULL,
        reason_code VARCHAR2(64 BYTE) NOT NULL,
        reverses_transition_id RAW(16),
        target_weight NUMBER(6,4),
        evidence_hash RAW(32) NOT NULL,
        payload_hash RAW(32) NOT NULL,
        writer_id VARCHAR2(128 BYTE) NOT NULL,
        writer_pubkey RAW(32) NOT NULL,
        signature RAW(64) NOT NULL,
        signed_at TIMESTAMP WITH TIME ZONE NOT NULL,
        CONSTRAINT pk_memory_rw_transitions PRIMARY KEY (transition_id),
        CONSTRAINT uq_memory_rw_signal UNIQUE (memory_id, subject_id, signal_id)
      )
    ]';
  END IF;
  SELECT COUNT(*) INTO v_count FROM user_indexes WHERE index_name='IX_MEMORY_RW_HEAD';
  IF v_count=0 THEN EXECUTE IMMEDIATE 'CREATE INDEX ix_memory_rw_head ON memory_retrieval_weight_transitions(audit_memory_key, signed_at DESC, transition_id DESC)'; END IF;
  SELECT COUNT(*) INTO v_count FROM user_indexes WHERE index_name='IX_MEMORY_RW_WINDOW';
  IF v_count=0 THEN EXECUTE IMMEDIATE 'CREATE INDEX ix_memory_rw_window ON memory_retrieval_weight_transitions(namespace, signed_at DESC, transition_id DESC)'; END IF;
END;
/

DECLARE
  v_count NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_count FROM user_constraints WHERE table_name='MEMORY_AUDIT_CHAIN' AND constraint_name='CK_MEMORY_AUDIT_OP';
  IF v_count>0 THEN
    EXECUTE IMMEDIATE 'ALTER TABLE memory_audit_chain DROP CONSTRAINT ck_memory_audit_op';
  END IF;
  EXECUTE IMMEDIATE q'[ALTER TABLE memory_audit_chain ADD CONSTRAINT ck_memory_audit_op CHECK (op IN ('create','update','delete','archive','replicate','weight'))]';
END;
/
COMMIT;
