-- 0093: PINAKES scheduler schedule store — Oracle 23ai.
-- Mirrors migrations/0093_pinakes_schedule_store.sql with Oracle-native
-- guarded DDL. Every instant column is VARCHAR2(27) storing canonical UTC
-- text (YYYY-MM-DDTHH:MM:SS.ffffffZ).

DECLARE
  v_count NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_count FROM user_tables WHERE table_name='PINAKES_SCHEDULE_HISTORY';
  IF v_count=0 THEN
    EXECUTE IMMEDIATE q'[
      CREATE TABLE pinakes_schedule_history (
        schedule_key VARCHAR2(255 BYTE) NOT NULL,
        last_run_at VARCHAR2(27 BYTE),
        consecutive_failures NUMBER(10) DEFAULT 0 NOT NULL,
        CONSTRAINT pk_pinakes_schedule_history PRIMARY KEY (schedule_key)
      )
    ]';
  END IF;
END;
/

DECLARE
  v_count NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_count FROM user_tables WHERE table_name='PINAKES_SCHEDULE_TOKENS';
  IF v_count=0 THEN
    EXECUTE IMMEDIATE q'[
      CREATE TABLE pinakes_schedule_tokens (
        ledger_day VARCHAR2(27 BYTE) NOT NULL,
        tokens_used NUMBER(19) DEFAULT 0 NOT NULL,
        CONSTRAINT pk_pinakes_schedule_tokens PRIMARY KEY (ledger_day)
      )
    ]';
  END IF;
END;
/

DECLARE
  v_count NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_count FROM user_tables WHERE table_name='PINAKES_SCHEDULE_CLAIMS';
  IF v_count=0 THEN
    EXECUTE IMMEDIATE q'[
      CREATE TABLE pinakes_schedule_claims (
        due_window_key VARCHAR2(255 BYTE) NOT NULL,
        schedule_key VARCHAR2(255 BYTE) NOT NULL,
        namespace VARCHAR2(255 BYTE) NOT NULL,
        owner VARCHAR2(128 BYTE) NOT NULL,
        fencing_token NUMBER(19) NOT NULL,
        lease_expires_at VARCHAR2(27 BYTE) NOT NULL,
        claimed_at VARCHAR2(27 BYTE) NOT NULL,
        CONSTRAINT pk_pinakes_schedule_claims PRIMARY KEY (due_window_key)
      )
    ]';
  END IF;
  SELECT COUNT(*) INTO v_count FROM user_indexes WHERE index_name='IX_PINAKES_SCHEDULE_CLAIMS_EXPIRY';
  IF v_count=0 THEN
    EXECUTE IMMEDIATE 'CREATE INDEX ix_pinakes_schedule_claims_expiry ON pinakes_schedule_claims(lease_expires_at, due_window_key)';
  END IF;
END;
/

DECLARE
  v_count NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_count FROM user_tables WHERE table_name='PINAKES_SCHEDULE_AUDIT';
  IF v_count=0 THEN
    EXECUTE IMMEDIATE q'[
      CREATE TABLE pinakes_schedule_audit (
        operation_id VARCHAR2(255 BYTE) NOT NULL,
        decision VARCHAR2(64 BYTE) NOT NULL,
        schedule_key VARCHAR2(255 BYTE) NOT NULL,
        namespace VARCHAR2(255 BYTE) NOT NULL,
        reason VARCHAR2(255 BYTE),
        recorded_at VARCHAR2(27 BYTE) NOT NULL,
        CONSTRAINT pk_pinakes_schedule_audit PRIMARY KEY (operation_id)
      )
    ]';
  END IF;
  SELECT COUNT(*) INTO v_count FROM user_indexes WHERE index_name='IX_PINAKES_SCHEDULE_AUDIT_RECORDED';
  IF v_count=0 THEN
    EXECUTE IMMEDIATE 'CREATE INDEX ix_pinakes_schedule_audit_recorded ON pinakes_schedule_audit(recorded_at DESC, operation_id ASC)';
  END IF;
END;
/
COMMIT;