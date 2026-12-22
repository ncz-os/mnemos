-- Bounded canonical PINAKES metadata, keyed by the signed chain entry ID.
BEGIN
  EXECUTE IMMEDIATE 'CREATE TABLE pinakes_audit_payloads (entry_id VARCHAR2(64) PRIMARY KEY, payload CLOB NOT NULL)';
EXCEPTION WHEN OTHERS THEN
  IF SQLCODE != -955 THEN RAISE; END IF;
END;
/
