-- Bounded canonical PINAKES metadata, keyed by the signed chain entry ID.
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE 'CREATE TABLE pinakes_audit_payloads (entry_id VARCHAR(64) NOT NULL PRIMARY KEY, payload CLOB NOT NULL)';
END@
