-- 0079: MORPHEUS run leases — MySQL physical shape.
-- Mirror of the SQLite morpheus_run_leases table (see
-- migrations_sqlite/migrations_v7_7_morpheus_run_leases_sqlite.sql)
-- for what the table holds and why. MariaDB shares this file's shape
-- (its own 0079 mirror is identical). The queued-execution SQL for these
-- engines lives in MysqlMorpheusRepository (mnemos/persistence/mysql.py),
-- which claims through this table with FOR UPDATE SKIP LOCKED.
--
-- The file also carries the claim gate (morpheus_claim_gate): the single
-- row every claim locks FOR UPDATE before its liveness read, so the
-- check-and-insert of a claim is serialized across processes. The MySQL
-- family has no transaction-scoped advisory lock that survives the pool
-- hand-off, so a dedicated lock row is the serialization point.
--
-- Additive and replay-safe: the table is created with IF NOT EXISTS and the
-- index is declared inline, so re-running the file is a no-op.
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS morpheus_run_leases (
  run_id     VARCHAR(36)  NOT NULL,
  owner      VARCHAR(255) NOT NULL,
  token      VARCHAR(64)  NOT NULL,
  expires_at DATETIME(6)  NOT NULL,
  PRIMARY KEY (run_id),
  KEY idx_morpheus_run_leases_expiry (expires_at)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- The claim gate: the single row every claim locks FOR UPDATE before its
-- liveness read, so the "is another lease live?" check and the lease insert
-- that follows are one serialized unit across processes. Without it two
-- concurrent claimers can both observe "no live lease" (the liveness read is
-- not a lock) and each take a different queued run with SKIP LOCKED, leaving
-- two live leases at once. See MysqlMorpheusRepository.claim_next_run.
CREATE TABLE IF NOT EXISTS morpheus_claim_gate (
  gate_id  INT  NOT NULL,
  PRIMARY KEY (gate_id)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- Seed the single gate row (idempotent — INSERT IGNORE on the PK).
INSERT IGNORE INTO morpheus_claim_gate (gate_id) VALUES (1);
