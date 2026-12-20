-- 0083_morpheus_run_leases.sql — PostgreSQL physical shape of the MORPHEUS
-- run-lease table.
--
-- Mirror of the SQLite lease table
-- (migrations_sqlite/migrations_v7_7_morpheus_run_leases_sqlite.sql) and the
-- MySQL/MariaDB/Oracle/Db2 0079 mirrors (migrations_mysql/0079,
-- migrations_mariadb/0079, migrations_oracle/0079, migrations_db2/0079). The
-- queued-execution contract (admission, one-at-a-time claiming, lease
-- heartbeat and release) is declared on MorpheusRepository; this table keeps
-- one lease row per run the worker owns: owner names the worker, token fences
-- a stale worker from a newer one, expires_at bounds the lease. An expired
-- lease is not re-claimed — the run keeps its claimed phase and surfaces for
-- operator inspection, so partial destructive work is never replayed
-- implicitly.
--
-- Production gap this closes: sqlite, mysql, mariadb, oracle and db2 all
-- provisioned morpheus_run_leases at startup, but the Postgres migration set
-- had no file for it, so a Postgres deployment that ran the queue path hit
-- "relation morpheus_run_leases does not exist". This file makes the table
-- part of the canonical Postgres schema.
--
-- Additive and replay-safe: CREATE TABLE IF NOT EXISTS and CREATE INDEX IF
-- NOT EXISTS, nothing is dropped and no stored value is rewritten, so a fresh
-- database and one upgraded from an earlier release end with the same shape.
-- Postgres has no transaction-scoped advisory-lock row table like the MySQL
-- family's morpheus_claim_gate; the claim serialization there is the
-- per-run row lock, so no gate row is needed here.

CREATE TABLE IF NOT EXISTS morpheus_run_leases (
    run_id     UUID        PRIMARY KEY,
    owner      VARCHAR(255) NOT NULL,
    token      VARCHAR(64)  NOT NULL,
    expires_at TIMESTAMPTZ  NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_morpheus_run_leases_expiry
    ON morpheus_run_leases (expires_at);