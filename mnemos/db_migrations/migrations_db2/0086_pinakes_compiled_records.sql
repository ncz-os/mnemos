--#SET TERMINATOR @
-- migration: 0086_pinakes_compiled_records
-- target:    IBM Db2 12.1.x (native Db2 — no ORA-compat required)
-- purpose:   Create the PINAKES compiled-record tables the compiled-record
--            repository (mnemos/persistence/pinakes_records.py) reads and
--            writes: pinakes_records, pinakes_record_claims and
--            pinakes_record_sources.
--
-- Mirror of migrations/0082_pinakes_compiled_records.sql (canonical
-- PostgreSQL); see that file for what each table holds and why the layer
-- arrives from a numbered migration rather than from the core schema. A
-- database that already applied 0001_core_schema.sql never re-applies it, so
-- the tables must come from this numbered migration to appear on an upgraded
-- node.
--
-- The compiled record of ID_EGO_ARCHITECTURE section 3 is one structured
-- memory per (namespace, slug) that the compiler can rebuild from the raw
-- memories at any time:
--
--   pinakes_records         one row per (namespace, slug): subject, tier
--                            texts, entity list, validity window, confidence,
--                            lifecycle state, stale marker, revision counter
--                            and compile provenance.
--   pinakes_record_claims   one row per claim, in ordinal order, with its
--                            source memory ids, quoted span and hashes.
--   pinakes_record_sources  provenance AND reverse index: the raw memory id,
--                            its version and content hash at compile time,
--                            and the permission / vault state the record's
--                            permission was computed against.
--
-- Additive and replay-safe: nothing is dropped, no stored value is rewritten,
-- and every object is created only when it does not exist yet. Db2 has no
-- PostgreSQL-style ``IF NOT EXISTS`` and the runner splits on `@`, so each
-- CREATE is wrapped in ``BEGIN ... END`` with a CONTINUE HANDLER for the
-- object-exists SQLSTATE 42710. ``mnemos/persistence/schema.py`` also treats
-- 42710 as benign, so a replay against a provisioned database is a no-op on
-- both paths.
--
-- Dialect notes vs PostgreSQL 0082:
--   * JSON -> CLOB. Every engine carries the documents as JSON text and the
--     adapter decodes them on read, so no per-engine document type is needed.
--   * TIMESTAMPTZ -> TIMESTAMP. The adapter binds naive UTC instants (Db2's
--     ibm_db_dbi driver takes them directly) and the repository stamps them
--     itself rather than relying on a column default.
--   * DOUBLE PRECISION -> DOUBLE; BIGINT -> BIGINT.
--   * The partial index ``WHERE stale_at IS NOT NULL`` has no Db2 equivalent,
--     so the stale index is a plain (namespace, stale_at) index and the
--     predicate stays in the statement that reads it.
--   * The NOT NULL columns are declared in the CREATE itself, which keeps the
--     tables out of the reorg-pending state an ``ALTER ... SET NOT NULL``
--     would leave them in on an existing table.
--   * No functional or unique expression indexes: the three PRIMARY KEY
--     clauses carry the uniqueness, and Db2 needs ``EXCLUDE NULL KEYS`` on a
--     unique expression index over a nullable column.

-- ── pinakes_records: one row per (namespace, slug) ────────────────────────────

BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE '
    CREATE TABLE pinakes_records (
      namespace        VARCHAR(128) NOT NULL,
      slug             VARCHAR(255) NOT NULL,
      subject          VARCHAR(512),
      gist             CLOB,
      body             CLOB,
      entities         CLOB         NOT NULL WITH DEFAULT ''[]'',
      valid_from       TIMESTAMP,
      valid_until      TIMESTAMP,
      confidence       DOUBLE       NOT NULL WITH DEFAULT 0.5
                       CHECK (confidence >= 0 AND confidence <= 1),
      state            VARCHAR(16)  NOT NULL WITH DEFAULT ''compiled''
                       CHECK (state IN (''candidate'', ''compiled'', ''verified'',
                                        ''published'', ''stale'', ''quarantined'')),
      stale_at         TIMESTAMP,
      revision         BIGINT       NOT NULL WITH DEFAULT 1,
      content_hash     VARCHAR(64),
      permission       CLOB,
      compiler_version VARCHAR(64),
      compiled_at      TIMESTAMP    NOT NULL WITH DEFAULT CURRENT TIMESTAMP,
      updated_at       TIMESTAMP    NOT NULL WITH DEFAULT CURRENT TIMESTAMP,
      PRIMARY KEY (namespace, slug)
    )';
END@

BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE 'CREATE INDEX idx_pinakes_records_state ON pinakes_records(namespace, state)';
END@

BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE 'CREATE INDEX idx_pinakes_records_stale ON pinakes_records(namespace, stale_at)';
END@

-- ── pinakes_record_claims: one row per claim, in ordinal order ────────────────
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE '
    CREATE TABLE pinakes_record_claims (
      namespace         VARCHAR(128) NOT NULL,
      slug              VARCHAR(255) NOT NULL,
      claim_index       INTEGER      NOT NULL,
      claim_text        CLOB         NOT NULL,
      source_memory_ids CLOB         NOT NULL WITH DEFAULT ''[]'',
      quote             CLOB,
      source_span       CLOB,
      quote_hash        VARCHAR(64),
      source_hashes     CLOB         NOT NULL WITH DEFAULT ''[]'',
      PRIMARY KEY (namespace, slug, claim_index)
    )';
END@

BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE 'CREATE INDEX idx_pinakes_record_claims_slug ON pinakes_record_claims(namespace, slug)';
END@

-- ── pinakes_record_sources: provenance AND reverse index ──────────────────────
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE '
    CREATE TABLE pinakes_record_sources (
      namespace         VARCHAR(128) NOT NULL,
      slug              VARCHAR(255) NOT NULL,
      source_memory_id  VARCHAR(128) NOT NULL,
      source_version    BIGINT,
      content_hash      VARCHAR(64),
      permission        CLOB,
      vault_state       VARCHAR(16),
      compiled_at       TIMESTAMP    NOT NULL WITH DEFAULT CURRENT TIMESTAMP,
      PRIMARY KEY (namespace, slug, source_memory_id)
    )';
END@

-- The reverse index half of the provenance table: raw memory id -> records.
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END;
  EXECUTE IMMEDIATE 'CREATE INDEX idx_pinakes_record_sources_source ON pinakes_record_sources(source_memory_id)';
END@

COMMENT ON TABLE pinakes_records IS 'PINAKES compiled records: subject, tier texts, state, revision and compile provenance'@
COMMENT ON TABLE pinakes_record_claims IS 'PINAKES compiled-record claims in ordinal order with their cited sources'@
COMMENT ON TABLE pinakes_record_sources IS 'PINAKES compiled-record provenance and reverse index (source memory id -> records)'@
