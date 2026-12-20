-- 0082: PINAKES compiled-record schema — Oracle physical shape.
-- Mirror of migrations/0082_pinakes_compiled_records.sql (canonical PG); see
-- that file for what the tables hold and why they arrive from a numbered
-- migration rather than from 0001_core_schema.sql.
--
-- The compiled record is one structured memory per (namespace, slug), stored
-- as derived data that the compiler can rebuild from the raw memories at any
-- time:
--
--   pinakes_records         one row per (namespace, slug): the subject, the
--                            tier texts (a one-line gist for routing, a
--                            compact body for answering), the entity list,
--                            the validity window, the confidence score, the
--                            lifecycle state, the stale marker, the revision
--                            counter, and the compile provenance (compiler
--                            version and compile time). The revision and the
--                            stable slug let a reader detect a rebuild.
--   pinakes_record_claims   one row per claim of a record, in ordinal
--                            order: the claim text, the source memory ids
--                            that support it (JSON array), the quoted source
--                            span and its hash, and the source span hashes
--                            for the quoted support. A claim outlives the
--                            deletion of its source only as a record of
--                            what was cited at compile time.
--   pinakes_record_sources  the provenance AND reverse index, one row per
--                            (namespace, slug, source_memory_id): the raw
--                            memory id, the version and content hash at
--                            compile time, and the permission and vault
--                            state the record's permission was computed
--                            against. A source that changed maps directly to
--                            the records that cite it, which is what makes
--                            invalidation incremental.
--
-- Additive and replay-safe: each table is created only when it does not
-- exist and each index only when its name is absent, so a database that
-- already carries the objects is a no-op. Nothing is dropped or rewritten.
--
-- Idempotence contract: CREATE TABLE / CREATE INDEX are guarded via
-- USER_TABLES / USER_INDEXES counts. Column defaults precede NOT NULL, so the
-- existing-row rule for ADD NOT NULL columns with a default is satisfied.

-- ── pinakes_records: one row per (namespace, slug) ────────────────────────────
DECLARE
  v_count NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_count FROM user_tables WHERE table_name = 'PINAKES_RECORDS';
  IF v_count = 0 THEN
    EXECUTE IMMEDIATE q'~
      CREATE TABLE pinakes_records (
        namespace         VARCHAR2(128)   NOT NULL,
        slug              VARCHAR2(255)   NOT NULL,
        subject           VARCHAR2(512),
        gist              CLOB,
        body              CLOB,
        entities          CLOB            DEFAULT '[]' NOT NULL,
        valid_from        TIMESTAMP WITH TIME ZONE,
        valid_until       TIMESTAMP WITH TIME ZONE,
        confidence        BINARY_DOUBLE   DEFAULT 0.5 NOT NULL
                          CHECK (confidence >= 0 AND confidence <= 1),
        state             VARCHAR2(16)    DEFAULT 'compiled' NOT NULL
                          CHECK (state IN ('candidate', 'compiled', 'verified', 'published', 'stale', 'quarantined')),
        stale_at          TIMESTAMP WITH TIME ZONE,
        revision          NUMBER(19)      DEFAULT 1 NOT NULL,
        content_hash      VARCHAR2(64),
        permission        CLOB,
        compiler_version  VARCHAR2(64),
        compiled_at       TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
        updated_at        TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
        CONSTRAINT pk_pinakes_records PRIMARY KEY (namespace, slug)
      )~';
  END IF;
END;
/

DECLARE
  v_count NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_count FROM user_indexes WHERE index_name = 'IDX_PINAKES_RECORDS_STATE';
  IF v_count = 0 THEN
    EXECUTE IMMEDIATE 'CREATE INDEX idx_pinakes_records_state'
        || ' ON pinakes_records(namespace, state)';
  END IF;
END;
/

DECLARE
  v_count NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_count FROM user_indexes WHERE index_name = 'IDX_PINAKES_RECORDS_STALE';
  IF v_count = 0 THEN
    EXECUTE IMMEDIATE 'CREATE INDEX idx_pinakes_records_stale'
        || ' ON pinakes_records(namespace, stale_at)';
  END IF;
END;
/

-- ── pinakes_record_claims: one row per claim, ordinal order ───────────────────
DECLARE
  v_count NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_count FROM user_tables WHERE table_name = 'PINAKES_RECORD_CLAIMS';
  IF v_count = 0 THEN
    EXECUTE IMMEDIATE q'~
      CREATE TABLE pinakes_record_claims (
        namespace          VARCHAR2(128) NOT NULL,
        slug               VARCHAR2(255) NOT NULL,
        claim_index        INTEGER       NOT NULL,
        claim_text         CLOB          NOT NULL,
        source_memory_ids  CLOB          DEFAULT '[]' NOT NULL,
        quote              CLOB,
        source_span        CLOB,
        quote_hash         VARCHAR2(64),
        source_hashes      CLOB          DEFAULT '[]' NOT NULL,
        CONSTRAINT pk_pinakes_record_claims PRIMARY KEY (namespace, slug, claim_index)
      )~';
  END IF;
END;
/

DECLARE
  v_count NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_count FROM user_indexes WHERE index_name = 'IDX_PINAKES_RECORD_CLAIMS_SLUG';
  IF v_count = 0 THEN
    EXECUTE IMMEDIATE 'CREATE INDEX idx_pinakes_record_claims_slug'
        || ' ON pinakes_record_claims(namespace, slug)';
  END IF;
END;
/

-- ── pinakes_record_sources: provenance AND reverse index ──────────────────────
DECLARE
  v_count NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_count FROM user_tables WHERE table_name = 'PINAKES_RECORD_SOURCES';
  IF v_count = 0 THEN
    EXECUTE IMMEDIATE q'~
      CREATE TABLE pinakes_record_sources (
        namespace         VARCHAR2(128)  NOT NULL,
        slug              VARCHAR2(255)  NOT NULL,
        source_memory_id  VARCHAR2(128)  NOT NULL,
        source_version    NUMBER(19),
        content_hash      VARCHAR2(64),
        permission        CLOB,
        vault_state       VARCHAR2(16),
        compiled_at       TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
        CONSTRAINT pk_pinakes_record_sources PRIMARY KEY (namespace, slug, source_memory_id)
      )~';
  END IF;
END;
/

-- The reverse index half of the provenance table: raw memory id -> records.
DECLARE
  v_count NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_count FROM user_indexes WHERE index_name = 'IDX_PINAKES_RECORD_SOURCES_SOURCE';
  IF v_count = 0 THEN
    EXECUTE IMMEDIATE 'CREATE INDEX idx_pinakes_record_sources_source'
        || ' ON pinakes_record_sources(source_memory_id)';
  END IF;
END;
/

COMMENT ON TABLE pinakes_records IS
    'PINAKES compiled record: subject, tiers, entities, validity, confidence, state, revision.';
COMMENT ON TABLE pinakes_record_claims IS
    'PINAKES record claims: one row per claim with source memory ids and quoted spans.';
COMMENT ON TABLE pinakes_record_sources IS
    'PINAKES record provenance and reverse index: source memory -> records.';