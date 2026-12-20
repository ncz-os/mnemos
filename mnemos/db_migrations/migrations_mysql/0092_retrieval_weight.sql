-- 0090: bounded retrieval-weight ledger (MySQL family).
-- MySQL lacks ADD COLUMN IF NOT EXISTS on supported versions. Prepare a
-- conditional ALTER from information_schema so this migration is replay-safe.
SET @rw_add_column = IF(
    (SELECT COUNT(*) FROM information_schema.COLUMNS
      WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'memories'
        AND COLUMN_NAME = 'retrieval_weight') = 0,
    'ALTER TABLE memories ADD COLUMN retrieval_weight DECIMAL(6,4) NULL',
    'SELECT 1'
);
PREPARE rw_add_column_stmt FROM @rw_add_column;
EXECUTE rw_add_column_stmt;
DEALLOCATE PREPARE rw_add_column_stmt;

CREATE TABLE IF NOT EXISTS memory_retrieval_weight_transitions (
    transition_id VARBINARY(16) NOT NULL,
    memory_id VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    audit_memory_key VARBINARY(16) NOT NULL,
    owner_id VARCHAR(128) COLLATE utf8mb4_unicode_ci NOT NULL,
    namespace VARCHAR(128) COLLATE utf8mb4_unicode_ci NOT NULL,
    direction VARCHAR(16) COLLATE utf8mb4_unicode_ci NOT NULL,
    signal_source VARCHAR(64) COLLATE utf8mb4_unicode_ci NOT NULL,
    signal_id VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    subject_id VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    observed_at DATETIME(6) NOT NULL,
    effective_at DATETIME(6) NOT NULL,
    from_weight DECIMAL(6,4) NOT NULL,
    to_weight DECIMAL(6,4) NOT NULL,
    delta DECIMAL(6,4) NOT NULL,
    policy_version INT NOT NULL,
    reason_code VARCHAR(64) COLLATE utf8mb4_unicode_ci NOT NULL,
    reverses_transition_id VARBINARY(16) NULL,
    target_weight DECIMAL(6,4) NULL,
    evidence_hash VARBINARY(32) NOT NULL,
    payload_hash VARBINARY(32) NOT NULL,
    writer_id VARCHAR(128) COLLATE utf8mb4_unicode_ci NOT NULL,
    writer_pubkey VARBINARY(32) NOT NULL,
    signature VARBINARY(64) NOT NULL,
    signed_at DATETIME(6) NOT NULL,
    PRIMARY KEY (transition_id),
    UNIQUE KEY uq_retrieval_weight_signal (memory_id, subject_id, signal_id),
    KEY idx_retrieval_weight_head (audit_memory_key, signed_at DESC, transition_id DESC),
    KEY idx_retrieval_weight_window (namespace, signed_at DESC, transition_id DESC),
    KEY idx_retrieval_weight_memory (memory_id, signed_at DESC, transition_id DESC)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
