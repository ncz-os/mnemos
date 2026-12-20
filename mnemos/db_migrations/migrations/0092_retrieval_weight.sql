ALTER TABLE memories ADD COLUMN IF NOT EXISTS retrieval_weight NUMERIC(6,4);
CREATE TABLE IF NOT EXISTS memory_retrieval_weight_transitions (
 transition_id BYTEA PRIMARY KEY, memory_id TEXT NOT NULL, audit_memory_key BYTEA NOT NULL,
 owner_id TEXT NOT NULL, namespace TEXT NOT NULL, direction TEXT NOT NULL,
 signal_source TEXT NOT NULL, signal_id TEXT NOT NULL, subject_id TEXT NOT NULL,
 observed_at TIMESTAMPTZ NOT NULL, effective_at TIMESTAMPTZ NOT NULL,
 from_weight NUMERIC(6,4) NOT NULL, to_weight NUMERIC(6,4) NOT NULL,
 delta NUMERIC(6,4) NOT NULL, policy_version INTEGER NOT NULL, reason_code TEXT NOT NULL,
 reverses_transition_id BYTEA, target_weight NUMERIC(6,4), evidence_hash BYTEA NOT NULL,
 payload_hash BYTEA NOT NULL, writer_id TEXT NOT NULL, writer_pubkey BYTEA NOT NULL,
 signature BYTEA NOT NULL, signed_at TIMESTAMPTZ NOT NULL,
 UNIQUE(memory_id, subject_id, signal_id)
);
CREATE INDEX IF NOT EXISTS idx_rw_head ON memory_retrieval_weight_transitions(audit_memory_key, signed_at DESC, transition_id DESC);
CREATE INDEX IF NOT EXISTS idx_rw_window ON memory_retrieval_weight_transitions(namespace, signed_at DESC, transition_id DESC);
