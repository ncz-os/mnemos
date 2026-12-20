ALTER TABLE memories ADD COLUMN retrieval_weight REAL;
CREATE TABLE IF NOT EXISTS memory_retrieval_weight_transitions (
 transition_id BLOB PRIMARY KEY, memory_id TEXT NOT NULL, audit_memory_key BLOB NOT NULL,
 owner_id TEXT NOT NULL, namespace TEXT NOT NULL, direction TEXT NOT NULL,
 signal_source TEXT NOT NULL, signal_id TEXT NOT NULL, subject_id TEXT NOT NULL,
 observed_at TEXT NOT NULL, effective_at TEXT NOT NULL, from_weight TEXT NOT NULL,
 to_weight TEXT NOT NULL, delta TEXT NOT NULL, policy_version INTEGER NOT NULL,
 reason_code TEXT NOT NULL, reverses_transition_id BLOB, target_weight TEXT,
 evidence_hash BLOB NOT NULL, payload_hash BLOB NOT NULL, writer_id TEXT NOT NULL,
 writer_pubkey BLOB NOT NULL, signature BLOB NOT NULL, signed_at TEXT NOT NULL,
 UNIQUE(memory_id, subject_id, signal_id)
);
CREATE INDEX IF NOT EXISTS idx_rw_head ON memory_retrieval_weight_transitions(audit_memory_key, signed_at DESC, transition_id DESC);
CREATE INDEX IF NOT EXISTS idx_rw_window ON memory_retrieval_weight_transitions(namespace, signed_at DESC, transition_id DESC);
