-- The vector space the recorded vectors of this store belong to. One row.
-- It is set by the first vector that names its model and by
-- `mnemos db reembed` / `release-embeddings`, and it stays when no memory in
-- use holds a vector. An existing store starts without a claim; the server
-- takes it from the recorded vectors in use on the first write.
CREATE TABLE IF NOT EXISTS embedding_store_claim (
    claim_id     INTEGER PRIMARY KEY CHECK (claim_id = 1),
    vector_space TEXT,
    claimed_at   TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
INSERT OR IGNORE INTO embedding_store_claim (claim_id) VALUES (1);
