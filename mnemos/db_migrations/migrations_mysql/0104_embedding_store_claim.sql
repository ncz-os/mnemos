-- The vector space the recorded vectors of this store belong to. One row.
-- It is set by the first vector that names its model and by
-- `mnemos db reembed` / `release-embeddings`, and it stays when no memory in
-- use holds a vector. Writers read it under a row lock, so it does not change
-- while a vector is being stored. An existing store starts without a claim;
-- the server takes it from the recorded vectors in use on the first write.
CREATE TABLE IF NOT EXISTS embedding_store_claim (
    claim_id     INT NOT NULL,
    vector_space VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL,
    claimed_at   DATETIME(6) NOT NULL DEFAULT NOW(6),
    PRIMARY KEY (claim_id)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

INSERT IGNORE INTO embedding_store_claim (claim_id) VALUES (1);
