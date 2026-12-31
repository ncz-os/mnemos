-- migration: 0104_embedding_store_claim
-- target:    PostgreSQL 16
-- purpose:   the vector space the recorded vectors of this store belong to.
--            One row. It is set by the first vector that names its model and
--            by `mnemos db reembed` / `release-embeddings`, and it stays when
--            no memory in use holds a vector. Writers read it under a row
--            lock, so it does not change while a vector is being stored.
--            An existing store starts without a claim; the server takes it
--            from the recorded vectors in use on the first write.
-- replay:    every statement is IF NOT EXISTS / ON CONFLICT; this series is
--            re-run on start.
BEGIN;

CREATE TABLE IF NOT EXISTS embedding_store_claim (
    claim_id     SMALLINT    PRIMARY KEY CHECK (claim_id = 1),
    vector_space TEXT,
    claimed_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

INSERT INTO embedding_store_claim (claim_id) VALUES (1) ON CONFLICT (claim_id) DO NOTHING;

DO $$ BEGIN
    GRANT SELECT, INSERT, UPDATE ON embedding_store_claim TO mnemos_user;
EXCEPTION WHEN undefined_object THEN NULL;
END $$;

COMMIT;
