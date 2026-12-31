-- migration: 0096_memory_embedding_models
-- target:    PostgreSQL 16
-- purpose:   which model produced a memory's stored embedding vector.
--            One optional row per memory, written with the vector when the
--            producing model is known. Rows that predate this table have
--            none; nothing is backfilled.
-- replay:    every statement is IF NOT EXISTS; this series is re-run on start.
BEGIN;

CREATE TABLE IF NOT EXISTS memory_embedding_models (
    memory_id     TEXT        PRIMARY KEY REFERENCES memories(id) ON DELETE CASCADE,
    model         TEXT        NOT NULL,
    model_version TEXT,
    normalized    SMALLINT,
    vector_check  TEXT        NOT NULL,
    recorded_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

DO $$ BEGIN
    GRANT SELECT, INSERT, DELETE ON memory_embedding_models TO mnemos_user;
EXCEPTION WHEN undefined_object THEN NULL;
END $$;

COMMIT;
