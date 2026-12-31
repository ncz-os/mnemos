-- Which model produced a memory's stored embedding vector. One optional
-- row per memory, written with the vector when the producing model is
-- known. Rows that predate this table have none; nothing is backfilled.
CREATE TABLE IF NOT EXISTS memory_embedding_models (
    memory_id     TEXT PRIMARY KEY REFERENCES memories(id) ON DELETE CASCADE,
    model         TEXT NOT NULL,
    model_version TEXT,
    normalized    INTEGER,
    vector_check  TEXT NOT NULL,
    recorded_at   TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
