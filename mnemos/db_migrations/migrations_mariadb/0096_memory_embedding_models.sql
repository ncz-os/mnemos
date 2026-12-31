-- Which model produced a memory's stored embedding vector. One optional
-- row per memory, written with the vector when the producing model is
-- known. Rows that predate this table have none; nothing is backfilled.
-- memory_id matches the ASCII memories.id used by the MariaDB vector schema.
CREATE TABLE IF NOT EXISTS memory_embedding_models (
    memory_id     VARCHAR(64) CHARACTER SET ascii NOT NULL,
    model         VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    model_version VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL,
    normalized    TINYINT NULL,
    vector_check  VARCHAR(255) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    recorded_at   DATETIME(6) NOT NULL DEFAULT NOW(6),
    PRIMARY KEY (memory_id),
    CONSTRAINT fk_memory_embedding_models_memory FOREIGN KEY (memory_id)
        REFERENCES memories (id) ON DELETE CASCADE
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
