--#SET TERMINATOR @
-- migration: 0096_memory_embedding_models
-- target:    IBM Db2 12.1.x
-- purpose:   which model produced a memory's stored embedding vector.
--            One optional row per memory, written with the vector when the
--            producing model is known. Rows that predate this table have
--            none; nothing is backfilled.
-- replay:    the runner treats "object already exists" as already applied,
--            as it does for 0054_memory_tags.
CREATE TABLE memory_embedding_models (
    memory_id     VARCHAR(100) NOT NULL,
    model         VARCHAR(255 CODEUNITS32) NOT NULL,
    model_version VARCHAR(128 CODEUNITS32),
    normalized    SMALLINT,
    vector_check  VARCHAR(255) NOT NULL,
    recorded_at   TIMESTAMP(6) DEFAULT CURRENT_TIMESTAMP NOT NULL,
    CONSTRAINT pk_memory_embedding_models PRIMARY KEY (memory_id),
    CONSTRAINT fk_memory_embedding_models_mem FOREIGN KEY (memory_id)
        REFERENCES memories (id) ON DELETE CASCADE
)@
