-- migration: 0096_memory_embedding_models
-- target:    Oracle 23ai
-- purpose:   which model produced a memory's stored embedding vector.
--            One optional row per memory, written with the vector when the
--            producing model is known. Rows that predate this table have
--            none; nothing is backfilled.
-- replay:    ORA-00955 (name already used) means the table exists.
BEGIN
    EXECUTE IMMEDIATE '
        CREATE TABLE memory_embedding_models (
            memory_id     VARCHAR2(100) NOT NULL,
            model         VARCHAR2(255 CHAR) NOT NULL,
            model_version VARCHAR2(128 CHAR),
            normalized    NUMBER(1),
            vector_check  VARCHAR2(255) NOT NULL,
            recorded_at   TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
            CONSTRAINT pk_memory_embedding_models PRIMARY KEY (memory_id),
            CONSTRAINT fk_memory_embedding_models_mem FOREIGN KEY (memory_id)
                REFERENCES memories (id) ON DELETE CASCADE
        )';
EXCEPTION WHEN OTHERS THEN
    IF SQLCODE = -955 THEN NULL; ELSE RAISE; END IF;
END;
/
