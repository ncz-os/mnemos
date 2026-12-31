-- The vector space, the dimension and the source of the model name for each
-- row of memory_embedding_models. Search compares a query only with rows of
-- its own space. Existing rows are completed by the server on start.
ALTER TABLE memory_embedding_models ADD COLUMN IF NOT EXISTS vector_space VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL;

ALTER TABLE memory_embedding_models ADD COLUMN IF NOT EXISTS vector_dimension INT NULL;

ALTER TABLE memory_embedding_models ADD COLUMN IF NOT EXISTS attribution VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'recorded';

CREATE INDEX IF NOT EXISTS ix_memory_embedding_models_space ON memory_embedding_models (vector_space);

-- A replaced vector does not keep the record of the vector it replaced.
CREATE TRIGGER IF NOT EXISTS embedding_model_forget AFTER UPDATE ON memory_embeddings FOR EACH ROW
DELETE FROM memory_embedding_models WHERE memory_id = OLD.memory_id AND NOT (OLD.embedding <=> NEW.embedding);

CREATE TRIGGER IF NOT EXISTS embedding_model_forget_delete AFTER DELETE ON memory_embeddings FOR EACH ROW
DELETE FROM memory_embedding_models WHERE memory_id = OLD.memory_id;
