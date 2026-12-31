-- The vector space, the dimension and the source of the model name for each
-- row of memory_embedding_models. Search compares a query only with rows of
-- its own space. Existing rows are completed by the server on start.
-- MySQL has no ADD COLUMN IF NOT EXISTS: a replay raises 1060 (column) or
-- 1061 (index). The server adds what is missing itself, see
-- _ensure_mysql_embedding_space_schema in mnemos/persistence/mysql.py.
ALTER TABLE memory_embedding_models ADD COLUMN vector_space VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL;

ALTER TABLE memory_embedding_models ADD COLUMN vector_dimension INT NULL;

ALTER TABLE memory_embedding_models ADD COLUMN attribution VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'recorded';

CREATE INDEX ix_memory_embedding_models_space ON memory_embedding_models (vector_space);

-- A replaced vector does not keep the record of the vector it replaced.
DROP TRIGGER IF EXISTS embedding_model_forget;

CREATE TRIGGER embedding_model_forget AFTER UPDATE ON memories FOR EACH ROW
DELETE FROM memory_embedding_models
WHERE OLD.embedding IS NOT NULL AND memory_id = OLD.id AND NOT (OLD.embedding <=> NEW.embedding);
