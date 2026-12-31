-- The vector space, the dimension and the source of the model name for each
-- row of memory_embedding_models. Search compares a query only with rows of
-- its own space. Existing rows are completed by the server on start.
-- On replay the server skips existing columns and verifies the resulting
-- table, index and triggers in _ensure_repository_columns.
ALTER TABLE memory_embedding_models ADD COLUMN vector_space TEXT;
ALTER TABLE memory_embedding_models ADD COLUMN vector_dimension INTEGER;
ALTER TABLE memory_embedding_models ADD COLUMN attribution TEXT NOT NULL DEFAULT 'recorded';
CREATE INDEX IF NOT EXISTS ix_memory_embedding_models_space ON memory_embedding_models (vector_space);
-- A replaced vector does not keep the record of the vector it replaced.
CREATE TRIGGER IF NOT EXISTS embedding_model_forget_update AFTER UPDATE OF embedding ON memory_embeddings
WHEN OLD.embedding IS NOT NEW.embedding BEGIN
  DELETE FROM memory_embedding_models WHERE memory_id = OLD.memory_id;
END;
CREATE TRIGGER IF NOT EXISTS embedding_model_forget_delete AFTER DELETE ON memory_embeddings BEGIN
  DELETE FROM memory_embedding_models WHERE memory_id = OLD.memory_id;
END;
-- INSERT OR REPLACE removes the old row without a delete trigger.
CREATE TRIGGER IF NOT EXISTS embedding_model_forget_insert AFTER INSERT ON memory_embeddings BEGIN
  DELETE FROM memory_embedding_models WHERE memory_id = NEW.memory_id;
END;
