-- migration: 0098_embedding_vector_space
-- target:    PostgreSQL 16
-- purpose:   the vector space, the dimension and the source of the model name
--            for each row of memory_embedding_models. Search compares a query
--            only with rows of its own space. Existing rows are completed by
--            the server on start; vectors without a row stay without one until
--            the operator attributes them.
-- replay:    every statement is IF NOT EXISTS; this series is re-run on start.
BEGIN;

ALTER TABLE memory_embedding_models ADD COLUMN IF NOT EXISTS vector_space TEXT;
ALTER TABLE memory_embedding_models ADD COLUMN IF NOT EXISTS vector_dimension INTEGER;
ALTER TABLE memory_embedding_models ADD COLUMN IF NOT EXISTS attribution TEXT NOT NULL DEFAULT 'recorded';

CREATE INDEX IF NOT EXISTS ix_memory_embedding_models_space ON memory_embedding_models (vector_space);

-- A vector replaced by a writer that keeps no record (an older version during
-- a rolling upgrade, a maintenance script) must not keep the record of the
-- vector it replaced. This version writes the record after the vector.
CREATE OR REPLACE FUNCTION embedding_model_forget_fn() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.embedding IS DISTINCT FROM NEW.embedding THEN
        DELETE FROM memory_embedding_models WHERE memory_id = OLD.id;
    END IF;
    RETURN NULL;
END;
$$;

DO $$ BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_trigger WHERE tgrelid = 'memories'::regclass AND tgname = 'embedding_model_forget'
    ) THEN
        CREATE TRIGGER embedding_model_forget AFTER UPDATE ON memories
            FOR EACH ROW EXECUTE FUNCTION embedding_model_forget_fn();
    END IF;
END $$;

DO $$ BEGIN
    GRANT SELECT, INSERT, UPDATE, DELETE ON memory_embedding_models TO mnemos_user;
EXCEPTION WHEN undefined_object THEN NULL;
END $$;

COMMIT;
