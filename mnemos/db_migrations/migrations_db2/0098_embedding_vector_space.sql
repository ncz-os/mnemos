--#SET TERMINATOR @
-- migration: 0098_embedding_vector_space
-- target:    IBM Db2 12.1.x
-- purpose:   the vector space, the dimension and the source of the model name
--            for each row of memory_embedding_models. Search compares a query
--            only with rows of its own space. Existing rows are completed by
--            the server on start; vectors without a row stay without one until
--            the operator attributes them.
-- replay:    the runner treats "column or index already exists" as applied.
ALTER TABLE memory_embedding_models ADD COLUMN vector_space VARCHAR(255 CODEUNITS32)@

ALTER TABLE memory_embedding_models ADD COLUMN vector_dimension INTEGER@

ALTER TABLE memory_embedding_models ADD COLUMN attribution VARCHAR(16) NOT NULL WITH DEFAULT 'recorded'@

CREATE INDEX ix_mem_embed_models_space ON memory_embedding_models (vector_space)@

-- A replaced vector does not keep the record of the vector it replaced. This
-- version writes the record after the vector.
CREATE TRIGGER embedding_model_forget AFTER UPDATE OF embedding ON memories
  REFERENCING OLD AS o FOR EACH ROW
  DELETE FROM memory_embedding_models WHERE memory_id = o.id@
