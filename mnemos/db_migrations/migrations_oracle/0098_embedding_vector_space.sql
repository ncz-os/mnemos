-- migration: 0098_embedding_vector_space
-- target:    Oracle 23ai
-- purpose:   the vector space, the dimension and the source of the model name
--            for each row of memory_embedding_models. Search compares a query
--            only with rows of its own space. Existing rows are completed by
--            the server on start; vectors without a row stay without one until
--            the operator attributes them.
-- replay:    each object is added only when the catalog does not list it, in a
--            block of its own: when another process adds it first, only that
--            block ends early.
DECLARE
  v_count NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_count FROM user_tab_columns WHERE table_name='MEMORY_EMBEDDING_MODELS' AND column_name='VECTOR_SPACE';
  IF v_count=0 THEN EXECUTE IMMEDIATE 'ALTER TABLE memory_embedding_models ADD (vector_space VARCHAR2(255 CHAR))'; END IF;
END;
/
DECLARE
  v_count NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_count FROM user_tab_columns WHERE table_name='MEMORY_EMBEDDING_MODELS' AND column_name='VECTOR_DIMENSION';
  IF v_count=0 THEN EXECUTE IMMEDIATE 'ALTER TABLE memory_embedding_models ADD (vector_dimension NUMBER(10))'; END IF;
END;
/
DECLARE
  v_count NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_count FROM user_tab_columns WHERE table_name='MEMORY_EMBEDDING_MODELS' AND column_name='ATTRIBUTION';
  IF v_count=0 THEN EXECUTE IMMEDIATE 'ALTER TABLE memory_embedding_models ADD (attribution VARCHAR2(16) DEFAULT ''recorded'' NOT NULL)'; END IF;
END;
/
DECLARE
  v_count NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_count FROM user_indexes WHERE index_name='IX_MEM_EMBED_MODELS_SPACE';
  IF v_count=0 THEN EXECUTE IMMEDIATE 'CREATE INDEX ix_mem_embed_models_space ON memory_embedding_models(vector_space)'; END IF;
END;
/
-- A replaced vector does not keep the record of the vector it replaced. This
-- version writes the record after the vector.
DECLARE
  v_count NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_count FROM user_triggers WHERE trigger_name='EMBEDDING_MODEL_FORGET';
  IF v_count=0 THEN EXECUTE IMMEDIATE 'CREATE TRIGGER embedding_model_forget AFTER UPDATE OF embedding ON memories FOR EACH ROW BEGIN DELETE FROM memory_embedding_models WHERE memory_id = :OLD.id; END;'; END IF;
END;
/
