-- migration: 0104_embedding_store_claim
-- target:    Oracle 23ai
-- purpose:   the vector space the recorded vectors of this store belong to.
--            At most one row. It is set by the first vector that names its
--            model and by `mnemos db reembed` / `release-embeddings`, and it
--            stays when no memory in use holds a vector. Writers read it
--            under a table lock, so it does not change while a vector is
--            being stored. An existing store starts without a claim; the
--            server takes it from the recorded vectors in use on the first
--            write, and adds the row then.
-- replay:    ORA-00955 (name already used) means the table exists.
BEGIN
    EXECUTE IMMEDIATE '
        CREATE TABLE embedding_store_claim (
            claim_id     NUMBER(1) NOT NULL,
            vector_space VARCHAR2(255 CHAR),
            claimed_at   TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
            CONSTRAINT pk_embedding_store_claim PRIMARY KEY (claim_id),
            CONSTRAINT ck_embedding_store_claim_one CHECK (claim_id = 1)
        )';
EXCEPTION WHEN OTHERS THEN
    IF SQLCODE = -955 THEN NULL; ELSE RAISE; END IF;
END;
/
