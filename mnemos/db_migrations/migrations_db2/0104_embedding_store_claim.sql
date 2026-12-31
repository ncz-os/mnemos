--#SET TERMINATOR @
-- migration: 0104_embedding_store_claim
-- target:    IBM Db2 12.1.x
-- purpose:   the vector space the recorded vectors of this store belong to.
--            At most one row. It is set by the first vector that names its
--            model and by `mnemos db reembed` / `release-embeddings`, and it
--            stays when no memory in use holds a vector. Writers read it
--            under a table lock, so it does not change while a vector is
--            being stored. An existing store starts without a claim; the
--            server takes it from the recorded vectors in use on the first
--            write, and adds the row then.
-- replay:    the runner treats "object already exists" as already applied,
--            as it does for 0096_memory_embedding_models.
CREATE TABLE embedding_store_claim (
    claim_id     SMALLINT NOT NULL,
    vector_space VARCHAR(255 CODEUNITS32),
    claimed_at   TIMESTAMP(6) DEFAULT CURRENT_TIMESTAMP NOT NULL,
    CONSTRAINT pk_embedding_store_claim PRIMARY KEY (claim_id),
    CONSTRAINT ck_embedding_store_claim_one CHECK (claim_id = 1)
)@
