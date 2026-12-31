-- Graph rows attached to a memory are removed with it.
--
-- kg_triples.memory_id is declared ON DELETE SET NULL, which alone would turn
-- the graph rows of a removed memory into rows that belong to no memory. The
-- trigger runs before the foreign-key action and covers every statement that
-- deletes from memories.
CREATE TRIGGER IF NOT EXISTS memories_delete_attached_kg
BEFORE DELETE ON memories
BEGIN
  DELETE FROM kg_triples WHERE memory_id = old.id;
END;
