-- 0090: Agent identity — agent_id compares in code-point order.
--
-- On PostgreSQL, ``agent_identities.agent_id`` is TEXT with the database
-- default collation, so ``ORDER BY agent_id`` and the keyset comparison the
-- page cursor issues followed the server's locale instead of code-point
-- order. On a database created with a linguistic locale, ``-`` (45), ``.``
-- (46), ``0`` (48), ``_`` (95) and ``x`` (120) do not sort in that order,
-- while every other shipped engine compares those characters bytewise. The
-- contract pins code-point order as the reference order
-- (``test_agent_id_order_is_code_point_order``), which is why that test used
-- to exclude PostgreSQL.
--
-- ``COLLATE "C"`` makes the column compare bytewise on every server,
-- whatever collation the database was created with. PostgreSQL rebuilds the
-- primary-key index and ``idx_agent_identities_user_created`` from the column
-- definition while the type is re-altered, so both inherit ``"C"``; no index
-- is redefined here. No stored value changes: the collation decides
-- comparison, not the bytes kept in the row.
--
-- Idempotent by a catalog probe, not by error tolerance: the DO block reads
-- the live collation from ``pg_attribute``/``pg_collation`` and issues the
-- ALTER only when it is not already ``"C"`. A second application on an
-- upgraded database therefore issues no ALTER and does not rewrite the table.
--
-- Parity: the migration-parity gate requires the same basename under
-- ``migrations_oracle`` and ``migrations_db2``. Those two files carry the
-- reason those engines need no change (Oracle's default BINARY collation is
-- already code-point order; Db2 fixes its collating sequence at CREATE
-- DATABASE time and has no per-column COLLATE clause).

BEGIN;

DO $$
DECLARE
    live_collation TEXT;
BEGIN
    SELECT c.collname
      INTO live_collation
      FROM pg_attribute a
      LEFT JOIN pg_collation c ON c.oid = a.attcollation
     WHERE a.attrelid = 'agent_identities'::regclass
       AND a.attname = 'agent_id'
       AND NOT a.attisdropped;

    IF live_collation IS DISTINCT FROM 'C' THEN
        ALTER TABLE agent_identities ALTER COLUMN agent_id TYPE TEXT COLLATE "C";
    END IF;
END
$$;

COMMIT;
