-- MORPHEUS run leases — SQLite physical shape.
--
-- The queued-execution contract (admission, one-at-a-time claiming, lease
-- heartbeat and release) is declared on ``MorpheusRepository`` and
-- orchestrated by ``mnemos/persistence/morpheus_queue.py``. SQLite keeps
-- the queue state on the existing ``morpheus_runs`` row plus this one lease
-- table:
--
--   morpheus_run_leases  one row per run a worker now owns.
--                        ``owner`` names the worker, ``token`` fences a
--                        stale worker from a newer one, and ``expires_at``
--                        bounds the lease. A lease that expires is not
--                        re-claimed: the run keeps phase ``claimed`` and
--                        surfaces for operator inspection, so partial
--                        destructive work is never replayed implicitly.
--
-- One lease row per run (primary key on ``run_id``); a claim either inserts
-- that row or finds the run already taken. The expiry index serves the
-- rollback guard, which only asks whether an unexpired lease exists.
--
-- Additive and replay-safe: both statements are IF NOT EXISTS, nothing is
-- dropped and no stored value is rewritten, so a fresh database and one
-- upgraded from an earlier release end with the same shape.
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS morpheus_run_leases (
    run_id     TEXT PRIMARY KEY,
    owner      TEXT NOT NULL,
    token      TEXT NOT NULL,
    expires_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_morpheus_run_leases_expiry
    ON morpheus_run_leases (expires_at);
