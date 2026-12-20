-- migration: 0081_federation_peer_power_managed
-- target:    PostgreSQL 16
-- purpose:   per-peer ``power_managed`` flag. Some hosts are suspended by a
--            power keeper when idle; an unreachable power-managed peer is
--            reported as 'sleeping' instead of 'degraded' and its state
--            change is logged at INFO. The flag changes wording and level
--            only — never transport, timing, or anything that could reach a
--            sleeping host. Default false keeps existing peers unchanged.
-- replay:    every statement is IF NOT EXISTS; this series is re-run on start.

ALTER TABLE federation_peers
  ADD COLUMN IF NOT EXISTS power_managed BOOLEAN NOT NULL DEFAULT FALSE;

-- freshness bound for federated reads: the last successful sync time the
-- read-side guard compares against. No new column: last_sync_at already is
-- that sample (see record_sync_success).
--
-- The reachability sample the bounded-backoff gate reads. One column per
-- fact: when the peer last failed to answer at all, and why. Kept apart from
-- ``last_error``/``last_error_at`` on purpose — those name the last recorded
-- FAULT, and an unreachable peer is not a fault, so a sleeping host must not
-- appear in the status endpoint's ``error_count``.

ALTER TABLE federation_peers
  ADD COLUMN IF NOT EXISTS last_unreachable_at TIMESTAMPTZ;

ALTER TABLE federation_peers
  ADD COLUMN IF NOT EXISTS last_unreachable_reason TEXT;
