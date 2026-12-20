-- migration: 0081_federation_peer_power_managed
-- target:    IBM Db2 12.1.x
-- purpose:   per-peer ``power_managed`` flag. Some hosts are suspended by a
--            power keeper when idle; an unreachable power-managed peer is
--            reported as 'sleeping' instead of 'degraded' and its state
--            change is logged at INFO. The flag changes wording and level
--            only — never transport, timing, or anything that could reach a
--            sleeping host. Default false keeps existing peers unchanged.
--
-- Db2 has no ADD COLUMN IF NOT EXISTS; the runner treats SQL0605W
-- (column already exists) as already-applied, matching 0071's contract.

ALTER TABLE federation_peers ADD COLUMN power_managed SMALLINT NOT NULL WITH DEFAULT 0;

-- The reachability sample the bounded-backoff gate reads. One column per
-- fact: when the peer last failed to answer at all, and why. Kept apart from
-- last_error/last_error_at on purpose: those name the last recorded FAULT,
-- and an unreachable peer is not a fault, so a sleeping host must not appear
-- in the status endpoint's error_count.

ALTER TABLE federation_peers ADD COLUMN last_unreachable_at TIMESTAMP;

ALTER TABLE federation_peers ADD COLUMN last_unreachable_reason VARCHAR(2000);
