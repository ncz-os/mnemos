-- migration: 0081_federation_peer_power_managed
-- target:    Oracle 23ai
-- purpose:   per-peer ``power_managed`` flag. Some hosts are suspended by a
--            power keeper when idle; an unreachable power-managed peer is
--            reported as 'sleeping' instead of 'degraded' and its state
--            change is logged at INFO. The flag changes wording and level
--            only — never transport, timing, or anything that could reach a
--            sleeping host. Default false keeps existing peers unchanged.
--
-- Oracle has no ADD COLUMN IF NOT EXISTS; the runner treats ORA-01430
-- (column already being added) as already-applied, matching 0071's contract.

ALTER TABLE federation_peers ADD power_managed NUMBER(1) DEFAULT 0 NOT NULL;

-- The reachability sample the bounded-backoff gate reads. One column per
-- fact: when the peer last failed to answer at all, and why. Kept apart from
-- last_error/last_error_at on purpose -- those name the last recorded FAULT,
-- and an unreachable peer is not a fault, so a sleeping host must not appear
-- in the status endpoint's error_count.

ALTER TABLE federation_peers ADD last_unreachable_at TIMESTAMP WITH TIME ZONE;

ALTER TABLE federation_peers ADD last_unreachable_reason VARCHAR2(2000);
