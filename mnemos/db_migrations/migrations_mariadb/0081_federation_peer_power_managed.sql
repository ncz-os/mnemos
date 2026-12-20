-- migration: 0081_federation_peer_power_managed
-- target:    MariaDB 11.7+ / MySQL 8.0+ (one file, wire-compatible dialects)
-- purpose:   per-peer ``power_managed`` flag. Some hosts are suspended by a
--            power keeper when idle; an unreachable power-managed peer is
--            reported as 'sleeping' instead of 'degraded' and its state
--            change is logged at INFO. The flag changes wording and level
--            only — never transport, timing, or anything that could reach a
--            sleeping host. Default false keeps existing peers unchanged.
--
-- MariaDB 11.7 supports ADD COLUMN IF NOT EXISTS; the runner also treats
-- error 1060 (duplicate column) as already-applied.

ALTER TABLE federation_peers ADD COLUMN IF NOT EXISTS power_managed TINYINT(1) NOT NULL DEFAULT 0;

-- The reachability sample the bounded-backoff gate reads. One column per
-- fact: when the peer last failed to answer at all, and why. Kept apart from
-- last_error/last_error_at on purpose: those name the last recorded FAULT,
-- and an unreachable peer is not a fault, so a sleeping host must not appear
-- in the status endpoint's error_count.

ALTER TABLE federation_peers ADD COLUMN IF NOT EXISTS last_unreachable_at TIMESTAMP(6) NULL;

ALTER TABLE federation_peers ADD COLUMN IF NOT EXISTS last_unreachable_reason TEXT COLLATE utf8mb4_unicode_ci NULL;
