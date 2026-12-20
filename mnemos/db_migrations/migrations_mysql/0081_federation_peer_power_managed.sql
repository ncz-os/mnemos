-- migration: 0081_federation_peer_power_managed
-- target:    MySQL 8.0+
-- purpose:   per-peer ``power_managed`` flag. Some hosts are suspended by a
--            power keeper when idle; an unreachable power-managed peer is
--            reported as 'sleeping' instead of 'degraded' and its state
--            change is logged at INFO. The flag changes wording and level
--            only — never transport, timing, or anything that could reach a
--            sleeping host. Default false keeps existing peers unchanged.
--
-- MySQL has no ADD COLUMN IF NOT EXISTS (that is MariaDB syntax), so a
-- replay on an already-migrated database raises error 1060. The provisioning
-- helper swallows exactly that code (see _ensure_mysql_federation_power_managed
-- in mnemos/persistence/mysql.py), the same contract 0071 uses.

ALTER TABLE federation_peers ADD COLUMN power_managed TINYINT(1) NOT NULL DEFAULT 0;

-- The reachability sample the bounded-backoff gate reads. One column per
-- fact: when the peer last failed to answer at all, and why. Kept apart from
-- last_error/last_error_at on purpose: those name the last recorded FAULT,
-- and an unreachable peer is not a fault, so a sleeping host must not appear
-- in the status endpoint's error_count.

ALTER TABLE federation_peers ADD COLUMN last_unreachable_at TIMESTAMP(6) NULL;

ALTER TABLE federation_peers ADD COLUMN last_unreachable_reason TEXT COLLATE utf8mb4_unicode_ci NULL;
