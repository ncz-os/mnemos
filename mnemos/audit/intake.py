"""Stable audit-chain operation names emitted by source intake."""

INTAKE_AUDIT_OPS = frozenset(
    {
        "intake_pulled",
        "intake_created",
        "intake_unchanged",
        "intake_dedup_hit",
        "intake_skipped",
        "intake_refused",
        "intake_failed",
    }
)
