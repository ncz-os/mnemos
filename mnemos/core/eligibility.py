"""Canonical memory eligibility predicates for processing and visibility."""

from __future__ import annotations

from mnemos.core.identity_sql import identity_comparison
from mnemos.core.secret_detection import VAULT_NAMESPACE, VAULTED_METADATA_KEY

MEMORY_ELIGIBILITY_PREDICATE = "deleted_at IS NULL AND archived_at IS NULL AND consolidated_into IS NULL"


def unmarked_vault_sql(column: str, *, dialect: str | None = None) -> str:
    """Match the top-level marker, preserving JSON types and empty values."""
    key = VAULTED_METADATA_KEY
    if dialect == "postgres":
        return (
            f"COALESCE({column}::jsonb -> '{key}', 'null'::jsonb) IN "
            """('null'::jsonb, 'false'::jsonb, '0'::jsonb, '""'::jsonb, '[]'::jsonb, '{}'::jsonb)"""
        )
    # The wrapper distinguishes the JSON boolean false from the string "false".
    if dialect in {"oracle", "db2"}:
        wrapper = (
            "WITH WRAPPER NULL ON ERROR EMPTY ARRAY ON EMPTY"
            if dialect == "oracle"
            else "RETURNING VARCHAR(4000) WITH UNCONDITIONAL ARRAY WRAPPER EMPTY ARRAY ON EMPTY NULL ON ERROR"
        )
        return (
            f"({column} IS NULL OR COALESCE(JSON_QUERY({column}, '$.{key}' {wrapper}), '[true]') "
            """IN ('[]','[null]','[false]','[0]','[0.0]','[""]','[[]]','[{}]'))"""
        )
    fallback = f"COALESCE(INSTR({column}, '{key}'), 0) = 0"
    value = f"JSON_EXTRACT({column}, '$.{key}')"
    if dialect in {"mysql", "mariadb"}:
        return (
            f"(CASE WHEN JSON_VALID({column}) THEN {value} IS NULL OR "
            f"CAST({value} AS BINARY) IN "
            """('null','false','0','0.0','""','[]','{}') """
            f"ELSE {fallback} END)"
        )
    return (
        f"(CASE WHEN JSON_VALID({column}) THEN CASE JSON_TYPE({column}, '$.{key}') "
        f"WHEN 'array' THEN JSON({value}) = '[]' WHEN 'object' THEN JSON({value}) = '{{}}' "
        f"ELSE COALESCE({value}, 0) IN (0, '') END ELSE {fallback} END)"
    )


def ordinary_history_sql(dialect: str) -> str:
    """Live vault exclusion for owner checks under a history write lock."""
    outside_vault = identity_comparison("namespace", f"'{VAULT_NAMESPACE}'", dialect, operator="<>")
    return f"{outside_vault} AND {unmarked_vault_sql('metadata', dialect=dialect)}"


def qualify_memory_predicate(predicate: str, alias: str = "m") -> str:
    """Qualify an unaliased memory predicate with the SQL table alias."""
    prefix = f"{alias}." if alias else ""
    qualified = predicate
    for column in ("deleted_at", "archived_at", "consolidated_into"):
        qualified = qualified.replace(column, f"{prefix}{column}")
    return qualified


def eligible_memory_predicate(alias: str = "m") -> str:
    return qualify_memory_predicate(MEMORY_ELIGIBILITY_PREDICATE, alias)


def _replica_fence_enabled() -> bool:
    """Resolve the F-3 replica fence switch; default ON when unresolvable."""
    try:
        from mnemos.core.config import federation_replica_fence_enabled

        return federation_replica_fence_enabled()
    except Exception:
        return True


def local_sweep_predicate(alias: str = "m") -> str:
    """F-3 (Fable report F2/F5): the guard every LOCAL sweep must carry.

    A replica (``federation_source IS NOT NULL``) converges only from its
    source. PERSEPHONE archival, ARTEMIS dedup, MORPHEUS consolidation and the
    deletion sweeps are local heuristics; rewriting a replica is permanent
    damage, because the receiver's durable sequence fence
    (``federation_journal.accept_event``) rejects the source's replay before
    any write. So each of them ANDs this fragment into its selection.

    Returns an empty string when ``MNEMOS_FEDERATION_REPLICA_FENCE`` is off,
    which restores the pre-fix selection exactly.
    """
    if not _replica_fence_enabled():
        return ""
    prefix = f"{alias}." if alias else ""
    return f"{prefix}federation_source IS NULL"


def with_local_sweep_predicate(predicate: str, alias: str = "m") -> str:
    """AND the replica fence onto an existing predicate."""
    fence = local_sweep_predicate(alias)
    return f"{predicate} AND {fence}" if fence else predicate


def eligible_for_morpheus(alias: str = "m") -> str:
    predicate = eligible_memory_predicate(alias)
    prefix = f"{alias}." if alias else ""
    vault_literal = VAULT_NAMESPACE.replace("'", "''")
    predicate = f"{predicate} AND ({prefix}namespace IS NULL OR {prefix}namespace <> '{vault_literal}')"
    return with_local_sweep_predicate(predicate, alias)


def eligible_for_compression(alias: str = "m", *, reject_private_parent: bool = False) -> str:
    predicate = eligible_memory_predicate(alias)
    prefix = f"{alias}." if alias else ""
    vault_literal = VAULT_NAMESPACE.replace("'", "''")
    predicate = f"{predicate} AND ({prefix}namespace IS NULL OR {prefix}namespace <> '{vault_literal}')"
    if reject_private_parent:
        predicate = f"{predicate} AND {prefix}permission_mode <> 400"
    return predicate


def _federation_include_private(include_private: bool | None) -> bool:
    """Resolve the trusted-feed scope: explicit arg wins, else server config.

    Kept lazy (import inside) so this pure predicate module carries no
    import-time dependency on the settings machinery.
    """
    if include_private is not None:
        return include_private
    try:
        from mnemos.core.config import federation_feed_include_private

        return federation_feed_include_private()
    except Exception:
        return False


def _world_digit(prefix: str, dialect: str | None) -> str:
    if dialect in {"oracle", "db2", "mysql", "mariadb"}:
        return f"MOD({prefix}permission_mode, 10)"
    return f"({prefix}permission_mode % 10)"


def eligible_for_federation(
    alias: str = "m", *, include_private: bool | None = None, dialect: str | None = None
) -> str:
    prefix = f"{alias}." if alias else ""
    vault_literal = VAULT_NAMESPACE.replace("'", "''")
    # World-read gate is opt-out on trusted feed servers (full-corpus
    # federation). The vault exclusion and federation_source loop-guard
    # below ALWAYS apply. See config.federation_feed_include_private.
    world_read = "" if _federation_include_private(include_private) else f"AND {_world_digit(prefix, dialect)} >= 4 "
    return (
        f"{prefix}federation_source IS NULL "
        f"{world_read}"
        f"AND {eligible_memory_predicate(alias)} "
        f"AND ({prefix}namespace IS NULL OR {prefix}namespace <> '{vault_literal}') "
        f"AND {unmarked_vault_sql(prefix + 'metadata', dialect=dialect)}"
    )


def eligible_for_federation_export(
    alias: str = "m", *, include_private: bool | None = None, dialect: str | None = None
) -> str:
    """DOCUMENTATION-ONLY mirror of what CHARON's export counts (F-15).

    ``fetch_visible_export_memory_ids`` filters ``deleted_at IS NULL``, owner,
    namespace and non-vault -- it has no ``federation_source`` term. So a row
    that arrived here from another peer, with ``archived_at`` set, or with
    ``consolidated_into`` set, is exportable by CHARON's definition but is
    NOT served by ``eligible_for_federation`` above.

    That difference is deliberate for the two lifecycle cases (an archived or
    consolidated row is a revocation, not live content) and is a real gap for
    the ``federation_source`` case: the federation journal triggers
    (0062/0064) only journal rows whose ``federation_source`` IS NULL, so such
    a row has no publishable event and can never be served at all.

    This function exists so the two definitions are diffable in one place and
    so ``tests/test_federation_parity_reconcile.py`` can assert the gap
    explicitly. It is not wired into any query path: closing the
    ``federation_source`` case needs a trigger change on all six backends and
    is out of scope for F-15. ``replica_parity`` reports those rows as
    ``unreachable`` rather than as a permanent ``missing`` deficit.

    F-2: the parity report DOES read a population with this predicate
    (``fetch_source_charon_export_keyset_page``) so the gap is measurable
    rather than asserted. What it measures is the difference between what
    the source EXPORTS and what the source can PUBLISH -- see
    ``eligible_for_federation_export_owned``.
    """
    prefix = f"{alias}." if alias else ""
    vault_literal = VAULT_NAMESPACE.replace("'", "''")
    world_read = "" if _federation_include_private(include_private) else f"AND {_world_digit(prefix, dialect)} >= 4 "
    return (
        f"{prefix}deleted_at IS NULL "
        f"{world_read}"
        f"AND ({prefix}namespace IS NULL OR {prefix}namespace <> '{vault_literal}') "
        f"AND {unmarked_vault_sql(prefix + 'metadata', dialect=dialect)}"
    )


def eligible_for_federation_export_excluding_peer(
    alias: str = "m",
    *,
    peer_name: str | None = None,
    include_private: bool | None = None,
    dialect: str | None = None,
) -> str:
    """CHARON's export definition, minus the rows received FROM ``peer_name``.

    F-2. ``eligible_for_federation_export`` counts every row the node
    holds, including the rows it received BY FEDERATION. On a replica
    that is every row it pulled from the peer it is comparing against --
    so the export set and the feed set would differ by exactly the
    replica's own corpus, and the difference would be reported as
    "unreachable" ids that have nothing to do with the source.

    Excluding the rows that came from THE PEER BEING COMPARED removes
    that artefact while keeping the population the ADR names: a row that
    arrived from ANOTHER peer, or that is archived, or that is
    consolidated, is exportable by CHARON's definition and 404s on by-id
    -- the F-2 population. Those rows are exactly the difference between
    "what this node exports" and "what this node can publish".

    The exclusion is by ``federation_source``, the column that records
    which peer a received row came from. It is a no-op on a source node
    (no row there carries the peer's name), and on a replica it removes
    precisely the rows the replica pulled from that peer.
    """
    prefix = f"{alias}." if alias else ""
    vault_literal = VAULT_NAMESPACE.replace("'", "''")
    world_read = "" if _federation_include_private(include_private) else f"AND {_world_digit(prefix, dialect)} >= 4 "
    exclude_peer = ""
    if peer_name:
        peer_literal = str(peer_name).replace("'", "''")
        exclude_peer = f"AND ({prefix}federation_source IS NULL OR {prefix}federation_source <> '{peer_literal}') "
    return (
        f"{prefix}deleted_at IS NULL "
        f"{world_read}"
        f"{exclude_peer}"
        f"AND ({prefix}namespace IS NULL OR {prefix}namespace <> '{vault_literal}') "
        f"AND {unmarked_vault_sql(prefix + 'metadata', dialect=dialect)}"
    )


def eligible_for_federation_tombstone(
    alias: str = "m", *, include_private: bool | None = None, dialect: str | None = None
) -> str:
    prefix = f"{alias}." if alias else ""
    vault_literal = VAULT_NAMESPACE.replace("'", "''")
    world_read = "" if _federation_include_private(include_private) else f"AND {_world_digit(prefix, dialect)} >= 4 "
    return (
        f"{prefix}federation_source IS NULL "
        f"{world_read}"
        f"AND {prefix}deleted_at IS NULL "
        f"AND {prefix}archived_at IS NULL "
        f"AND {prefix}consolidated_into IS NOT NULL "
        f"AND ({prefix}namespace IS NULL OR {prefix}namespace <> '{vault_literal}') "
        f"AND {unmarked_vault_sql(prefix + 'metadata', dialect=dialect)}"
    )


def eligible_for_federation_withdrawal(
    alias: str = "m", *, include_private: bool | None = None, dialect: str | None = None
) -> str:
    """F07: select rows that have LEFT the live federation feed so the HTTP
    feed can emit an explicit, ordered withdrawal/tombstone event for them.

    The mirror image of ``eligible_for_federation`` minus the consolidation
    branch (which has its own ``eligible_for_federation_tombstone`` form
    because it carries a redirect target — a "go look at canonical id X"
    tombstone, not a "drop id X" withdrawal). The vault exclusion and
    ``federation_source IS NULL`` loop-guard ALWAYS apply — a row that was
    never exported never produces a withdrawal (so a vault row that was
    never federated stays absent from the wire entirely, mirroring the
    live branch's credential-boundary behavior). And a row that has been
    moved INTO the secret-vault namespace by hand cannot produce a
    withdrawal either: the credential boundary is one-way. Once a row
    enters the vault it stays in the vault and never appears on the wire
    (live OR withdrawal); a receiver never had the row to begin with,
    so there is no row to drop.

    Trigger conditions (any one is sufficient — union, not intersection):
      - ``deleted_at IS NOT NULL`` (soft-delete)
      - ``archived_at IS NOT NULL`` (archive)
      - ``permission_mode`` no longer passes the world-read gate AND the
        trusted-feed posture is OFF (i.e. ``MNEMOS_FEDERATION_FEED_INCLUDE_PRIVATE=0``
        only; in the trusted-LAN posture the world-read bit never gates
        export and so "made private" is meaningless — keep sharing).

    The caller is responsible for naming the timestamp column used for
    cursor ordering (typically ``m.updated``).
    """
    prefix = f"{alias}." if alias else ""
    vault_literal = VAULT_NAMESPACE.replace("'", "''")
    trust_posture = _federation_include_private(include_private)
    # Offsite / multi-tenant: rows that lost their world-read bit must
    # also produce a withdrawal so a polling replica drops them. In the
    # trusted-LAN posture the world-read bit never gates export and so
    # "made private" is meaningless — keep sharing, no withdrawal.
    if trust_posture:
        world_read_branch = ""
    else:
        world_read_branch = f"OR {_world_digit(prefix, dialect)} < 4 "
    return (
        f"{prefix}federation_source IS NULL "
        f"AND {prefix}consolidated_into IS NULL "
        f"AND ({prefix}namespace IS NULL OR {prefix}namespace <> '{vault_literal}') "
        f"AND {unmarked_vault_sql(prefix + 'metadata', dialect=dialect)} "
        f"AND ("
        f"{prefix}deleted_at IS NOT NULL "
        f"OR {prefix}archived_at IS NOT NULL "
        f"{world_read_branch}"
        f")"
    )


__all__ = [
    "MEMORY_ELIGIBILITY_PREDICATE",
    "eligible_for_compression",
    "eligible_for_federation",
    "eligible_for_federation_export",
    "eligible_for_federation_tombstone",
    "eligible_for_federation_withdrawal",
    "eligible_for_morpheus",
    "eligible_memory_predicate",
    "local_sweep_predicate",
    "qualify_memory_predicate",
    "unmarked_vault_sql",
    "with_local_sweep_predicate",
]
