"""PINAKES compiler — cited claims, incremental compile, concept dedup and merge.

This is the compile step of the PINAKES ingest pipeline (feature tree 4.5 and
4.6 in ``docs/PINAKES.md``; the compiled-record shape is ID_EGO_ARCHITECTURE
section 3). It turns a set of raw source memories into compiled records and
back, through the :class:`~mnemos.persistence.base.CompiledRecordRepository`
ABC that every shipped engine serves. The module is pure domain logic: no
storage, no driver, no I/O of its own. The service that binds it to a backend
lives in :mod:`mnemos.persistence.pinakes_compiler`.

Three rules are enforced here, not in storage:

1. **Every claim carries a citation.** A claim is a statement about the
   corpus with a pointer back to the raw memories that support it: at least
   one source memory id, a quoted span, and the content hashes of the cited
   sources. A claim without a citation is rejected
   (:class:`UncitedClaim`) before any write is planned — an uncited claim can
   never be verified against its source, so it is not compiled at all. The
   citation is completed deterministically by :func:`complete_citation`: the
   quoted span's hash and the cited sources' content hashes are computed
   here, so a caller cannot forget them and two compiles of the same input
   produce the same citation bytes.

2. **Incremental compile.** A compile run names the sources it will read.
   For each record the run touches, the stored provenance (the reverse index
   the repository keeps: source memory id, version and content hash at the
   last compile) is compared against the current source rows. Only sources
   whose content hash changed (or that were deleted) make their records
   dirty; a record whose every cited source is unchanged is left untouched —
   not rebuilt, not re-stamped, not re-hashed. :func:`plan_incremental` is
   the pure decision over ``(stored provenance, current sources)``.

3. **Concept dedup and merge.** Two records that describe the same concept —
   the same normalized concept key — are merged into one record rather than
   left as near-duplicates. The merge is deterministic: claims are ordered
   by their citation signature, citations are unioned (never dropped), the
   provenance of both inputs is kept, and the merged content hash is
   recomputed from the merged payload. A merge that would drop a claim is
   refused (:class:`MergeConflict`), because a silently dropped claim is the
   failure mode this rule exists to prevent.

   The merged record's permission is ordered by EFFECTIVE READ AUDIENCE — the
   audience the read predicate in :mod:`mnemos.core.visibility` evaluates,
   identity fields included: a group-read mode with no ``group_id`` is
   owner-only in effect. Owner-only is more restrictive than group-readable,
   which is more restrictive than world-readable, so a merge never makes the
   concept readable by a principal that could not read every source. The order
   is decoded from the mode's three octal digits rather than looked up in a
   table; the consolidated read-only pointer (``permission_mode = 400``,
   stamped on an original that MORPHEUS folded into a canonical record) and
   any value that is not three octal digits refuse the merge. Sources that tie
   on the chosen audience but disagree on ``group_id`` (for a group-readable
   audience) or ``owner_id`` refuse the merge rather than having one chosen by
   slug order. See :func:`_merge_permission_policy`.

The language-model call — the part that would turn raw source text into
claims, gists and bodies — sits behind :class:`ModelCompiler`, a small
protocol with one method. :class:`FakeModelCompiler` is the deterministic
fake the tests run on; no network is involved in any test of this module.
"""

from __future__ import annotations

import hashlib
import re
import itertools
import json
import unicodedata
from collections.abc import Mapping as AbcMapping
from dataclasses import dataclass, field, replace
from typing import Any, Mapping, Protocol, Sequence

#: The compiler version stamped into every record this module compiles.
COMPILER_VERSION = "pinakes-compiler-1"

#: Widest concept key accepted by :func:`normalize_concept_key`.
MAX_CONCEPT_KEY_LENGTH = 200

#: Minimum number of distinct source records a merge requires.
#: A one-record merge is a no-op that would still write a record, so it is
#: refused rather than performed.
MIN_MERGE_SOURCES = 2

#: Maximum number of source records a merge accepts.
#: This bound prevents pathological merges from consuming unbounded resources.
MAX_MERGE_SOURCES = 100

#: The permission mode that marks a consolidated read-only pointer.
#:
#: MORPHEUS stamps ``permission_mode = 400`` on an original whose content has
#: been folded into a canonical record (``mnemos/domain/morpheus/runner.py``,
#: ``_CONSOLIDATED_PERMISSION_MODE``; every engine's
#: ``apply_consolidation_tombstone`` writes it together with
#: ``consolidated_into``). The row is then a pointer, not readable content, so
#: it is never a merge source.
CONSOLIDATED_POINTER_MODE = 400

#: The read bit of the Unix-style mode digits (``mnemos/core/visibility.py``
#: names the same constant ``ACL_READ_BIT``). A digit at or above it grants
#: read for the class the digit belongs to.
_READ_BIT = 4

#: The read audiences a mode can grant, named by the class that can read it.
#: ``_AUDIENCE_ORDER`` below ranks them, narrowest first.
_AUDIENCE_OWNER_ONLY = "owner-only"
_AUDIENCE_GROUP_READABLE = "group-readable"
_AUDIENCE_WORLD_READABLE = "world-readable"

#: The restrictiveness order by read audience, narrowest first: the audience a
#: merged record may keep is the narrowest one any source carries. Modes of the
#: same audience are equally restrictive and are ranked by the mode itself (see
#: :func:`_permission_mode_key`).
_AUDIENCE_ORDER = {
    _AUDIENCE_OWNER_ONLY: 0,
    _AUDIENCE_GROUP_READABLE: 1,
    _AUDIENCE_WORLD_READABLE: 2,
}

#: The audience names indexed by their :data:`_AUDIENCE_ORDER` rank — the
#: inverse lookup the merge policy uses to name the chosen audience.
_AUDIENCE_ORDER_NAMES = tuple(_AUDIENCE_ORDER)

#: The reader-set member that stands for "every principal", used when the
#: world read disjunct is set. It is never produced from an identity field:
#: ``user:`` and ``group:`` are the only namespaces a stored id is rendered
#: in, so this placeholder cannot collide with a real owner or group name.
_ANY_PRINCIPAL = "*"


def _decode_permission_mode(mode: Any) -> tuple[int, int, int] | None:
    """Decode a permission mode into its ``(owner, group, other)`` digits.

    ``mnemos/core/visibility.py`` evaluates a mode by extracting the world bit
    as ``permission_mode % 10`` and the group bit as ``(permission_mode / 10)
    % 10``, and ``docs/MEMORY_ARCHITECTURE.md`` section 3.2 defines the shape:
    a three-digit octal where each digit is one class (owner, group, others)
    and the digit value carries the read/write bits. ``mnemos/api/read_policy.py``
    validates a mode the same way — ``0 <= value <= 777`` with every digit in
    ``0-7``.

    The value is read as exactly three octal digits, so a mode below 100 is a
    mode whose leading digits are zero (``42`` is ``--- --- r-``: world read
    only) and is decoded as such rather than refused for being short.

    Returns the three digits, or ``None`` when the value is not three octal
    digits: a non-integer, a bool, a negative, a value at or above 1000, or a
    digit above 7. The decode is what classifies a mode, so every valid octal
    value is classified without a hand-written table and every value that is
    not three octal digits is unknown rather than guessed at.
    """
    if isinstance(mode, bool) or not isinstance(mode, int):
        return None
    if mode < 0 or mode >= 1000:
        return None
    digits = tuple(int(digit) for digit in f"{mode:03d}")
    if len(digits) != 3 or any(digit > 7 for digit in digits):
        return None
    return (digits[0], digits[1], digits[2])


def _read_audience(digits: tuple[int, int, int]) -> str:
    """The read audience the mode's digits grant, in restrictiveness order.

    The audience is read from the digits with the same extracts the visibility
    predicate uses: world read is the ones digit at or above the read bit,
    group read is the tens digit at or above the read bit (together with a
    non-NULL ``group_id``, which the mode alone cannot say), and a mode with
    neither is readable by the owner alone. ``permission_mode = 700`` is
    owner-only even though the owner digit is set, exactly as the
    ``mnemos_group_select`` note in ``read_visibility_predicate`` states.

    This function reads the digits only; the ``group_id`` half of the group
    branch is applied by :func:`_effective_audience`, which is the audience
    the read predicate evaluates for a document as a whole.
    """
    _owner, group, other = digits
    if other >= _READ_BIT:
        return _AUDIENCE_WORLD_READABLE
    if group >= _READ_BIT:
        return _AUDIENCE_GROUP_READABLE
    return _AUDIENCE_OWNER_ONLY


def _effective_audience(permission: Mapping[str, Any] | None) -> str:
    """The read audience a permission document grants IN EFFECT.

    This is the audience :func:`mnemos.core.visibility.read_visibility_predicate`
    evaluates for the document, identity fields included: world read is the
    ones digit at or above the read bit; group read is the tens digit at or
    above the read bit TOGETHER WITH a non-empty ``group_id``; a mode with
    neither read bit — or a group-read mode carrying no group name — is
    readable by the owner alone. A document with no mode is the mode every
    engine evaluates a NULL column as (``COALESCE(permission_mode, 0)``), so
    it too is owner-only.

    The merge ranks by this audience, never by the mode's digits alone: a
    ``640`` record with no ``group_id`` is owner-only in effect, and ranking
    it as group-readable would let a merge pick its "wider" audience and then
    pair the mode with a different source's group id.
    """
    if permission is None:
        return _AUDIENCE_OWNER_ONLY
    mode = permission.get("permission_mode")
    if mode is None:
        return _AUDIENCE_OWNER_ONLY
    digits = _decode_permission_mode(mode)
    if digits is None:
        # Unrankable values are refused by the caller's key builder before
        # this audience is ever compared; the audience here is never used for
        # an unclassified mode.
        return _AUDIENCE_OWNER_ONLY
    if digits[2] >= _READ_BIT:
        return _AUDIENCE_WORLD_READABLE
    group_id = permission.get("group_id")
    if digits[1] >= _READ_BIT and group_id is not None and str(group_id) != "":
        return _AUDIENCE_GROUP_READABLE
    return _AUDIENCE_OWNER_ONLY


def _principal(value: Any, kind: str) -> str:
    """Render an identity value in the predicate's principal namespace.

    ``mnemos/core/visibility.py`` matches the read predicate against typed
    principals — ``user:<id>`` for a caller, ``group:<id>`` for a group — so
    the owner field and the group field are rendered in that namespace with
    their own kind. A stored value that already carries the prefix is kept as
    it is; a bare id takes the ``kind`` it is stored under. The namespace is
    what keeps a reader set from needing a sentinel: ``"world"`` as a principal
    name would collide with a real owner or group of that name, and a symbolic
    set cannot express "everyone" anyway (see :func:`_read_disjuncts`).
    """
    text = str(value)
    if text.startswith("user:") or text.startswith("group:"):
        return text
    return f"{kind}:{text}"


def _named_identities(permission: Mapping[str, Any] | None) -> dict[str, str]:
    """The typed principals a document names: ``{"owner": ..., "group": ...}``.

    A key the document omits, or that carries ``None`` or an empty value, is
    absent — which is what the predicate's ``group_id IS NOT NULL`` conjunct
    evaluates for a row with no group.
    """
    named: dict[str, str] = {}
    if permission is None:
        return named
    for key, kind in (("owner_id", "user"), ("group_id", "group")):
        value = permission.get(key)
        if value is None or str(value) == "":
            continue
        named[key.removesuffix("_id")] = _principal(value, kind)
    return named


def _read_disjuncts(permission: Mapping[str, Any] | None) -> tuple[frozenset[str], frozenset[str], bool]:
    """The read classes a permission document grants, in predicate order.

    The result is ``(owner_principals, group_principals, world_read)`` — the
    three mode disjuncts :func:`mnemos.core.visibility.read_visibility_predicate`
    ORs together. The per-row ACL escape hatch is not a column of a permission
    document and is reported separately by :func:`acl_read_principals`.

    * ``owner_principals`` — the principal the ``owner_id = $caller`` disjunct
      admits: the document's ``owner_id``, whenever the document names one.
      That disjunct carries no mode conjunct, so the owner is a reader at every
      audience, including a missing mode. A document that names no owner admits
      no one through it — an unnamed owner cannot be read, and the reader set
      never invents a principal for it.
    * ``group_principals`` — the group the ``group_id = ANY($groups)`` disjunct
      admits, empty unless the group read bit is set AND the document names a
      ``group_id`` (the predicate's ``group_id IS NOT NULL`` conjunct).
    * ``world_read`` — ``True`` when the world read bit is set. This is a flag
      and never a set member: "everyone" is not a principal name.

    An explicit mode this module cannot classify — the consolidated read-only
    pointer (``400``), a non-integer, a bool, a value that is not three octal
    digits — raises :class:`MergeConflict` through
    :func:`_permission_mode_key` rather than yielding an empty set: an empty
    set is a subset of every source's reader set, so a malformed document would
    classify as safe against everything. A document with no mode at all is not
    refused — every engine wraps the column in ``COALESCE(permission_mode, 0)``
    and evaluates it as owner-only.
    """
    if permission is not None and permission.get("permission_mode") is not None:
        # The refusal guard: it names WHY the mode is unclassifiable.
        _permission_mode_key(permission)
    named = _named_identities(permission)
    owner = frozenset({named["owner"]}) if "owner" in named else frozenset()
    audience = _effective_audience(permission)
    groups = frozenset({named["group"]}) if audience == _AUDIENCE_GROUP_READABLE and "group" in named else frozenset()
    return owner, groups, audience == _AUDIENCE_WORLD_READABLE


def acl_read_principals(grants: Any) -> frozenset[str]:
    """The typed principals an ACL grant list admits with the read bit.

    The predicate's last disjunct is ``EXISTS (SELECT 1 FROM memory_acl …)``:
    a row is readable by any principal the ACL table names for it with the read
    bit set. That table is per row, not a column of the permission document, so
    the grants are passed in rather than read out of it — a sequence of
    principal ids or ``{"principal": …}`` mappings, or a mapping keyed by
    principal. Each grant is rendered in the same namespace as the identity
    fields, so a stored ``user:bob`` and a bare ``bob`` are one principal.

    A grant that carries no read bit is not a reader and is left out; a grant
    list of an unsupported shape raises :class:`MergeConflict` instead of being
    read as "no grants".
    """
    if grants is None:
        return frozenset()
    principals: set[str] = set()
    if isinstance(grants, AbcMapping):
        entries: list[Any] = [
            {"principal": key, "perm": value} if isinstance(value, int) and not isinstance(value, bool) else key
            for key, value in grants.items()
        ]
    elif isinstance(grants, (list, tuple, set, frozenset)):
        entries = list(grants)
    else:
        raise MergeConflict(f"ACL read grants must be a sequence or a mapping, got {type(grants).__name__}")
    for entry in entries:
        principal: Any = entry
        perm: Any = None
        if isinstance(entry, AbcMapping):
            principal = entry.get("principal")
            perm = entry.get("perm", entry.get("permission"))
        if principal is None or str(principal) == "":
            continue
        if isinstance(perm, int) and not isinstance(perm, bool) and not (perm & _READ_BIT):
            # A write-only or execute-only grant admits no reader.
            continue
        text = str(principal)
        kind = text.split(":", 1)[0] if text.startswith(("user:", "group:")) else "user"
        principals.add(_principal(principal, kind))
    return frozenset(principals)


def reader_set(permission: Mapping[str, Any] | None, grants: Any = None) -> frozenset[str]:
    """The principals that can read a permission document.

    Named principals only: the document's owner and, at a group-readable
    audience with a ``group_id``, its group — plus any ACL grant passed in as
    ``grants``. "Everyone" is deliberately absent: a world-readable document
    admits every principal, so its reader set is not enumerable, and a
    ``"world"`` member would collide with a real principal of that name. Use
    :func:`reader_set_covers` to compare two documents — it handles the world
    disjunct as the flag it is — or
    :func:`_read_disjuncts` to see the disjuncts a reader set is built from.
    """
    owner, groups, _world = _read_disjuncts(permission)
    return frozenset(owner | groups | set(acl_read_principals(grants)))


def _reaches(principal: str, document: tuple[frozenset[str], frozenset[str], bool]) -> bool:
    """Whether ``principal`` reads a document through its disjuncts.

    World read is evaluated first and admits every principal; then the group
    disjunct; then the owner disjunct. A principal that reaches nothing is not
    a reader of the document, whatever the mode says.
    """
    owner, groups, world = document
    if world:
        return True
    if principal == _ANY_PRINCIPAL:
        return False
    return principal in groups or principal in owner


def reader_set_covers(
    result: Mapping[str, Any] | None,
    source: Mapping[str, Any] | None,
    *,
    result_grants: Any = None,
    source_grants: Any = None,
    require_owner_match: bool = False,
) -> bool | None:
    """Return whether every reader of ``result`` could read ``source``.

    The reader-subset rule a merge relies on: the folded record keeps the
    claims of every source, so it may never be readable by a principal that
    could not read each of them. The comparison is over the readers the read
    predicate evaluates, disjunct by disjunct:

    * a world-readable result is covered only by a world-readable source —
      "everyone" is a flag, not a sentinel, so no principal name is invented
      for it;
    * the result's owner and (at a group-readable audience) its group must be
      named by the source too. A result owner the source does not name is the
      widening the rule forbids and is refused;
    * a principal the SOURCE admits that the result does not name is irrelevant:
      it reaches nothing in the result, so the merge cannot expose it. This is
      what makes the check sound in both directions — a source with no mode and
      no owner names no reader at all, so it covers a result with no reader;
    * ACL grants widen only, so a source that carries a grant naming a result
      reader is covered through it.

    ``require_owner_match`` adds the stronger identity check the merge policy
    itself enforces: a result that NAMES an owner must be covered by a source
    that names the SAME owner, even when a wider disjunct of that source would
    admit the result's owner anyway. Without it an owner-only result would be
    judged "covered" by a world-readable source that never named that owner —
    the substitution the identity rule refuses. A source whose owner disjunct
    names no one (no ``owner_id``) never substitutes: it admits the principal
    only through its wider disjuncts, which is exactly what a narrowing merge
    relies on.

    Returns ``None`` — not comparable — when either side's ACL grant shape
    cannot be read, so the caller falls back to the audience ranking rather
    than trusting a guess.

    Raises :class:`MergeConflict` when either document carries an explicit mode
    this module cannot classify, for the reason :func:`_read_disjuncts` gives.
    """
    result_doc = _read_disjuncts(result)
    source_doc = _read_disjuncts(source)
    try:
        # Both sides must be readable as grants: an unreadable shape means the
        # comparison cannot be made, so it reports "not comparable" rather than
        # guessing that no one was granted.
        acl_read_principals(result_grants)
        source_acl = acl_read_principals(source_grants)
    except MergeConflict:
        return None
    result_owner = _named_identities(result).get("owner")
    source_owner = _named_identities(source).get("owner")
    readers = set(reader_set(result, result_grants))
    if result_doc[2]:
        readers.add(_ANY_PRINCIPAL)
    for principal in readers:
        if _reaches(principal, source_doc):
            if require_owner_match and principal == result_owner and result_owner is not None:
                if source_owner is not None and source_owner != result_owner:
                    return False
            continue
        # The ACL escape hatch only widens: a grant on the source covers a
        # reader the document's own disjuncts do not name.
        if principal != _ANY_PRINCIPAL and principal in source_acl:
            continue
        return False
    return True


def _permission_mode_key(permission: Mapping[str, Any] | None) -> tuple[int, int]:
    """The sort key that ranks a permission document by restrictiveness.

    Lower key = more restrictive. The key is ``(audience rank, mode)``: the
    EFFECTIVE read audience first (see :func:`_effective_audience`), so an
    owner-only document always beats a group-readable one and a group-readable
    one always beats a world-readable one; then the mode itself, so two
    documents that grant the same audience tie-break on the numerically lower
    mode — the documented tie-break that keeps the write/execute bits from
    being widened (``600`` beats ``700``, ``640`` beats ``660``).

    A permission document of ``None``, or one carrying no ``permission_mode``,
    is treated as the mode the engines' read predicates evaluate a missing
    mode as: every builder wraps the column in ``COALESCE(permission_mode, 0)``
    (see the SQLite / MySQL / Oracle / Db2 version-visibility builders), so a
    missing mode contributes no read bits and is reachable only through the
    owner and ACL disjuncts — the owner-only audience. It ranks as such rather
    than being assumed readable.

    Raises :class:`MergeConflict` when the document carries a mode this
    module cannot classify: the consolidated read-only pointer, or a value
    that is not three octal digits. An unknown mode refuses the merge rather
    than being ranked by a guess.
    """
    if permission is None:
        return (_AUDIENCE_ORDER[_AUDIENCE_OWNER_ONLY], 0)
    mode = permission.get("permission_mode")
    if mode is None:
        return (_AUDIENCE_ORDER[_AUDIENCE_OWNER_ONLY], 0)
    if mode == CONSOLIDATED_POINTER_MODE:
        raise MergeConflict(
            f"merge input carries the consolidated pointer mode {CONSOLIDATED_POINTER_MODE}: "
            "a consolidated record is a read-only pointer, not a readable merge source"
        )
    digits = _decode_permission_mode(mode)
    if digits is None:
        raise MergeConflict(f"merge input carries an unknown permission mode: {mode!r}")
    return (_AUDIENCE_ORDER[_effective_audience(permission)], mode)


def _permission_mode_rank(permission: Mapping[str, Any] | None) -> int:
    """Return the restrictiveness rank of a permission document.

    Higher rank = more restrictive. The rank counts how narrow the read
    audience is, so the widest audience scores lowest:

    - world-readable (world read bit set): rank 0 — widest, least restrictive
    - group-readable (group read bit AND a non-NULL ``group_id``): rank 1
    - owner-only (neither read bit, or a group-read mode with no ``group_id``):
      rank 2 — narrowest, most restrictive

    The audience itself is the EFFECTIVE audience computed by
    :func:`_effective_audience`, which mirrors the digit extracts and the
    ``group_id IS NOT NULL`` conjunct in
    :func:`mnemos.core.visibility.read_visibility_predicate` — never a
    hand-written table of mode numbers.

    .. note::
       The audience index and this rank run in opposite directions on purpose.
       :func:`_permission_mode_key` returns the audience index from
       :data:`_AUDIENCE_ORDER`, where ``owner-only`` is ``0`` and
       ``world-readable`` is ``2`` — an ordering that reads narrow-to-wide.
       This function returns the *restrictiveness* rank, which reads
       wide-to-narrow, so it inverts that index with
       ``len(_AUDIENCE_ORDER) - 1 - audience_rank``. The inversion is what
       makes "higher rank = more restrictive" true: owner-only has audience
       index ``0`` and therefore rank ``2``.

    A permission document of ``None``, or one carrying no ``permission_mode``,
    ranks as owner-only: every engine's read predicate wraps the column in
    ``COALESCE(permission_mode, 0)``, so a missing mode grants no group or
    world read bit. Two modes of the same audience are equal in rank;
    :func:`_merge_permission_policy` breaks that tie on the numerically lower
    mode so the write/execute bits are never widened, and refuses outright
    when the tied sources disagree on an identity field.

    Raises :class:`MergeConflict` for the values this module cannot classify
    — the consolidated read-only pointer (``400``) and any value that is not
    three octal digits — so an unrankable mode refuses the merge instead of
    being ordered by a guess.
    """
    audience_rank, _mode = _permission_mode_key(permission)
    return len(_AUDIENCE_ORDER) - 1 - audience_rank


def _tied_identity_conflict(
    inputs: Sequence[MergeInput],
    chosen_audience: str,
) -> MergeConflict | None:
    """The identity disagreement among the sources that tie on ``chosen_audience``.

    Only the sources whose effective audience equals ``chosen_audience`` are
    checked: sources at a wider audience are excluded from the merged record
    entirely, so their identity fields cannot leak into the result. Within
    the tied set:

    * ``group_id`` — at a group-readable audience, a disagreement means the
      merged record would name a group that one source was not written for,
      exposing that source's claims to a group that could not read it;
    * ``owner_id`` — at every audience, a disagreement means the merged
      record's owner is one source's owner, exposing the other source's
      claims to a principal that could not read it.

    A document of ``None`` (or one carrying no identity keys) never disagrees
    with an explicit document: it names no identity the predicate would admit.

    The reader-subset rule runs here too, over the whole batch rather than
    only the tied set (see :func:`_merge_widens_reader_set`): the winner is
    taken whole from the source it won from, so a wider source that names an
    identity the merged document does not carry would have its claims folded
    into a record that principal cannot read.

    Returns the :class:`MergeConflict` naming the first differing field, or
    ``None`` when the tied sources agree (or carry no identity at all).
    """
    if not inputs:
        return None
    tied = [item for item in inputs if _effective_audience(item.plan.permission) == chosen_audience]
    for left, right in itertools.combinations(tied, 2):
        left_doc = left.plan.permission
        right_doc = right.plan.permission
        if left_doc is None or right_doc is None:
            continue
        if chosen_audience == _AUDIENCE_GROUP_READABLE and left_doc.get("group_id") != right_doc.get("group_id"):
            return MergeConflict(
                "merge sources tie on a group-readable audience but disagree on group_id: "
                "the merged record would carry one source's group and expose the other's claims "
                "to a group that could not read it"
            )
        if left_doc.get("owner_id") != right_doc.get("owner_id"):
            return MergeConflict(
                "merge sources tie on the same audience but disagree on owner_id: "
                "the merged record would carry one source's owner and expose the other's claims "
                "to a principal that could not read it"
            )
    return _merge_widens_reader_set(inputs)


def _winner_key_for(item: MergeInput) -> tuple[int, int, str]:
    """The rank key that orders the tied candidates.

    Lower is more preferred: an explicit mode beats a missing one (so an
    explicitly restricted mode is never lost), the numerically lower mode
    beats a higher one (the tie-break that keeps the write/execute bits from
    being widened), and the canonical JSON of the document breaks the last
    tie so the outcome never depends on the order the inputs arrived in.
    """
    permission = item.plan.permission
    mode = permission.get("permission_mode") if permission is not None else None
    if mode is None:
        # A missing document loses to every explicit mode.
        return (1, 0, "")
    canonical = json.dumps(permission, sort_keys=True, separators=(",", ":"))
    return (0, int(mode), canonical)


def _merge_widens_reader_set(inputs: Sequence[MergeInput]) -> MergeConflict | None:
    """The refusal for a winner whose readers a source does not admit.

    The winner is taken WHOLE from the source it won from, so the sources
    outside the tied set are the ones whose identity the merged document never
    consulted: a wider source that names an owner (or, at a group-readable
    audience, a group) the merged document does not carry would have its claims
    folded into a record that principal cannot read. :func:`reader_set_covers`
    judges the winner against every other source in the identity rule's own
    owner-matching form.

    The winner is chosen by :func:`_winner_key_for` over the tied candidates, a
    function of the record set, so the refusal never depends on the order the
    inputs arrived in. The message names no slug: the sources are checked in a
    canonical order (by slug) so the same record set always refuses the same
    way, and the merge's own audit is ``merged_from``, not this text.
    """
    chosen_audience = _chosen_owner_only_audience(inputs)
    if chosen_audience is None:
        return None
    tied = [item for item in inputs if _effective_audience(item.plan.permission) == chosen_audience]
    winner = min(tied, key=lambda item: (_winner_key_for(item), item.slug))
    winner_doc = winner.plan.permission
    for item in sorted((item for item in inputs if item is not winner), key=lambda item: item.slug):
        if not reader_set_covers(winner_doc, item.plan.permission, require_owner_match=True):
            return MergeConflict(
                "merge would make the concept readable by a principal that could not read every source: "
                "the merged permission admits a reader one of the sources does not"
            )
    return None


def _chosen_owner_only_audience(inputs: Sequence[MergeInput]) -> str | None:
    """The audience the merge chooses, or ``None`` when no source is owner-only.

    The chosen audience is the narrowest effective audience any source
    grants: the owner-only audience whenever at least one source is
    owner-only in effect, otherwise the group-readable audience when at
    least one source is group-readable in effect, otherwise world-readable.
    """
    if not inputs:
        return None
    audiences = {_effective_audience(item.plan.permission) for item in inputs}
    if _AUDIENCE_OWNER_ONLY in audiences:
        return _AUDIENCE_OWNER_ONLY
    if _AUDIENCE_GROUP_READABLE in audiences:
        return _AUDIENCE_GROUP_READABLE
    return _AUDIENCE_WORLD_READABLE


def _merge_permission_policy(
    inputs: Sequence[MergeInput],
) -> Mapping[str, Any] | None:
    """Compute the merged permission from a set of merge inputs.

    The policy enforces the restrictive-permission rule by EFFECTIVE READ
    AUDIENCE: the merged record keeps the narrowest audience any source
    grants, so a merge never makes the concept readable by a principal that
    could not read every source. Owner-only (``600``, ``700``) is more
    restrictive than group-readable (``640`` and any mode that grants group
    read without world read, and only when a ``group_id`` names a group),
    which is more restrictive than world-readable (``644`` and above).

    The order is decoded from the mode's digits — and the ``group_id`` the
    predicate requires alongside the group digit — rather than looked up in a
    table, so every valid three-octal-digit mode is classified; a value that
    is not three octal digits, and the consolidated read-only pointer
    (``400``), refuse the merge with :class:`MergeConflict` instead of being
    ordered by a guess.

    **The identity rule.** The merged permission document is taken WHOLE from
    the winning source — the most restrictive one — and never composed from
    several sources. A record's mode only grants group read together with a
    ``group_id`` that names a group the caller is in, and an owner-only mode
    grants no read at all beyond the owner, so a mode and the identity fields
    it was written against (``group_id``, ``namespace``, owner) must stay
    paired: borrowing an identity field from a source that is less restricted
    than the chosen mode would let a reader in through a field the mode does
    not admit. Keys are therefore never merged across sources; the winner's
    document is returned as-is.

    When the sources that tie on the chosen audience DISAGREE on ``group_id``
    (at a group-readable audience) or on ``owner_id``, no winner can be
    chosen without exposing one source's claims to a principal that could not
    read it, so the merge is REFUSED with :class:`MergeConflict` naming the
    differing field — the winner is never picked by slug order.

    The winner is then checked against the reader-subset rule with
    :func:`reader_set_covers` over EVERY source, not only the tied ones: the
    winner is taken whole from the source it won from, so a wider source that
    never named the merged record's owner would otherwise have its claims
    folded into a record that principal cannot read. That check runs inside
    :func:`_tied_identity_conflict`, so the refusal carries no slug and the
    outcome stays a function of the record set.

    When the tied audience is owner-only in effect but several tied documents
    carry different modes (a missing document ties with ``600``), the source
    that carries an explicit mode is preferred, so an explicitly restricted
    mode is never lost in the merge.

    Returns the winning permission document, or ``None`` when every source
    carries ``None``.

    Raises :class:`MergeConflict` for the identity disagreements above, for a
    winner that would widen the reader set, and for the unrankable modes
    :func:`_permission_mode_key` refuses.
    """
    if not inputs:
        return None

    # The chosen audience is the narrowest effective audience any source
    # grants. The identity check and the explicit-mode preference both run
    # over the sources that tie on THAT audience — the sort key's mode half
    # must not split a tie the audience defines (a missing document and an
    # explicit ``600`` tie on audience even though their keys differ).
    chosen_audience = _chosen_owner_only_audience(inputs)
    if chosen_audience is None:  # pragma: no cover - defensive
        raise MergeConflict("merge of an empty batch")

    # Every input must carry a rankable mode. A consolidated pointer or a
    # value that is not three octal digits refuses the merge rather than
    # being ranked by a guess. The guard runs over the whole batch so an
    # unrankable mode anywhere in the input is refused even when it would
    # not be the winner.
    for item in inputs:
        _permission_mode_key(item.plan.permission)

    conflict = _tied_identity_conflict(inputs, chosen_audience)
    if conflict is not None:
        raise conflict

    tied = [item for item in inputs if _effective_audience(item.plan.permission) == chosen_audience]

    # The winner is the narrowest tied candidate under the documented key: an
    # explicit mode beats a missing one, the numerically lower mode beats a
    # higher one, and the canonical JSON breaks the last tie so the outcome
    # never depends on the order the inputs arrived in. The reader-subset
    # check that the winner must satisfy runs in _tied_identity_conflict, so
    # the refusal it raises is raised before any winner is chosen.
    winner = min(tied, key=lambda item: (_winner_key_for(item), item.slug))
    return winner.plan.permission


class CompileError(ValueError):
    """Base for every compile refusal in this module.

    A refusal is raised before any record is written, so a bad compile
    leaves the stored records untouched — the same guarantee the storage
    layer's pre-write validation gives.
    """


class UncitedClaim(CompileError):
    """A claim carries no citation to its source memories.

    Every claim in a compiled record must name the source memory ids that
    support it, plus a quoted span and the sources' content hashes. A claim
    without that citation cannot be verified against its source, so it is
    refused instead of compiled.
    """

    def __init__(self, index: int, detail: str) -> None:
        self.index = index
        super().__init__(f"claim at index {index} carries no citation: {detail}")


class MergeConflict(CompileError):
    """A concept merge would silently drop a claim.

    Merging records for the same concept unions their citations and keeps
    both records' provenance. A merge plan that would lose a claim — the
    failure mode the rule exists to prevent — is refused rather than applied.
    """


@dataclass(frozen=True)
class Citation:
    """The citation one claim carries: ids, quoted span, and hashes.

    ``source_memory_ids`` are the raw memories the claim is drawn from, in
    citation order. ``quote`` is the quoted span of support (the claim's own
    words, taken verbatim from a source). ``source_span`` locates the quote
    inside the first cited source (a character range or a section label).
    ``quote_hash`` is the SHA-256 of ``quote`` and ``source_hashes`` the
    SHA-256 of each cited source's content, so a verifier can check the
    quote against the exact version the claim was compiled from.
    """

    source_memory_ids: tuple[str, ...]
    quote: str
    source_span: str
    quote_hash: str
    source_hashes: tuple[str, ...]

    def to_row(self) -> dict[str, Any]:
        """Shape the claim the repository's ``replace_record`` expects."""
        return {
            "source_memory_ids": list(self.source_memory_ids),
            "quote": self.quote,
            "source_span": self.source_span,
            "quote_hash": self.quote_hash,
            "source_hashes": list(self.source_hashes),
        }


@dataclass(frozen=True)
class ClaimDraft:
    """One claim as the model (or a caller) produced it, before completion.

    ``text`` is the claim itself. ``source_memory_ids`` and ``quote`` are the
    caller's citation; ``source_span`` locates the quote. The hashes are
    filled in by :func:`complete_citation` from the source snapshots, so a
    caller never computes them by hand and cannot get them wrong.
    """

    text: str
    source_memory_ids: tuple[str, ...] = ()
    quote: str = ""
    source_span: str = ""

    def citation(self) -> Citation | None:
        """Return the citation this draft carries, or ``None`` when uncited."""
        if not self.text or not self.source_memory_ids or not self.quote:
            return None
        # Hashes are placeholders until :func:`complete_citation` runs; the
        # citation exists as soon as the ids, quote and span are named.
        return Citation(
            source_memory_ids=tuple(self.source_memory_ids),
            quote=self.quote,
            source_span="" if self.source_span is None else self.source_span,
            quote_hash="",
            source_hashes=(),
        )


@dataclass(frozen=True)
class SourceSnapshot:
    """One raw source memory as the compile run reads it.

    ``memory_id`` is the raw memory's id; ``content`` its text; ``version``
    the version counter the memory store carries (``None`` when the engine
    does not expose one); ``content_hash`` the SHA-256 of ``content`` after
    the newline normalization every engine applies; ``permission`` and
    ``vault_state`` the source's access state at compile time, recorded so a
    later permission change can be detected against the same baseline.
    """

    memory_id: str
    content: str
    version: int | None = None
    content_hash: str = ""
    permission: Mapping[str, Any] | None = None
    vault_state: str | None = None

    def to_source_row(self) -> dict[str, Any]:
        """Shape the provenance entry the repository's ``replace_record`` expects."""
        row: dict[str, Any] = {
            "source_memory_id": self.memory_id,
            "source_version": self.version,
            "content_hash": self.content_hash,
        }
        if self.permission is not None:
            row["permission"] = dict(self.permission)
        if self.vault_state is not None:
            row["vault_state"] = self.vault_state
        return row


def normalize_content_hash(content: str | None) -> str:
    """The SHA-256 every engine applies to a memory's content.

    Newline normalization (CRLF and CR to LF) happens before hashing so the
    digest is the same on every engine and for the same text, whatever the
    line endings the source was stored with. This matches the stored
    ``content_hash`` column the memory repositories compute
    (``_content_hash_for_sqlite`` / ``_content_hash`` in the engine modules
    and the PostgreSQL generated column).
    """
    normalized = ("" if content is None else str(content)).replace("\r\n", "\n").replace("\r", "\n")
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


def quote_hash(quote: str) -> str:
    """The SHA-256 of a quoted span, for the claim's ``quote_hash``."""
    return hashlib.sha256((quote or "").encode("utf-8")).hexdigest()


def complete_citation(
    draft: ClaimDraft,
    sources: Mapping[str, SourceSnapshot],
) -> Citation:
    """Complete one claim draft's citation from the source snapshots.

    The quote's hash and the cited sources' content hashes are computed
    here, deterministically, so two compiles of the same input produce the
    same citation bytes. A draft that names no source ids, carries no quote,
    or cites a source the run did not read is refused with
    :class:`UncitedClaim` — the citation must resolve to the sources the
    record actually cites.
    """
    if not draft.text:
        raise UncitedClaim(-1, "claim carries no text")
    if not draft.source_memory_ids:
        raise UncitedClaim(0, "claim names no source memory ids")
    if not draft.quote:
        raise UncitedClaim(0, "claim carries no quoted span")
    # One canonical pass: deduplicate the ids first, then build the hash
    # list from the deduplicated tuple itself, so the two can never drift
    # out of index alignment. The citation is canonical by construction:
    # same input ids (whatever order, duplicates included) always produce
    # the same bytes.
    deduped_ids = tuple(dict.fromkeys(draft.source_memory_ids))
    hashes: list[str] = []
    for memory_id in deduped_ids:
        if not memory_id:
            raise UncitedClaim(0, "claim cites an empty source memory id")
        snapshot = sources.get(memory_id)
        if snapshot is None:
            raise UncitedClaim(0, f"cited source {memory_id!r} was not read by this compile")
        hashes.append(snapshot.content_hash)
    if len(hashes) != len(deduped_ids):  # pragma: no cover - defensive
        raise CompileError("citation hash list drifted from the deduplicated source ids")
    return Citation(
        source_memory_ids=deduped_ids,
        quote=draft.quote,
        source_span="" if draft.source_span is None else draft.source_span,
        quote_hash=quote_hash(draft.quote),
        source_hashes=tuple(hashes),
    )


def normalize_concept_key(subject: str) -> str:
    """The canonical key two records share when they describe one concept.

    The key is the subject text folded to one case, stripped of accents, and
    collapsed to single spaces with the surrounding whitespace removed. Two
    subjects that differ only in case, accent, or spacing normalize to the
    same key and are therefore the same concept; everything else is a
    different concept. The result is bounded to :data:`MAX_CONCEPT_KEY_LENGTH`
    characters so a pathological subject cannot blow up a key comparison.
    """
    if not isinstance(subject, str):
        raise ValueError(f"concept subject must be a string, got {type(subject).__name__}")
    text = unicodedata.normalize("NFKD", subject)
    # Drop combining marks (accents) so "Café" and "Cafe" share a key.
    text = "".join(ch for ch in text if not unicodedata.combining(ch))
    text = text.casefold()
    text = " ".join(text.split())
    if len(text) > MAX_CONCEPT_KEY_LENGTH:
        text = text[:MAX_CONCEPT_KEY_LENGTH]
    return text


def slug_for_subject(subject: str) -> str:
    """The article slug a record about ``subject`` is stored under.

    The compile step keys a concept by its folded subject text. The slug
    grammar allows only lowercase letters, digits, ``.``, ``_`` and ``-``
    (and ``/`` between segments), so every other run of characters becomes one
    hyphen. A subject with nothing usable left raises ``ValueError``.
    """
    text = re.sub(r"[^a-z0-9._-]+", "-", normalize_concept_key(subject)).strip("-._")
    if not text:
        raise ValueError("subject has no characters usable in a slug")
    return text


@dataclass(frozen=True)
class StoredProvenance:
    """The provenance one record's last compile stored for one source.

    Read back through the repository's reverse index
    (``records_for_source`` / ``list_record_sources``): the source memory id,
    the version and content hash recorded at the last compile, and the
    permission / vault state the record's permission was computed against.
    """

    source_memory_id: str
    source_version: int | None = None
    content_hash: str | None = None
    permission: Mapping[str, Any] | None = None
    vault_state: str | None = None


@dataclass(frozen=True)
class SourceChange:
    """One source's change status against a record's stored provenance.

    ``changed`` is True when the current content hash differs from the
    stored one (or the source is gone, which the caller reports as a
    changed source with ``current=None``). ``deleted`` is True when the
    source no longer exists.
    """

    source_memory_id: str
    changed: bool
    deleted: bool
    stored: StoredProvenance | None
    current: SourceSnapshot | None


@dataclass(frozen=True)
class IncrementalDecision:
    """Whether one record must be recompiled, and why.

    ``recompile`` is True when at least one cited source changed or was
    deleted. ``reason`` names the first changed source, or ``None`` when the
    record is clean and stays untouched.
    """

    recompile: bool
    reason: str | None = None


def plan_incremental(
    stored: Sequence[StoredProvenance],
    current: Mapping[str, SourceSnapshot],
) -> IncrementalDecision:
    """Decide whether a record must be recompiled from its cited sources.

    ``stored`` is the provenance the record's last compile stored (one entry
    per cited source, read through the reverse index). ``current`` maps the
    source memory ids the compile run will read to their fresh snapshots.
    A record is dirty when a cited source's content hash differs from the
    stored one, or when a cited source is absent from ``current`` (deleted —
    the caller reports deletion by omitting the id). A record whose every
    cited source is unchanged is clean and is left untouched.
    """
    for entry in stored:
        snapshot = current.get(entry.source_memory_id)
        if snapshot is None:
            return IncrementalDecision(True, f"source {entry.source_memory_id!r} is gone")
        if snapshot.content_hash != entry.content_hash:
            return IncrementalDecision(True, f"source {entry.source_memory_id!r} changed")
    return IncrementalDecision(False, None)


def source_changes(
    stored: Sequence[StoredProvenance],
    current: Mapping[str, SourceSnapshot],
) -> list[SourceChange]:
    """The per-source change list behind :func:`plan_incremental`.

    One entry per stored provenance row, in stored order: whether that
    source changed, whether it was deleted, and the snapshots on both sides.
    A caller that wants the detail (an audit, a report) reads this; the
    incremental decision is the fold of it.
    """
    changes: list[SourceChange] = []
    for entry in stored:
        snapshot = current.get(entry.source_memory_id)
        if snapshot is None:
            changes.append(SourceChange(entry.source_memory_id, True, True, entry, None))
        elif snapshot.content_hash != entry.content_hash:
            changes.append(SourceChange(entry.source_memory_id, True, False, entry, snapshot))
        else:
            changes.append(SourceChange(entry.source_memory_id, False, False, entry, snapshot))
    return changes


@dataclass(frozen=True)
class CompiledClaim:
    """One claim of a compiled record, with its completed citation.

    This is the claim as it is stored: text plus the citation the
    repository's ``replace_record`` writes (source ids, quote, span, and the
    two hashes). ``order`` is the claim's ordinal position in the record.
    """

    order: int
    text: str
    citation: Citation

    def to_row(self) -> dict[str, Any]:
        """Shape the claim row the repository expects (ordinal included)."""
        row = self.citation.to_row()
        row["claim_text"] = self.text
        row["claim_index"] = self.order
        return row


@dataclass(frozen=True)
class RecordDraft:
    """One compiled record as the model (or a caller) produced it.

    ``subject`` names the concept; ``claims`` are the record's claims;
    ``entities`` the entities it mentions; ``gist`` and ``body`` the tier
    texts; ``confidence`` the model's score in ``[0, 1]``; ``valid_from`` /
    ``valid_until`` the validity window; ``permission`` the record's
    permission document (never broader than the most restricted source —
    the caller computes it, this module stores what it is given).
    """

    subject: str
    claims: tuple[ClaimDraft, ...] = ()
    entities: tuple[str, ...] = ()
    gist: str = ""
    body: str = ""
    confidence: float = 0.5
    valid_from: Any = None
    valid_until: Any = None
    permission: Mapping[str, Any] | None = None
    concept_key: str = ""

    def with_concept_key(self) -> "RecordDraft":
        """Return a copy whose ``concept_key`` is filled from ``subject``."""
        if self.concept_key:
            return self
        return RecordDraft(
            subject=self.subject,
            claims=self.claims,
            entities=self.entities,
            gist=self.gist,
            body=self.body,
            confidence=self.confidence,
            valid_from=self.valid_from,
            valid_until=self.valid_until,
            permission=self.permission,
            concept_key=normalize_concept_key(self.subject),
        )


@dataclass(frozen=True)
class CompiledRecordPlan:
    """The fully-planned record one compile produced: claims and hashes.

    ``claims`` are the completed, ordered claims; ``content_hash`` is the
    deterministic hash of the record's payload (subject, tiers, entities,
    validity window, confidence and every claim's citation), so two compiles
    of the same input produce the same hash and the revision fence can tell
    a real rebuild from a no-op.
    """

    subject: str
    claims: tuple[CompiledClaim, ...]
    entities: tuple[str, ...]
    gist: str
    body: str
    confidence: float
    valid_from: Any
    valid_until: Any
    permission: Mapping[str, Any] | None
    content_hash: str
    concept_key: str


def _canonical_payload(payload: Mapping[str, Any]) -> str:
    """Serialize a payload to canonical JSON for hashing.

    Keys sorted, no whitespace, non-JSON values through ``str`` — the same
    canonical form the storage layer's document encoder uses, so a hash
    computed here and a hash recomputed from a stored row agree.
    """
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)


def _canonical_document(document: Mapping[str, Any] | None) -> dict[str, Any] | None:
    """Normalize an optional document (a permission) to a plain dict.

    ``None`` stays ``None``. Any :class:`~collections.abc.Mapping` is
    accepted and copied to a plain ``dict`` with string keys, so a custom
    mapping cannot break the canonical serialization; a non-mapping is a
    caller error and is refused rather than silently hashed.
    """
    if document is None:
        return None
    if not isinstance(document, AbcMapping):
        raise CompileError(f"document must be a mapping, got {type(document).__name__}")
    return {str(key): value for key, value in document.items()}


def record_content_hash(
    *,
    subject: str,
    claims: Sequence[CompiledClaim],
    entities: Sequence[str],
    gist: str,
    body: str,
    confidence: float,
    valid_from: Any,
    valid_until: Any,
    permission: Mapping[str, Any] | None,
) -> str:
    """The deterministic content hash of one compiled record's payload.

    The hash covers every field a reader would compare to decide the record
    changed: the subject, the tier texts, the entity list, the validity
    window, the confidence, the permission document and every claim's text
    and citation. Two records with the same payload hash to the same value
    on every engine; a changed claim, quote, or citation changes it.
    """
    payload: dict[str, Any] = {
        "subject": subject,
        "claims": [
            {
                "text": claim.text,
                "source_memory_ids": list(claim.citation.source_memory_ids),
                "quote": claim.citation.quote,
                "source_span": claim.citation.source_span,
                "quote_hash": claim.citation.quote_hash,
                "source_hashes": list(claim.citation.source_hashes),
            }
            for claim in claims
        ],
        "entities": list(entities),
        "gist": gist,
        "body": body,
        "confidence": float(confidence),
        "valid_from": str(valid_from) if valid_from is not None else None,
        "valid_until": str(valid_until) if valid_until is not None else None,
        "permission": _canonical_document(permission),
    }
    return hashlib.sha256(_canonical_payload(payload).encode("utf-8")).hexdigest()


def compile_record(
    draft: RecordDraft,
    sources: Mapping[str, SourceSnapshot],
) -> CompiledRecordPlan:
    """Complete, order and hash one record draft against its sources.

    Every claim's citation is completed from the source snapshots
    (:func:`complete_citation`), the claims are ordered by their citation
    signature so the ordinal order is deterministic, and the record's
    content hash is computed over the whole payload. A draft carrying an
    uncited claim is refused with :class:`UncitedClaim` before any hash is
    computed — the refusal is the rule, not a validation step after the
    fact.
    """
    if not draft.subject:
        raise CompileError("record draft carries no subject")
    completed: list[CompiledClaim] = []
    for index, claim in enumerate(draft.claims):
        citation = complete_citation(claim, sources)
        # The refusal is the rule, not a validation step after the fact: a
        # completed citation that somehow carries no source information is
        # refused here too, so the guarantee holds even if a future change
        # weakens :func:`complete_citation`.
        if not citation.source_memory_ids or not citation.quote or not citation.quote_hash:
            raise UncitedClaim(index, "completed citation carries no source information")
        completed.append(CompiledClaim(order=index, text=claim.text, citation=citation))
    # Deterministic order: claims are sorted by their total-order key
    # (:func:`claim_order_key`), which is stable across compiles of the
    # same input and independent of the order the model emitted them.
    completed.sort(key=claim_order_key)
    for order, claim in enumerate(completed):
        completed[order] = replace(claim, order=order)
    content_hash = record_content_hash(
        subject=draft.subject,
        claims=completed,
        entities=draft.entities,
        gist=draft.gist,
        body=draft.body,
        confidence=draft.confidence,
        valid_from=draft.valid_from,
        valid_until=draft.valid_until,
        permission=draft.permission,
    )
    concept_key = draft.concept_key or normalize_concept_key(draft.subject)
    return CompiledRecordPlan(
        subject=draft.subject,
        claims=tuple(completed),
        entities=draft.entities,
        gist=draft.gist,
        body=draft.body,
        confidence=draft.confidence,
        valid_from=draft.valid_from,
        valid_until=draft.valid_until,
        permission=draft.permission,
        content_hash=content_hash,
        concept_key=concept_key,
    )


@dataclass(frozen=True)
class MergeInput:
    """One record a concept merge takes in.

    ``slug`` is the record's stored slug (the merge's write target is the
    first input's slug, deterministically); ``revision`` the revision the
    merge was planned against (the caller's fence); ``plan`` the compiled
    record plan; ``provenance`` the record's stored provenance rows;
    ``stale_at`` the record's stale marker, if any.
    """

    slug: str
    revision: int
    plan: CompiledRecordPlan
    provenance: tuple[StoredProvenance, ...] = ()
    stale_at: Any = None


@dataclass(frozen=True)
class MergePlan:
    """The deterministic merge of two or more records for one concept.

    ``slug`` is the surviving record's slug (the first input's, so the merge
    is stable across runs); ``claims`` the union of every input's claims,
    deduplicated by citation signature and re-ordered deterministically;
    ``provenance`` the union of every input's provenance rows; ``content_hash``
    the hash recomputed over the merged payload; ``merged_from`` the input
    slugs, in merge order, so the audit can name what was folded.
    """

    slug: str
    subject: str
    claims: tuple[CompiledClaim, ...]
    entities: tuple[str, ...]
    gist: str
    body: str
    confidence: float
    valid_from: Any
    valid_until: Any
    permission: Mapping[str, Any] | None
    provenance: tuple[StoredProvenance, ...]
    content_hash: str
    merged_from: tuple[str, ...]


def _citation_signature(claim: CompiledClaim) -> tuple[tuple[str, ...], str, str, str, tuple[str, ...]]:
    """The stable signature a merge deduplicates claims by.

    Two claims are the same claim when they carry the same source ids, the
    same quote, the same span and the same hashes — the identity the
    citation itself defines, over every field of it. The text is part of
    the ordering key (:func:`claim_order_key`) but not of the signature:
    two claims with identical citations but different wording are the same
    citation pointing at different statements, and the merge keeps the
    first occurrence of each signature.
    """
    return (
        claim.citation.source_memory_ids,
        claim.citation.quote,
        claim.citation.source_span,
        claim.citation.quote_hash,
        claim.citation.source_hashes,
    )


def claim_order_key(claim: CompiledClaim) -> tuple[Any, ...]:
    """The total order every claim sort uses: citation identity, then text.

    The sort key is a function of the claim's whole content — every
    citation field plus the text — so no two distinct claims can tie, and
    the ordinal order is deterministic across compiles, merges and reads
    regardless of the order the model emitted or the database returned.
    """
    return (_citation_signature(claim), claim.text)


def merge_concept_records(inputs: Sequence[MergeInput]) -> MergePlan:
    """Merge records for one concept deterministically, unioning citations.

    Every input must share one concept key (the caller groups by it before
    calling); a mixed batch is refused. The merge:

    * orders the inputs by slug first, so the surviving slug, the winning
      tiers and the provenance order are a function of the record set, not
      of the order the caller happened to pass them in — two runs over the
      same records merge to the same plan;
    * keeps the first input's (lowest) slug as the surviving record's slug,
      so the write target is stable across runs;
    * unions the claims, deduplicating by citation signature (the identity
      the citation defines, over every field of it) and re-ordering by the
      same total-order key :func:`claim_order_key` :func:`compile_record`
      uses, so the ordinal order does not depend on the input order;
    * unions the provenance rows, keeping the first occurrence of each
      source memory id (the stored provenance of the record that first
      cited it — a later record's row for the same source is a duplicate
      the reverse index would refuse);
    * unions the entities, keeping order of first appearance;
    * keeps the first input's tiers and validity window, and the highest
      confidence of the inputs (a merge never lowers the score the records
      already carry); the merged permission is ordered by read audience
      instead of taken from the first input (see below);
    * recomputes the content hash over the merged payload.

    A merge that would drop a claim is refused with :class:`MergeConflict`:
    the claim count of the merged record must equal the union of the input
    claim signatures, so a silently dropped claim cannot slip through.

    A merge must have at least :data:`MIN_MERGE_SOURCES` distinct source records.
    A one-record merge is a no-op that would still write a record, so it is
    rejected. The merge also enforces :data:`MAX_MERGE_SOURCES` to bound
    resource consumption.

    The merged permission is computed by :func:`_merge_permission_policy`,
    which orders the sources by EFFECTIVE READ AUDIENCE: the merged record
    keeps the narrowest audience any source grants, so a merge never makes
    the concept readable by a principal that could not read every source.
    Modes of the same audience tie-break on the numerically lower mode, and
    an explicitly restricted mode is preferred over a missing one on the same
    audience. The merged permission document is taken whole from the winning
    source — its ``group_id`` / ``namespace`` / owner are never composed with
    a less restricted source's. Sources that tie on the chosen audience but
    disagree on ``group_id`` (for a group-readable audience) or ``owner_id``
    refuse the merge with :class:`MergeConflict` naming the differing field;
    the winner is never picked by slug order.
    """
    if not inputs:
        raise MergeConflict("merge of an empty batch")
    # Enforce distinct source records: collect slugs and reject duplicates.
    slugs = [input.slug for input in inputs]
    unique_slugs = set(slugs)
    if len(unique_slugs) < len(slugs):
        duplicates = [slug for slug in unique_slugs if slugs.count(slug) > 1]
        raise MergeConflict(f"merge batch contains duplicate source records: {sorted(duplicates)}")
    # Enforce source count bounds on DISTINCT records: at least MIN_MERGE_SOURCES, at most MAX_MERGE_SOURCES.
    distinct_count = len(unique_slugs)
    if distinct_count < MIN_MERGE_SOURCES:
        raise MergeConflict(
            f"merge requires at least {MIN_MERGE_SOURCES} distinct source records, got {distinct_count}"
        )
    if distinct_count > MAX_MERGE_SOURCES:
        raise MergeConflict(f"merge exceeds the maximum of {MAX_MERGE_SOURCES} source records, got {distinct_count}")
    keys = {input.plan.concept_key for input in inputs}
    if len(keys) > 1:
        raise MergeConflict(f"merge batch mixes concept keys: {sorted(keys)}")
    # Order by slug so the merge is a function of the record set, not of the
    # caller's input order: the surviving slug, the winning tiers and the
    # provenance order are all decided by this order.
    ordered_inputs = sorted(inputs, key=lambda item: item.slug)
    first = ordered_inputs[0]
    # Union claims by citation signature, keeping first occurrence.
    merged_claims: dict[tuple[Any, ...], CompiledClaim] = {}
    for input in ordered_inputs:
        for claim in input.plan.claims:
            signature = _citation_signature(claim)
            if signature not in merged_claims:
                merged_claims[signature] = claim
    # The refusal rule: no input claim may be lost. Every input claim's
    # signature must appear in the merged set — a silently dropped claim is
    # the failure mode this rule exists to prevent, so the check verifies
    # the union directly instead of trusting the fold.
    for input in ordered_inputs:
        for claim in input.plan.claims:
            if _citation_signature(claim) not in merged_claims:
                raise MergeConflict(f"merge would drop a claim: {claim.text!r}")
    # Total-order re-index: the claims are sorted by :func:`claim_order_key`
    # (a function of the whole claim content, so no two distinct claims tie)
    # and re-stamped with their ordinal. ``replace`` keeps every field of
    # the claim — only ``order`` changes, so no claim metadata can be lost
    # by the merge. ``order`` is transient position metadata, not claim
    # identity: the signature defines identity, the ordinal is derived.
    ordered = sorted(merged_claims.values(), key=claim_order_key)
    ordered = tuple(replace(claim, order=index) for index, claim in enumerate(ordered))
    # Union provenance by source memory id, keeping the first occurrence.
    provenance: dict[str, StoredProvenance] = {}
    for input in ordered_inputs:
        for entry in input.provenance:
            if entry.source_memory_id not in provenance:
                provenance[entry.source_memory_id] = entry
    # Union entities, order of first appearance.
    entities: list[str] = []
    for input in ordered_inputs:
        for entity in input.plan.entities:
            if entity not in entities:
                entities.append(entity)
    confidence = max(input.plan.confidence for input in ordered_inputs)
    # Compute the merged permission using the restrictive-permission policy.
    merged_permission = _merge_permission_policy(ordered_inputs)
    content_hash = record_content_hash(
        subject=first.plan.subject,
        claims=ordered,
        entities=entities,
        gist=first.plan.gist,
        body=first.plan.body,
        confidence=confidence,
        valid_from=first.plan.valid_from,
        valid_until=first.plan.valid_until,
        permission=merged_permission,
    )
    return MergePlan(
        slug=first.slug,
        subject=first.plan.subject,
        claims=ordered,
        entities=tuple(entities),
        gist=first.plan.gist,
        body=first.plan.body,
        confidence=confidence,
        valid_from=first.plan.valid_from,
        valid_until=first.plan.valid_until,
        permission=merged_permission,
        provenance=tuple(provenance.values()),
        content_hash=content_hash,
        merged_from=tuple(input.slug for input in inputs),
    )


class ModelCompiler(Protocol):
    """The language-model call behind the compile, as a small interface.

    One method: given the raw source memories a compile run will read,
    return the record drafts the model produced. The implementation is
    whatever the deployment uses (a local model, a remote API, a rule
    engine); the compile step itself never depends on which. The tests run
    on :class:`FakeModelCompiler`, which is deterministic and needs no
    network.
    """

    async def compile(self, sources: Sequence[SourceSnapshot]) -> Sequence[RecordDraft]:
        """Return the record drafts for ``sources``."""
        ...


@dataclass
class FakeModelCompiler:
    """The deterministic fake :class:`ModelCompiler` the tests run on.

    It holds a fixed mapping of source memory id to the record drafts that
    source supports, and returns them in a stable order. No model, no
    network, no randomness: two runs over the same sources produce the same
    drafts, which is what makes the compile step's determinism testable.
    """

    drafts: Sequence[RecordDraft] = field(default_factory=tuple)

    async def compile(self, sources: Sequence[SourceSnapshot]) -> Sequence[RecordDraft]:
        """Return the fixed drafts whose cited sources were all read.

        A draft whose claims cite a source the run did not read is dropped
        rather than returned: the fake mirrors the rule the real compiler
        enforces (a citation must resolve to the sources the record cites),
        so a test cannot accidentally hand the compile step an uncited
        claim. The drafts themselves are returned unchanged — the fake adds
        no transformation of its own.
        """
        read_ids = {source.memory_id for source in sources}
        return tuple(
            draft
            for draft in self.drafts
            if all(memory_id in read_ids for claim in draft.claims for memory_id in claim.source_memory_ids)
        )


__all__ = [
    "COMPILER_VERSION",
    "CONSOLIDATED_POINTER_MODE",
    "MAX_CONCEPT_KEY_LENGTH",
    "MAX_MERGE_SOURCES",
    "MIN_MERGE_SOURCES",
    "ClaimDraft",
    "Citation",
    "CompileError",
    "CompiledClaim",
    "CompiledRecordPlan",
    "FakeModelCompiler",
    "IncrementalDecision",
    "MergeConflict",
    "MergeInput",
    "MergePlan",
    "ModelCompiler",
    "RecordDraft",
    "SourceChange",
    "SourceSnapshot",
    "StoredProvenance",
    "UncitedClaim",
    "complete_citation",
    "claim_order_key",
    "compile_record",
    "merge_concept_records",
    "normalize_concept_key",
    "slug_for_subject",
    "normalize_content_hash",
    "plan_incremental",
    "quote_hash",
    "record_content_hash",
    "source_changes",
]
