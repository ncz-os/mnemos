"""Fake-free unit tests for the agent-pack export domain core (V8-P10 J1).

Pure Python over row mappings: no database, no network, no environment
beyond the optional ``MNEMOS_AGENT_PACK_*`` bounds the tests set themselves.
Design: ``docs/design/AGENT_PACK_EXPORT.md`` sections 3.1 to 3.9 and 5.

Credential-shaped strings are built at run time from fragments so no
literal in this file looks like a credential.
"""

from __future__ import annotations

import hashlib
import inspect
import itertools
import json
import re
import secrets
import random
import string
import sys
import time
from dataclasses import FrozenInstanceError
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

import pytest

from mnemos.core import config as core_config
from mnemos.core import secret_detection
from mnemos.core.auth_context import UserContext
from mnemos.persistence.base import PINAKES_RECORDS_CAPABILITY
from mnemos.domain.pinakes import agent_pack as ap
from mnemos.domain.pinakes.agent_pack import (
    AgentPackArgumentError,
    AgentPackCollisionError,
    AgentPackError,
    AgentPackNameError,
    AgentPackScopeError,
    AgentPackTooLargeError,
    EntryRow,
    PackRecordInput,
    assemble_pack,
    build_manifest,
    canonical_json,
    compute_entry_sha256,
    compute_pack_digest,
    escape_markdown_block,
    escape_markdown_line,
    fallback_name,
    normalize_decimal,
    normalize_instant,
    parse_entry_path,
    resolve_entry_names,
    slug_to_entry_name,
    validate_entry_name,
    verify_pack,
)

NS = "corp"
GUIDES_ONE_HASH = hashlib.sha256(b"guides/one").hexdigest()


def user(role: str = "user", user_id: str = "u1", namespace: str = NS) -> UserContext:
    return UserContext(user_id=user_id, group_ids=[], role=role, namespace=namespace, authenticated=True)


USER = user()
ROOT = user(role="root", user_id="admin", namespace="root-home")


def make_row(slug: str = "guides/one", **over: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "namespace": NS,
        "slug": slug,
        "subject": "Subject of " + str(slug),
        "gist": "One line gist.",
        "body": "Body text.",
        "state": "compiled",
        "revision": 3,
        "content_hash": hashlib.sha256(str(slug).encode()).hexdigest(),
        "stale_at": None,
        "permission": None,
        "entities": ["zeta", "alpha"],
        "valid_from": "2026-01-02T03:04:05Z",
        "valid_until": None,
        "confidence": Decimal("0.50"),
        "compiler_version": "compiler-1",
        "compiled_at": "2026-12-12T10:30:00Z",
    }
    row.update(over)
    return row


def make_claims() -> list[dict[str, Any]]:
    return [
        {
            "claim_index": 1,
            "claim_text": "Second claim.",
            "source_memory_ids": ["m2", "m1"],
            "quote": "line one\nline two",
            "source_span": [4, 9],
            "quote_hash": "qh-1",
            "source_hashes": {"m2": "h2", "m1": "h1"},
        },
        {"claim_index": 0, "claim_text": "First claim.", "source_memory_ids": ["m1"]},
    ]


def make_sources() -> list[dict[str, Any]]:
    return [
        {"source_memory_id": "m2", "source_version": 2, "content_hash": "sh2", "vault_state": "open"},
        {"source_memory_id": "m1", "source_version": 1, "content_hash": "sh1", "vault_state": "open"},
    ]


def full(slug: str = "guides/one", **over: Any) -> PackRecordInput:
    return PackRecordInput(make_row(slug, **over), make_claims(), make_sources())


def thin(slug: str = "guides/one", **over: Any) -> PackRecordInput:
    return PackRecordInput(make_row(slug, **over))


def build(records, *, who: UserContext | None = USER, tier: int = 2, namespace: str | None = NS, **kw):
    return assemble_pack(records, namespace=namespace, user=who, tier=tier, **kw)


def skipped(result) -> dict[str, int]:
    return dict(result.skipped)


def slugs(result) -> list[str]:
    return [e.slug for e in result.manifest.entries]


def all_text(result) -> str:
    return "\n".join(result.files().values())


@pytest.fixture(autouse=True)
def _clean_bounds_env(monkeypatch):
    for name in list(__import__("os").environ):
        if name.startswith(("MNEMOS_AGENT_PACK_", "AGENT_PACK_")):
            monkeypatch.delenv(name, raising=False)


# -- (1) permission gate -----------------------------------------------------------


def test_private_principals_string_does_not_match_by_substring():
    # "u1" is a substring of "xu1x"; a str must never be treated as a list.
    rec = full(permission={"scope": "private", "principals": "xu1x"})
    result = build([rec])
    assert slugs(result) == []
    assert skipped(result) == {ap.REASON_PERMISSION_UNREADABLE: 1}


@pytest.mark.parametrize("principals", [{"u1"}, frozenset({"u1"}), iter(["u1"]), None, 5, {"u1": 1}, b"u1"])
def test_private_principals_must_be_list_or_tuple(principals):
    result = build([full(permission={"scope": "private", "principals": principals})])
    assert slugs(result) == []
    assert skipped(result) == {ap.REASON_PERMISSION_UNREADABLE: 1}


@pytest.mark.parametrize("principals", [["u1", 7], ["u1", None], [["u1"]]])
def test_private_principals_with_non_string_member_is_unreadable(principals):
    result = build([full(permission={"scope": "private", "principals": principals})])
    assert slugs(result) == []
    assert skipped(result) == {ap.REASON_PERMISSION_UNREADABLE: 1}


@pytest.mark.parametrize("container", [list, tuple])
def test_private_listed_principal_exports_by_equality(container):
    listed = full(permission={"scope": "private", "principals": container(["other", "u1"])})
    assert slugs(build([listed])) == ["guides/one"]


def test_private_unlisted_principal_is_denied_not_unreadable():
    result = build([full(permission={"scope": "private", "principals": ["u10", "U1", "u1 "]})])
    assert slugs(result) == []
    assert skipped(result) == {ap.REASON_PERMISSION_DENIED: 1}


def test_private_empty_principal_list_denies_everyone_but_root():
    rec = full(permission={"scope": "private", "principals": []})
    assert skipped(build([rec])) == {ap.REASON_PERMISSION_DENIED: 1}
    assert slugs(build([rec], who=ROOT, namespace=NS)) == ["guides/one"]


def test_private_caller_without_user_id_is_denied():
    nobody = user(user_id="")
    rec = full(permission={"scope": "private", "principals": [""]})
    assert skipped(build([rec], who=nobody)) == {ap.REASON_PERMISSION_DENIED: 1}


def test_root_bypasses_private_document_only_with_a_readable_document():
    bad = full(permission={"scope": "private", "principals": "u1"})
    assert skipped(build([bad], who=ROOT)) == {ap.REASON_PERMISSION_UNREADABLE: 1}


@pytest.mark.parametrize("scope", ["namespace", "public"])
def test_namespace_visible_scopes_export(scope):
    assert slugs(build([full(permission={"scope": scope})])) == ["guides/one"]


@pytest.mark.parametrize(
    "doc",
    [
        "private",
        ["private"],
        {"scope": "secret"},
        {"scope": "Private", "principals": ["u1"]},
        {"scope": None},
        {"scope": ["private"]},
        {"principals": ["u1"]},
    ],
)
def test_malformed_or_unknown_permission_document_is_never_default_allow(doc):
    result = build([full(permission=doc)])
    assert slugs(result) == []
    assert skipped(result) == {ap.REASON_PERMISSION_UNREADABLE: 1}


def test_absent_permission_document_exports_within_the_fence():
    assert slugs(build([full(permission=None)])) == ["guides/one"]


# -- (1) namespace fence and vault namespace ----------------------------------------


def test_vault_namespace_constant_is_the_repos_own():
    assert ap.VAULT_NAMESPACE is secret_detection.VAULT_NAMESPACE


@pytest.mark.parametrize("who", [USER, ROOT])
def test_vault_namespace_exports_nothing_even_for_root(who):
    ns = "vault"
    me = user(namespace=ns) if who is USER else who
    result = build([thin(namespace="vault"), thin("guides/two", namespace="vault")], who=me, namespace=ns, tier=1)
    assert slugs(result) == []
    assert skipped(result) == {ap.REASON_VAULT_NAMESPACE: 2}


def test_vault_namespace_is_matched_case_insensitively():
    result = build([thin(namespace="Vault")], who=ROOT, namespace="VAULT", tier=0)
    assert slugs(result) == []
    assert skipped(result) == {ap.REASON_VAULT_NAMESPACE: 1}


def test_vault_namespace_request_skips_rows_that_carry_no_namespace_field():
    rows = [thin(namespace=None), thin("guides/two", namespace=None)]
    result = build(rows, who=ROOT, namespace="vault", tier=0)
    assert slugs(result) == []
    assert skipped(result) == {ap.REASON_VAULT_NAMESPACE: 2}


def test_a_vault_row_inside_a_normal_namespace_is_skipped():
    result = build([thin(namespace="vault"), thin("guides/two")], tier=0)
    assert slugs(result) == ["guides/two"]
    assert skipped(result) == {ap.REASON_VAULT_NAMESPACE: 1}


def test_a_row_from_another_namespace_is_skipped():
    result = build([thin(namespace="elsewhere"), thin("guides/two")], tier=0)
    assert slugs(result) == ["guides/two"]
    assert skipped(result) == {ap.REASON_SCOPE_DENIED: 1}


def test_missing_principal_is_refused_before_the_vault_check():
    # The refusal is the same for a vault namespace and an ordinary one: an
    # anonymous caller learns nothing about which namespace is the vault.
    for ns in ("vault", NS):
        with pytest.raises(AgentPackScopeError) as err:
            build([thin()], who=None, namespace=ns, tier=0)
        assert err.value.reason == ap.REASON_SCOPE_DENIED


def test_non_root_cannot_name_another_namespace():
    with pytest.raises(AgentPackScopeError):
        build([thin()], namespace="someone-else", tier=0)


def test_root_may_name_any_namespace():
    assert slugs(build([thin()], who=ROOT, namespace=NS, tier=0)) == ["guides/one"]


def test_namespace_defaults_to_the_callers_own():
    assert slugs(build([thin()], namespace=None, tier=0)) == ["guides/one"]


@pytest.mark.parametrize("namespace", ["", "   ", "n" * 129])
def test_bad_namespace_text_is_an_argument_error(namespace):
    with pytest.raises(AgentPackArgumentError):
        build([thin()], who=ROOT, namespace=namespace, tier=0)


# -- lifecycle and source gates ---------------------------------------------------------


@pytest.mark.parametrize("state", ["candidate", "quarantined", "stale", "Compiled", "", None, 3])
def test_unservable_states_are_skipped_and_counted(state):
    result = build([thin(state=state), thin("guides/two")], tier=0)
    assert slugs(result) == ["guides/two"]
    expected = ap.REASON_STALE if state == "stale" else ap.REASON_UNSERVABLE_STATE
    assert skipped(result) == {expected: 1}


@pytest.mark.parametrize("state", ["compiled", "verified", "published"])
def test_servable_states_export(state):
    assert slugs(build([thin(state=state)], tier=0)) == ["guides/one"]


def test_stale_marker_skips_even_a_servable_state():
    result = build([thin(stale_at="2026-12-01T00:00:00Z")], tier=0)
    assert slugs(result) == []
    assert skipped(result) == {ap.REASON_STALE: 1}


def test_state_filter_narrows_and_is_validated():
    result = build([thin(state="verified"), thin("guides/two")], tier=0, state="verified")
    assert slugs(result) == ["guides/one"]
    assert skipped(result) == {ap.REASON_UNSERVABLE_STATE: 1}
    assert result.manifest.state_filter == "verified"
    for bad in ("candidate", "nope", 3):
        with pytest.raises(AgentPackArgumentError):
            build([thin()], tier=0, state=bad)


@pytest.mark.parametrize("vault_state", ["vaulted", "vault", "VAULT", "redact", "unknown", 7])
def test_a_source_that_is_not_open_skips_the_record(vault_state):
    sources = make_sources()
    sources[1]["vault_state"] = vault_state
    result = build([PackRecordInput(make_row(), make_claims(), sources), full("guides/two")])
    assert slugs(result) == ["guides/two"]
    assert skipped(result) == {ap.REASON_SOURCE_VAULTED: 1}


@pytest.mark.parametrize("vault_state", [None, "open", "clean"])
def test_open_sources_pass(vault_state):
    sources = make_sources()
    sources[0]["vault_state"] = vault_state
    assert slugs(build([PackRecordInput(make_row(), make_claims(), sources)])) == ["guides/one"]


def test_gate_order_vault_then_lifecycle_then_permission_then_sources():
    sources = make_sources()
    sources[0]["vault_state"] = "vaulted"
    row = make_row(namespace="vault", state="candidate", permission={"scope": "x"})
    assert skipped(build([PackRecordInput(row, make_claims(), sources)])) == {ap.REASON_VAULT_NAMESPACE: 1}
    row = make_row(state="candidate", permission={"scope": "x"})
    assert skipped(build([PackRecordInput(row, make_claims(), sources)])) == {ap.REASON_UNSERVABLE_STATE: 1}
    row = make_row(permission={"scope": "x"})
    assert skipped(build([PackRecordInput(row, make_claims(), sources)])) == {ap.REASON_PERMISSION_UNREADABLE: 1}
    assert skipped(build([PackRecordInput(make_row(), make_claims(), sources)])) == {ap.REASON_SOURCE_VAULTED: 1}


def test_gates_have_no_bypass_parameter_and_are_private():
    params = set(inspect.signature(assemble_pack).parameters)
    assert params == {
        "records",
        "namespace",
        "user",
        "tier",
        "state",
        "window_limit",
        "window_truncated",
        "max_records",
        "max_entry_bytes",
        "max_total_bytes",
        "max_work_bytes",
    }
    for name in ap.__all__:
        assert not name.startswith("_"), name
        assert not name.startswith(("gate_", "render_entry")), name
        assert hasattr(ap, name), name


# -- (2) redaction ------------------------------------------------------------------------


def _shapes() -> dict[str, tuple[str, str]]:
    t = secrets.token_hex(20)
    return {
        "dsn": ("postgresql://" + "svc" + ":" + t + "@db.internal:5432/app", t),
        "kv": ("api_" + "key=" + t, t),
        "bearer": ("bearer_" + "token=" + t, t),
        "pem": ("-----BEGIN " + "PRIVATE KEY-----\n" + "MIIE" + t * 3 + "\n-----END " + "PRIVATE KEY-----", t),
    }


def _redaction_record(field: str, text: str) -> PackRecordInput:
    row, claims, sources = make_row(), make_claims(), make_sources()
    if field in {"subject", "gist", "body", "compiler_version"}:
        row[field] = text
    elif field == "entities":
        row["entities"] = [text, "alpha"]
    elif field in {"claim_text", "quote", "quote_hash"}:
        claims[0][field] = text
    elif field == "source_span":
        claims[0]["source_span"] = text
    elif field == "source_hashes":
        claims[0]["source_hashes"] = {"m1": text}
    elif field == "claim_source_ids":
        claims[0]["source_memory_ids"] = [text, "m1"]
    elif field in {"source_memory_id", "content_hash"}:
        sources[0][field] = text
    else:  # pragma: no cover
        raise AssertionError(field)
    return PackRecordInput(row, claims, sources)


REDACTED_FIELDS = [
    "subject",
    "gist",
    "body",
    "compiler_version",
    "entities",
    "claim_text",
    "quote",
    "quote_hash",
    "source_span",
    "source_hashes",
    "claim_source_ids",
    "source_memory_id",
    "content_hash",
]


@pytest.mark.parametrize("shape", ["dsn", "kv", "bearer", "pem"])
@pytest.mark.parametrize("field", REDACTED_FIELDS)
def test_credential_spans_are_masked_in_every_rendered_free_text_field(field, shape):
    text, needle = _shapes()[shape]
    result = build([_redaction_record(field, "before " + text + " after")])
    assert slugs(result) == ["guides/one"]
    assert needle not in all_text(result)
    assert "[REDACTED]" in all_text(result)


@pytest.mark.parametrize("tier", [0, 1])
@pytest.mark.parametrize("shape", ["dsn", "kv", "bearer", "pem"])
def test_subject_and_gist_are_masked_in_index_manifest_and_entry_at_low_tiers(shape, tier):
    text, needle = _shapes()[shape]
    result = build([thin(subject="s " + text, gist="g " + text)], tier=tier)
    assert needle not in all_text(result)
    assert json.loads(result.manifest_json)["entries"][0]["subject"].startswith("s ")


def test_redaction_uses_the_read_paths_helper(monkeypatch):
    calls: list[str] = []
    real = ap.redact_content

    def spy(text):
        calls.append(text)
        return real(text)

    monkeypatch.setattr(ap, "redact_content", spy)
    build([full()])
    joined = "\n".join(calls)
    for fragment in ("Body text.", "One line gist.", "Second claim.", "line one", "alpha", "compiler-1"):
        assert fragment in joined, fragment


def test_private_key_block_split_across_lines_is_masked_whole():
    text, needle = _shapes()["pem"]
    result = build([thin(gist=text.replace("\n", "\r\n"))], tier=1)
    assert needle not in all_text(result)


# -- (3) entry paths and names --------------------------------------------------------------


@pytest.mark.parametrize(
    "path",
    [
        "entries/a/b.md",
        "entries/a\\b.md",
        "entries/../a.md",
        "entries/a..b.md",
        "/entries/a.md",
        "/a.md",
        "entries/a\x00.md",
        "a.md",
        "entries/a.txt",
        "entries/a",
        "entries/.md",
        "entries/.hidden.md",
        "entries/a..md",
        "entries/UPPER.md",
        "entries/sp ace.md",
        "entries/con.md",
        "entries/CON.md",
        "entries/lpt1.md",
        "entries/index.md",
        "entries/" + "x" * 97 + ".md",
        "entries//a.md",
        "entries/",
        "",
        "entries",
        "ENTRIES/a.md",
        "entries/a.md/",
        "./entries/a.md",
        None,
        7,
    ],
)
def test_parse_entry_path_rejects_every_off_layout_path(path):
    with pytest.raises(AgentPackNameError):
        parse_entry_path(path)


@pytest.mark.parametrize(
    "path, stem",
    [
        ("entries/a.md", "a"),
        ("entries/a__b.md", "a__b"),
        ("entries/foo.mdx.md", "foo.mdx"),
        ("entries/a.md.md", "a.md"),
        ("entries/x-y_z.1.md", "x-y_z.1"),
        ("entries/" + "x" * 96 + ".md", "x" * 96),
    ],
)
def test_parse_entry_path_returns_the_exact_stem_without_lossy_rewrites(path, stem):
    assert parse_entry_path(path) == stem


@pytest.mark.parametrize(
    "path",
    ["entries/a/b.md", "entries/a\\b.md", "entries/../a.md", "/entries/a.md", "entries/a\x00.md", "entries/CON.md"],
)
def test_verify_flags_each_unsafe_path_even_when_the_hashes_match(path):
    manifest = {
        "format": ap.AGENT_PACK_FORMAT,
        "entries": [{"path": path, "sha256": compute_entry_sha256("x\n")}],
    }
    manifest["pack_digest"] = compute_pack_digest(manifest)
    result = verify_pack(manifest, {path: "x\n"})
    assert not result.ok
    assert ap.DRIFT_UNSAFE_NAME in result.drift_codes


@pytest.mark.parametrize(
    "name",
    ["", "a b", "a/b", "A", "é", ".a", "a.", "a..b", "entries", "Manifest.json", "con", "NUL", "com1", "lpt9", "index"],
)
def test_validate_entry_name_rejects(name):
    with pytest.raises(AgentPackNameError):
        validate_entry_name(name)


def test_validate_entry_name_length_boundary_is_96_bytes():
    assert validate_entry_name("a" * 96) == "a" * 96
    with pytest.raises(AgentPackNameError):
        validate_entry_name("a" * 97)


def test_slug_to_entry_name_maps_slash_to_double_underscore():
    assert slug_to_entry_name("guides/one") == "guides__one"
    assert slug_to_entry_name("a/b/c") == "a__b__c"
    with pytest.raises(AgentPackNameError):
        slug_to_entry_name("")


def test_names_for_reserved_overlong_and_dotted_slugs_fall_back_deterministically():
    awkward = ["con", "a..b", "x" * 100, "a/index", "index"]
    names = resolve_entry_names(awkward)
    assert names["con"] == fallback_name("con")
    assert names["a..b"] == fallback_name("a..b")
    assert names["x" * 100] == fallback_name("x" * 100)
    assert names["index"] == fallback_name("index")
    assert names["a/index"] == "a__index"
    expected = "e" + hashlib.sha256(b"con").hexdigest()[:16]
    assert fallback_name("con") == expected
    assert fallback_name("con", 1) == "e" + hashlib.sha256(b"con").hexdigest()[16:32]


def test_a_colliding_derived_name_gets_the_fallback_for_the_later_slug():
    names = resolve_entry_names(["a__b", "a/b"])
    assert names["a/b"] == "a__b"  # '/' sorts before '_' in byte order
    assert names["a__b"] == fallback_name("a__b")


def test_a_fallback_never_displaces_a_derived_name():
    clash = fallback_name("a__b")
    names = resolve_entry_names(["a/b", "a__b", clash])
    assert names[clash] == clash
    assert names["a__b"] == fallback_name("a__b", 1)


def test_fallback_windows_advance_then_fail_closed(monkeypatch):
    monkeypatch.setattr(ap, "fallback_name", lambda slug, window=0: "eaaaa" if window < 2 else f"ebbb{window}")
    names = resolve_entry_names(["a__b", "a/b", "a..b", "con"])
    assert names == {"a/b": "a__b", "a..b": "eaaaa", "a__b": "ebbb2", "con": "ebbb3"}
    monkeypatch.setattr(ap, "fallback_name", lambda slug, window=0: "eaaaa")
    with pytest.raises(AgentPackCollisionError) as err:
        resolve_entry_names(["con", "aux"])
    assert err.value.reason == ap.REASON_NAME_COLLISION


def test_fallback_window_is_bounded():
    for bad in (-1, 4, True, "0"):
        with pytest.raises(AgentPackCollisionError):
            fallback_name("x", bad)


def test_duplicate_slugs_are_refused_by_the_resolver():
    with pytest.raises(AgentPackArgumentError):
        resolve_entry_names(["a", "a"])


def test_assembled_paths_are_all_one_level_entries_md():
    result = build([thin(s) for s in ("a/b", "a__b", "a.b", "x-y", "a_b")], tier=0)
    assert len({e.path for e in result.entries}) == 5
    for e in result.entries:
        assert parse_entry_path(e.path)
    assert verify_pack(json.loads(result.manifest_json), {e.path: e.content for e in result.entries}).ok


# -- (4) assembly, sorting, bounds --------------------------------------------------------------


def test_entries_are_sorted_by_slug_in_utf8_byte_order_regardless_of_input_order():
    wanted = ["a-b", "a.b", "a/b", "a0", "a_b", "b"]
    outputs = set()
    for perm in itertools.permutations(wanted):
        result = build([thin(s) for s in perm], tier=0)
        assert slugs(result) == wanted
        outputs.add(canonical_json(result.files()))
    assert len(outputs) == 1


def test_index_and_manifest_follow_the_same_canonical_order():
    result = build([thin(s) for s in ("zz", "aa", "mm")], tier=0)
    index_slugs = [line.split(": ", 1)[1] for line in result.index_md.splitlines() if line.startswith("- Slug:")]
    assert index_slugs == ["aa", "mm", "zz"] == slugs(result)
    assert [e.path for e in result.entries] == [r.path for r in result.manifest.entries]


def test_two_builds_are_byte_identical_and_carry_no_clock():
    first = build([full("b"), full("a")])
    second = build([full("a"), full("b")])
    assert first.files() == second.files()
    assert first.manifest.pack_digest == second.manifest.pack_digest
    assert first == second


def test_per_entry_size_bound_skips_and_counts_the_entry_not_the_export():
    big = full("big", body="word " * 1000)
    small = full("small")
    size = len(build([big]).entries[0].content.encode("utf-8"))
    result = build([big, small], max_entry_bytes=size - 1)
    assert slugs(result) == ["small"]
    assert skipped(result) == {ap.REASON_ENTRY_TOO_LARGE: 1}
    assert slugs(build([big, small], max_entry_bytes=size)) == ["big", "small"]


def test_entry_size_is_measured_in_utf8_bytes_not_characters():
    wide = full("wide", body="\u00e9 " * 200)
    size = len(build([wide]).entries[0].content.encode("utf-8"))
    assert size > len(build([wide]).entries[0].content)
    assert skipped(build([wide], max_entry_bytes=size - 1)) == {ap.REASON_ENTRY_TOO_LARGE: 1}
    assert skipped(build([wide], max_entry_bytes=size)) == {}


def test_record_bound_truncates_in_canonical_order_and_says_so():
    records = [thin(s) for s in ("d", "a", "c", "b")]
    result = build(records, tier=0, max_records=2)
    assert slugs(result) == ["a", "b"]
    assert result.truncated is True
    exact = build(records, tier=0, max_records=4)
    assert slugs(exact) == ["a", "b", "c", "d"]
    assert exact.truncated is False


def test_window_truncation_flag_from_the_caller_is_kept():
    assert build([thin()], tier=0, window_truncated=True).truncated is True
    assert build([thin()], tier=0).truncated is False
    with pytest.raises(AgentPackArgumentError):
        build([thin()], tier=0, window_truncated="yes")


def test_truncation_counts_only_servable_survivors():
    records = [thin("a", state="candidate"), thin("b"), thin("c")]
    result = build(records, tier=0, max_records=2)
    assert slugs(result) == ["b", "c"]
    assert result.truncated is False


@pytest.mark.parametrize(
    "name, hard_cap",
    [
        ("max_records", core_config.AGENT_PACK_MAX_RECORDS_HARD_CAP),
        ("max_entry_bytes", core_config.AGENT_PACK_MAX_ENTRY_BYTES_HARD_CAP),
        ("max_total_bytes", core_config.AGENT_PACK_MAX_TOTAL_BYTES_HARD_CAP),
    ],
)
def test_caller_cannot_raise_a_bound_above_its_hard_cap(name, hard_cap):
    assert slugs(build([thin()], tier=0, **{name: hard_cap})) == ["guides/one"]
    with pytest.raises(AgentPackArgumentError):
        build([thin()], tier=0, **{name: hard_cap + 1})
    for bad in (0, -1, True, 1.5, "5"):
        with pytest.raises(AgentPackArgumentError):
            build([thin()], tier=0, **{name: bad})


def test_total_bound_rejects_the_whole_export_with_the_measured_size():
    result = build([full("a"), full("b")])
    with pytest.raises(AgentPackTooLargeError) as err:
        build([full("a"), full("b")], max_total_bytes=result.total_bytes - 1)
    assert err.value.reason == ap.REASON_PACK_TOO_LARGE
    assert err.value.measured["measured_bytes"] == result.total_bytes
    assert build([full("a"), full("b")], max_total_bytes=result.total_bytes).total_bytes == result.total_bytes


def test_total_bytes_counts_every_file_in_the_pack():
    result = build([full("a")])
    files = result.files()
    assert result.total_bytes == sum(len(t.encode("utf-8")) for t in files.values())


def test_too_many_input_records_is_refused_before_any_work():
    many = [PackRecordInput({"slug": "x"})] * (core_config.AGENT_PACK_MAX_RECORDS_HARD_CAP + 1)
    with pytest.raises(AgentPackTooLargeError):
        build(many, tier=0)


def test_env_bounds_drive_the_defaults_and_hard_caps_are_not_tunable(monkeypatch):
    monkeypatch.setenv("MNEMOS_AGENT_PACK_MAX_RECORDS", "2")
    result = build([thin(s) for s in "abc"], tier=0)
    assert slugs(result) == ["a", "b"] and result.truncated
    monkeypatch.setenv("MNEMOS_AGENT_PACK_MAX_RECORDS", str(core_config.AGENT_PACK_MAX_RECORDS_HARD_CAP + 1))
    with pytest.raises(Exception):
        build([thin()], tier=0)


def test_bound_constants_are_defined_once_in_config():
    cfg = core_config._AgentPackSettings()
    assert cfg.max_records == core_config.AGENT_PACK_MAX_RECORDS_DEFAULT == 1000
    assert cfg.max_entry_bytes == core_config.AGENT_PACK_MAX_ENTRY_BYTES_DEFAULT == 4 * 1024 * 1024
    assert cfg.max_total_bytes == core_config.AGENT_PACK_MAX_TOTAL_BYTES_DEFAULT == 32 * 1024 * 1024
    assert core_config.AGENT_PACK_MAX_RECORDS_HARD_CAP == 10_000
    assert core_config.AGENT_PACK_MAX_ENTRY_BYTES_HARD_CAP == 16 * 1024 * 1024
    assert core_config.AGENT_PACK_MAX_TOTAL_BYTES_HARD_CAP == 256 * 1024 * 1024
    assert ap.AGENT_PACK_MAX_RECORDS_HARD_CAP is core_config.AGENT_PACK_MAX_RECORDS_HARD_CAP
    assert core_config.agent_pack_limits() == (1000, 4 * 1024 * 1024, 32 * 1024 * 1024)


@pytest.mark.parametrize(
    "bad",
    [
        {"slug": "Bad Slug"},
        {"slug": " guides/one"},
        {"slug": None},
        {"content_hash": ""},
        {"content_hash": None},
        {"revision": "3"},
        {"revision": True},
        {"confidence": float("nan")},
        {"confidence": "abc"},
        {"compiled_at": "yesterday"},
        {"valid_from": 12},
        {"entities": "alpha"},
        {"body": 5},
    ],
)
def test_a_record_that_cannot_be_rendered_faithfully_is_skipped_and_counted(bad):
    result = build([full(**bad), full("guides/two")])
    assert slugs(result) == ["guides/two"]
    assert skipped(result) == {ap.REASON_RECORD_UNREADABLE: 1}


def test_tier_two_without_claims_or_sources_is_unreadable_not_empty():
    assert skipped(build([thin()], tier=2)) == {ap.REASON_RECORD_UNREADABLE: 1}
    assert skipped(build([PackRecordInput(make_row(), make_claims(), None)])) == {ap.REASON_RECORD_UNREADABLE: 1}
    assert slugs(build([PackRecordInput(make_row(), [], [])])) == ["guides/one"]


def test_duplicate_slug_in_the_input_is_skipped_not_overwritten():
    result = build([full("a"), full("a", body="other")])
    assert slugs(result) == ["a"]
    assert skipped(result) == {ap.REASON_RECORD_UNREADABLE: 1}
    assert "Body text." in result.entries[0].content


def test_claim_rows_without_text_or_with_a_bad_index_make_the_record_unreadable():
    for claim in (
        {"claim_index": 0},
        {"claim_index": "0", "claim_text": "x"},
        {"claim_index": True, "claim_text": "x"},
    ):
        assert skipped(build([PackRecordInput(make_row(), [claim], make_sources())])) == {
            ap.REASON_RECORD_UNREADABLE: 1
        }
    assert skipped(build([PackRecordInput(make_row(), ["x"], make_sources())])) == {ap.REASON_RECORD_UNREADABLE: 1}
    assert skipped(build([PackRecordInput(make_row(), make_claims(), [{"source_version": 1}])])) == {
        ap.REASON_RECORD_UNREADABLE: 1
    }


@pytest.mark.parametrize("tier", [-1, 3, True, "1", None, 1.0])
def test_tier_is_bounded(tier):
    with pytest.raises(AgentPackArgumentError):
        build([thin()], tier=tier)


def test_errors_are_one_typed_family_with_reason_codes():
    for cls in (
        AgentPackArgumentError,
        AgentPackScopeError,
        AgentPackTooLargeError,
        AgentPackNameError,
        AgentPackCollisionError,
    ):
        assert issubclass(cls, AgentPackError)
        assert not issubclass(cls, ValueError)
    assert AgentPackScopeError("x").reason == "scope_denied"
    assert AgentPackTooLargeError("x").reason == "pack_too_large"
    assert AgentPackCollisionError("x").reason == "name_collision"
    assert AgentPackNameError("x").reason == "unsafe_name"
    assert AgentPackArgumentError("x", measured=5).measured == {"measured": 5}


def test_records_must_be_pack_record_inputs():
    with pytest.raises(AgentPackArgumentError):
        build([make_row()], tier=0)
    with pytest.raises(AgentPackArgumentError):
        build("abc", tier=0)


# -- tiers and tier-2 content ---------------------------------------------------------------------


def test_tier_zero_has_no_gist_body_or_claim_text_anywhere():
    result = build([full()], tier=0)
    text = all_text(result)
    for fragment in ("One line gist.", "Body text.", "First claim.", "alpha", "compiler-1"):
        assert fragment not in text
    assert result.entries[0].content == "# Subject of guides/one\n\nSlug: guides/one\n"


def test_tier_one_adds_the_gist_only():
    result = build([full()], tier=1)
    assert result.entries[0].content == "# Subject of guides/one\n\nSlug: guides/one\n\n## Gist\n\nOne line gist.\n"
    assert "Gist: One line gist." in result.index_md
    assert "Body text." not in all_text(result)


def test_tier_zero_index_has_no_gist():
    assert "Gist" not in build([thin()], tier=0).index_md


def test_title_falls_back_to_the_slug_without_a_subject():
    assert build([thin(subject=None)], tier=0).entries[0].content.startswith("# guides/one\n")
    assert build([thin(subject="   ")], tier=0).entries[0].content.startswith("# guides/one\n")


def test_tier_two_golden_entry():
    result = build([full()], tier=2)
    assert result.entries[0].content == (
        "# Subject of guides/one\n"
        "\n"
        "Slug: guides/one\n"
        "\n"
        "## Gist\n"
        "\n"
        "One line gist.\n"
        "\n"
        "## Body\n"
        "\n"
        "Body text.\n"
        "\n"
        "## Entities\n"
        "\n"
        "- alpha\n"
        "- zeta\n"
        "\n"
        "## Validity\n"
        "\n"
        "- Valid from: 2026-01-02T03:04:05.000000Z\n"
        "- Valid until: none\n"
        "- Confidence: 0.5\n"
        "\n"
        "## Claims\n"
        "\n"
        "### Claim 0\n"
        "\n"
        "First claim.\n"
        "\n"
        "- Sources: m1\n"
        "\n"
        "### Claim 1\n"
        "\n"
        "Second claim.\n"
        "\n"
        "- Sources: m1, m2\n"
        "- Quote:\n"
        "> line one\n"
        "> line two\n"
        "- Quote span: `[4,9]`\n"
        "- Quote hash: qh-1\n"
        '- Source hashes: `{"m1":"h1","m2":"h2"}`\n'
        "\n"
        "## Provenance\n"
        "\n"
        "- Compiler version: compiler-1\n"
        "- Compiled at: 2026-12-12T10:30:00.000000Z\n"
        "\n"
        "Sources:\n"
        "\n"
        "- Source m1 version 1 hash sh1\n"
        "- Source m2 version 2 hash sh2\n"
    )


def test_tier_two_lists_are_canonically_sorted_whatever_the_input_order():
    base = build([full()])
    for entities in (["alpha", "zeta"], ["zeta", "alpha"]):
        claims = make_claims()
        claims.reverse()
        sources = make_sources()
        sources.reverse()
        claims[0]["source_memory_ids"] = list(reversed(claims[0]["source_memory_ids"]))
        rec = PackRecordInput(make_row(entities=entities), claims, sources)
        assert build([rec]).entries == base.entries


def test_manifest_row_carries_identity_outside_entry_bytes():
    result = build([full()])
    row = result.manifest.entries[0]
    assert (row.slug, row.revision, row.state, row.content_hash) == ("guides/one", 3, "compiled", GUIDES_ONE_HASH)
    assert row.sha256 == compute_entry_sha256(result.entries[0].content)
    assert GUIDES_ONE_HASH not in result.entries[0].content
    changed = build([full(revision=9, state="verified", content_hash="f" * 64)])
    assert changed.entries[0].content == result.entries[0].content


def test_provenance_never_embeds_raw_source_content():
    sources = make_sources()
    sources[0]["content"] = "RAW-SOURCE-BODY"
    result = build([PackRecordInput(make_row(), make_claims(), sources)])
    assert "RAW-SOURCE-BODY" not in all_text(result)


# -- (5) normalization ---------------------------------------------------------------------------------


def test_confidence_goes_through_normalize_decimal():
    for stored, text in (
        (Decimal("0.50"), "0.5"),
        (0.1, "0.1"),
        (1, "1.0"),
        ("0.25", "0.25"),
        (Decimal("1E-1"), "0.1"),
    ):
        assert f"- Confidence: {text}\n" in build([full(confidence=stored)]).entries[0].content


def test_normalize_decimal_values_and_refusals():
    assert normalize_decimal(None) is None
    assert normalize_decimal(Decimal("0.30")) == "0.3"
    assert normalize_decimal(3) == "3.0"
    for bad in (float("nan"), float("inf"), Decimal("Infinity"), Decimal("NaN"), True, "x", [], "1e999999"):
        with pytest.raises(AgentPackArgumentError):
            normalize_decimal(bad)


def test_normalize_instant_utc_conversion_and_forms():
    aware = datetime(2026, 12, 13, 1, 2, 3, 4, tzinfo=timezone(timedelta(hours=5, minutes=30)))
    assert normalize_instant(aware) == "2026-12-12T19:32:03.000004Z"
    assert normalize_instant(datetime(2026, 1, 2, 3, 4, 5)) == "2026-01-02T03:04:05.000000Z"
    assert normalize_instant("2026-01-02T03:04:05Z") == "2026-01-02T03:04:05.000000Z"
    assert normalize_instant("2026-01-02T03:04:05+02:00") == "2026-01-02T01:04:05.000000Z"
    assert normalize_instant(" 2026-01-02 03:04:05 ") == "2026-01-02T03:04:05.000000Z"
    assert normalize_instant(None) is None
    for bad in ("", "  ", "soon", 5, b"2026"):
        with pytest.raises(AgentPackArgumentError):
            normalize_instant(bad)


def test_every_instant_spelling_renders_the_same_entry_bytes():
    spellings = [
        "2026-01-02T03:04:05Z",
        "2026-01-02 03:04:05",
        datetime(2026, 1, 2, 3, 4, 5),
        datetime(2026, 1, 2, 8, 4, 5, tzinfo=timezone(timedelta(hours=5))),
    ]
    outputs = {build([full(valid_from=s)]).entries[0].content for s in spellings}
    assert len(outputs) == 1


def test_canonical_json_refuses_nan_and_infinity():
    for bad in (float("nan"), float("inf"), float("-inf"), {"a": float("nan")}, [float("inf")]):
        with pytest.raises(AgentPackArgumentError):
            canonical_json(bad)
    assert canonical_json({"b": 1, "a": [True, None]}) == '{"a":[true,null],"b":1}'


def test_source_hash_and_span_values_that_are_not_finite_make_the_record_unreadable():
    claims = make_claims()
    claims[0]["source_hashes"] = {"m1": float("nan")}
    assert skipped(build([PackRecordInput(make_row(), claims, make_sources())])) == {ap.REASON_RECORD_UNREADABLE: 1}


# -- (6) Markdown ------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "raw, escaped",
    [
        ("# h", "\\# h"),
        ("###### h", "\\###### h"),
        ("> q", "\\> q"),
        ("```py", "\\```py"),
        ("````", "\\````"),
        ("~~~", "\\~~~"),
        ("~~~~ x", "\\~~~~ x"),
        ("1. x", "1\\. x"),
        ("12) x", "12\\) x"),
        ("1.", "1\\."),
        ("---", "\\---"),
        ("-----", "\\-----"),
        ("***", "\\***"),
        ("* * *", "\\* * *"),
        ("___", "\\___"),
        ("===", "\\==="),
        ("- x", "\\- x"),
        ("+ x", "\\+ x"),
        ("* x", "\\* x"),
        ("-", "\\-"),
        ("[ref]: http://example.invalid", "\\[ref]: http://example.invalid"),
        ("   # indented", "   \\# indented"),
        ("\t# tabbed", "  \\# tabbed"),
    ],
)
def test_each_structure_marker_is_neutralized(raw, escaped):
    assert escape_markdown_block(raw) == escaped


@pytest.mark.parametrize(
    "plain",
    ["plain text", "a # b", "1.5 is a number", "x - y", "a > b", "-x", "2026-12-12", "1 . x"],
)
def test_ordinary_text_is_not_mangled(plain):
    assert escape_markdown_block(plain) == plain


def test_line_endings_and_trailing_whitespace_are_normalized():
    variants = ["a\nb", "a\r\nb", "a\rb", "a \t\nb  ", "a\u2028b", "a\x0bb", "a\x85b", "a\u2029b", "a\x0cb"]
    assert {escape_markdown_block(v) for v in variants} == {"a\nb"}
    rendered = {build([full(body=v)]).entries[0].content for v in variants}
    assert len(rendered) == 1


def test_control_characters_are_removed():
    assert escape_markdown_block("a\x00b\x07c") == "abc"


def test_escape_markdown_line_collapses_to_one_line():
    assert escape_markdown_line("  a\r\nb \n\n  c  ") == "a b c"


def test_spoofed_structure_cannot_add_a_heading_fence_or_rule_to_an_entry():
    spoof = "## Claims\n---\n```\n# Title\n1. item\n~~~\n[x]: http://example.invalid\n> quote\n- bullet"
    result = build([full(body=spoof, gist=spoof)])
    lines = result.entries[0].content.splitlines()
    for marker in ("---", "```", "~~~", "# Title"):
        assert marker not in lines
    assert lines.count("## Claims") == 1
    assert [ln for ln in lines if ln.startswith("# ")] == ["# Subject of guides/one"]
    for ln in lines:
        assert not ln.startswith(("```", "~~~", "---", "- bullet", "1. item", "[x]:")), ln


def test_spoofed_subject_cannot_break_the_title_line_or_the_index():
    result = build([full(subject="Real\n## Fake\n---", gist="g\n# Fake2")], tier=1)
    assert result.entries[0].content.startswith("# Real ## Fake ---\n")
    assert "\n## Fake" not in result.index_md
    assert result.index_md.count("\n## ") == 1
    assert "\n# Fake2" not in result.entries[0].content


def test_quote_lines_are_blockquoted_and_escaped():
    claims = make_claims()
    claims[0]["quote"] = "# hi\r\n```\r\n\r\ntail"
    result = build([PackRecordInput(make_row(), claims, make_sources())])
    text = result.entries[0].content
    assert "> \\# hi\n> \\```\n>\n> tail\n" in text


def test_files_end_with_one_newline_and_have_no_trailing_space_or_cr():
    result = build([full(body="a  \n\n\n"), full("b", gist="x \t")])
    for text in result.files().values():
        assert text.endswith("\n") and not text.endswith("\n\n")
        assert "\r" not in text
        for line in text.splitlines():
            assert line == line.rstrip(), repr(line)


def test_byte_identical_output_whatever_the_input_line_ending_spelling():
    def render(nl: str) -> dict[str, str]:
        text = nl.join(["first", "# second", "```", "third  "])
        claims = make_claims()
        claims[0]["claim_text"] = text
        claims[0]["quote"] = text
        row = make_row(body=text, gist=text, subject=text)
        return build([PackRecordInput(row, claims, make_sources())]).files()

    assert render("\n") == render("\r\n") == render("\r")


# -- (7) frozen results, deep copies, domain separation ------------------------------------------------------


def test_results_are_frozen():
    result = build([full()])
    for obj, attr in (
        (result, "truncated"),
        (result.manifest, "namespace"),
        (result.manifest.entries[0], "path"),
        (result.entries[0], "content"),
        (verify_pack(result.manifest.to_dict(), result.files()), "ok"),
    ):
        with pytest.raises(FrozenInstanceError):
            setattr(obj, attr, "x")
    assert isinstance(result.manifest.entries, tuple) and isinstance(result.entries, tuple)


def _entry_dict(slug: str = "a") -> dict[str, Any]:
    return {
        "path": "entries/a.md",
        "slug": slug,
        "sha256": "0" * 64,
        "content_hash": "c" * 64,
        "revision": 1,
        "state": "compiled",
        "subject": "S",
    }


def test_build_manifest_copies_its_inputs():
    entry = _entry_dict()
    manifest = build_manifest(namespace=NS, tier=0, entries=[entry])
    digest = manifest.pack_digest
    entry["slug"] = "changed"
    entry["path"] = "entries/changed.md"
    assert manifest.entries[0].slug == "a"
    assert manifest.pack_digest == digest == compute_pack_digest(manifest.to_dict())


def test_manifest_to_dict_is_a_fresh_copy():
    manifest = build_manifest(namespace=NS, tier=0, entries=[_entry_dict()])
    snapshot = manifest.to_dict()
    snapshot["entries"][0]["slug"] = "mutated"
    snapshot["entries"].append({"x": 1})
    snapshot["counts"]["entries"] = 99
    snapshot["producer"]["version"] = "0"
    again = manifest.to_dict()
    assert again["entries"][0]["slug"] == "a" and len(again["entries"]) == 1
    assert again["counts"] == {"entries": 1}
    assert compute_pack_digest(again) == manifest.pack_digest


def test_a_manifest_built_from_entry_rows_is_isolated_from_later_use_of_the_rows():
    row = EntryRow(**_entry_dict())
    manifest = build_manifest(namespace=NS, tier=0, entries=[row])
    assert manifest.entries[0] is not row and manifest.entries[0] == row


def test_build_manifest_validates_its_inputs():
    with pytest.raises(AgentPackArgumentError):
        build_manifest(namespace="", tier=0, entries=[])
    with pytest.raises(AgentPackArgumentError):
        build_manifest(namespace=NS, tier=5, entries=[])
    with pytest.raises(AgentPackArgumentError):
        build_manifest(namespace=NS, tier=0, entries=["x"])
    with pytest.raises(AgentPackArgumentError):
        build_manifest(namespace=NS, tier=0, entries=[_entry_dict("b"), _entry_dict("a")])
    with pytest.raises(AgentPackArgumentError):
        build_manifest(namespace=NS, tier=0, entries=[_entry_dict("a"), _entry_dict("a")])
    bad = dict(_entry_dict(), sha256="XYZ")
    with pytest.raises(AgentPackArgumentError):
        build_manifest(namespace=NS, tier=0, entries=[bad])
    with pytest.raises(AgentPackNameError):
        build_manifest(namespace=NS, tier=0, entries=[dict(_entry_dict(), path="entries/../a.md")])


def test_hashes_carry_distinct_domain_prefixes():
    text = "payload\n"
    assert compute_entry_sha256(text) == hashlib.sha256(b"mnemos.agent-pack.v1.entry\n" + text.encode()).hexdigest()
    assert compute_entry_sha256(text) != hashlib.sha256(text.encode()).hexdigest()
    body = {"a": 1}
    expected = hashlib.sha256(b"mnemos.agent-pack.v1.pack-digest\n" + canonical_json(body).encode()).hexdigest()
    assert compute_pack_digest(body) == expected
    assert compute_pack_digest(body) != hashlib.sha256(canonical_json(body).encode()).hexdigest()
    # The same bytes hashed as an entry and as a digest input never agree.
    assert compute_entry_sha256(canonical_json(body)) != compute_pack_digest(body)


def test_pack_digest_ignores_its_own_field_and_covers_everything_else():
    result = build([full()])
    doc = result.manifest.to_dict()
    assert doc["pack_digest"] == compute_pack_digest({k: v for k, v in doc.items() if k != "pack_digest"})
    assert compute_pack_digest({**doc, "pack_digest": "other"}) == doc["pack_digest"]
    assert compute_pack_digest({**doc, "namespace": "x"}) != doc["pack_digest"]
    assert json.loads(result.manifest_json) == doc


def test_manifest_shape_and_options_echo():
    result = build([full()], state="compiled", window_limit=50)
    doc = result.manifest.to_dict()
    assert doc["format"] == "agent-pack-v1"
    assert doc["options"] == {"limit": 50, "state": "compiled"}
    assert doc["counts"] == {"entries": 1}
    assert doc["producer"]["name"] == "mnemos"
    assert doc["namespace"] == NS and doc["tier"] == 2
    for bad in (0, -1, True, "5"):
        with pytest.raises(AgentPackArgumentError):
            build([full()], window_limit=bad)


# -- verify -----------------------------------------------------------------------------------------------------


def _good():
    result = build([full("a"), full("b")])
    return result.manifest.to_dict(), {e.path: e.content for e in result.entries}


def test_verify_accepts_an_untouched_pack():
    manifest, contents = _good()
    result = verify_pack(manifest, contents, list(contents))
    assert result.ok and result.drift_codes == ()


def test_verify_detects_a_missing_entry():
    manifest, contents = _good()
    contents.pop("entries/a.md")
    assert verify_pack(manifest, contents).drift_codes == (ap.DRIFT_MISSING_ENTRY,)


def test_verify_detects_an_extra_file():
    manifest, contents = _good()
    result = verify_pack(manifest, contents, [*contents, "entries/zzz.md"])
    assert result.drift_codes == (ap.DRIFT_EXTRA_FILE,)


def test_verify_detects_a_changed_entry():
    manifest, contents = _good()
    contents["entries/a.md"] += "x\n"
    assert verify_pack(manifest, contents).drift_codes == (ap.DRIFT_HASH_MISMATCH,)


def test_verify_detects_a_changed_manifest():
    manifest, contents = _good()
    manifest["namespace"] = "other"
    assert verify_pack(manifest, contents).drift_codes == (ap.DRIFT_DIGEST_MISMATCH,)


@pytest.mark.parametrize("fmt", ["agent-pack-v2", None, 1, ""])
def test_verify_stops_at_an_unknown_format(fmt):
    manifest, contents = _good()
    manifest["format"] = fmt
    assert verify_pack(manifest, contents).drift_codes == (ap.DRIFT_UNKNOWN_FORMAT,)
    assert verify_pack("nope", contents).drift_codes == (ap.DRIFT_UNKNOWN_FORMAT,)  # type: ignore[arg-type]


def test_verify_flags_malformed_manifest_structure():
    manifest, contents = _good()
    broken = dict(manifest, entries="x")
    assert verify_pack(broken, contents).drift_codes == (ap.DRIFT_UNKNOWN_FORMAT,)
    dup = dict(manifest, entries=[manifest["entries"][0], manifest["entries"][0]])
    assert ap.DRIFT_UNKNOWN_FORMAT in verify_pack(dup, contents).drift_codes
    nodigest = {k: v for k, v in manifest.items() if k != "pack_digest"}
    assert ap.DRIFT_UNKNOWN_FORMAT in verify_pack(nodigest, contents).drift_codes
    nonlist = dict(manifest, entries=[5])
    assert ap.DRIFT_UNKNOWN_FORMAT in verify_pack(nonlist, contents).drift_codes


def test_verify_reports_every_drift_not_just_the_first():
    manifest, contents = _good()
    contents.pop("entries/a.md")
    contents["entries/b.md"] += "x\n"
    manifest["tier"] = 1
    result = verify_pack(manifest, contents, [*contents, "entries/extra.md"])
    assert result.drift_codes == tuple(
        sorted({ap.DRIFT_MISSING_ENTRY, ap.DRIFT_HASH_MISMATCH, ap.DRIFT_EXTRA_FILE, ap.DRIFT_DIGEST_MISMATCH})
    )


def test_verify_round_trips_assembled_packs_including_the_empty_pack():
    for records in ([full("a/b"), full("c")], []):
        result = build(records)
        assert verify_pack(json.loads(result.manifest_json), {e.path: e.content for e in result.entries}).ok
    assert build([]).index_md == "# Agent Pack Index\n"


# -- review round 2 ---------------------------------------------------------------------------------------


def _token() -> str:
    return secrets.token_hex(20)


def _with_claim(**fields: Any) -> PackRecordInput:
    claims = make_claims()
    claims[0].update(fields)
    return PackRecordInput(make_row(), claims, make_sources())


@pytest.mark.parametrize("field", ["source_span", "source_hashes"])
def test_structured_values_mask_string_leaves_before_serialization(field):
    t = _token()
    for value in (
        {"x": 'password = "' + t + '"'},
        {"x": 'say "api_key=' + t + '" now'},
        {"list": ["plain", "token=" + t]},
        {"a": [{"b": "secret: " + t}]},
        ["bearer_" + "token=" + t, "ok"],
    ):
        result = build([_with_claim(**{field: value})])
        assert slugs(result) == ["guides/one"], value
        assert t not in all_text(result), value


@pytest.mark.parametrize("field", ["source_span", "source_hashes"])
def test_structured_values_mask_everything_under_a_credential_like_key(field):
    t = _token()
    for key in ("password", "PASSWD", "client_secret", "access_token", "api_key", "apikey", "Authorization"):
        for value in (t, {"inner": t}, [t, "x"], 12345):
            result = build([_with_claim(**{field: {key: value, "keep": "visible"}})])
            text = all_text(result)
            assert t not in text and "12345" not in text, (key, value)
            assert f'"{key}":"[REDACTED]"' in text
            assert '"keep":"visible"' in text


def test_structured_values_keep_non_credential_content_exactly():
    result = build([_with_claim(source_span={"b": [3, 1], "a": "x", "c": None, "d": True})])
    assert '`{"a":"x","b":[3,1],"c":null,"d":true}`' in result.entries[0].content


def test_structured_value_string_lists_are_sorted_after_masking():
    result = build([_with_claim(source_span={"k": ["b", "a"]})])
    assert '{"k":["a","b"]}' in result.entries[0].content


@pytest.mark.parametrize(
    "value",
    [{1: "x"}, {"a": {1, 2}}, {"a": b"x"}, [object()], {"a": float("inf")}],
)
def test_unsupported_structured_values_make_the_record_unreadable(value):
    assert skipped(build([_with_claim(source_span=value)])) == {ap.REASON_RECORD_UNREADABLE: 1}


def test_structured_values_nested_too_deeply_are_unreadable():
    value: Any = "x"
    for _ in range(40):
        value = {"k": value}
    assert skipped(build([_with_claim(source_span=value)])) == {ap.REASON_RECORD_UNREADABLE: 1}


def test_a_code_span_cannot_be_closed_by_its_own_content():
    result = build([_with_claim(source_span={"k": "a`b``c"})])
    assert '```{"k":"a`b``c"}```' in result.entries[0].content
    assert ap._code_span("`x`") == "`` `x` ``"


def _masked_shapes() -> dict[str, tuple[str, str]]:
    t = _token()
    return {
        "redis_url": ("redis://:" + t + "@cache.internal:6379/0", t),
        "url_user": ("https://svc:" + t + "@host.example/p", t),
        "auth_single": ("Authorization: " + "Bearer " + t, t),
        "auth_wrapped": ("Authorization:\n" + "Bearer\n" + t, t),
        "auth_basic": ("Authorization = Basic " + t, t),
        "bearer_wrapped": ("Bearer\n" + t, t),
        "bearer_inline": ("sent Bearer " + t + " here", t),
        "url_encoded": ("x=1&pass" + "word%3D" + t + "&y=2", t),
        "url_encoded_colon": ("api_" + "key%3A" + t, t),
        "json_quoted": ('{"pass' + 'word": "' + t + '"}', t),
        "json_spaces": ('{"pass' + 'word": "two words ' + t + ' tail"}', t),
        "json_escaped": ('{\\"pass' + 'word\\": \\"' + t + '\\"}', t),
        "single_quoted": ("'api_" + "key': '" + t + "'", t),
        "wrapped_after_equals": ("sec" + "ret =\n" + t, t),
        "wrapped_indented": ("sec" + "ret=\n   " + t, t),
        "mixed_case": ("PassWord: " + t, t),
        "zero_width_split": ("pass\u200b" + "word=" + t, t),
        "bidi_inside": ("pass" + "word=\u202e" + t, t),
        "private_key_name": ("private_" + "key = " + t, t),
        "credential": ("credential: " + t, t),
    }


@pytest.mark.parametrize("name", sorted(_masked_shapes()))
@pytest.mark.parametrize("field", ["subject", "gist", "body", "claim_text", "quote", "entities"])
def test_supplementary_masks_cover_the_shapes_the_shared_helper_misses(name, field):
    text, needle = _masked_shapes()[name]
    row, claims = make_row(), make_claims()
    if field == "entities":
        row["entities"] = [text]
    elif field in ("claim_text", "quote"):
        claims[0][field] = text
    else:
        row[field] = text
    result = build([PackRecordInput(row, claims, make_sources())])
    assert slugs(result) == ["guides/one"]
    assert needle not in all_text(result)


def test_the_shared_helper_really_misses_some_shapes_so_the_layer_is_needed():
    missed = [n for n, (text, needle) in _masked_shapes().items() if needle in secret_detection.redact_content(text)]
    assert {"redis_url", "auth_single", "bearer_wrapped"} <= set(missed)


def test_ordinary_prose_is_not_masked():
    prose = "The token of appreciation, a bearer of news, and Authorization is required here."
    result = build([thin(gist=prose)], tier=1)
    assert prose in result.entries[0].content
    assert "[REDACTED]" not in all_text(result)


def test_masking_is_linear_on_long_hostile_input():
    import time

    hostile = "a." * 100_000 + "password" + "-" * 50_000
    started = time.monotonic()
    build([full(body=hostile)])
    assert time.monotonic() - started < 10


@pytest.mark.parametrize(
    "slug",
    [
        "ghp_" + "".join(secrets.choice("abcdefghijklmnopqrstuvwxyz0123456789") for _ in range(36)),
        "sk-" + secrets.token_hex(20),
    ],
)
def test_a_credential_shaped_slug_is_skipped_and_never_reaches_any_output(slug):
    assert secret_detection.redact_content(slug) != slug
    result = build([full(slug), full("guides/two")])
    assert slugs(result) == ["guides/two"]
    assert skipped(result) == {ap.REASON_SLUG_FLAGGED: 1}
    assert slug not in all_text(result)
    assert all(slug not in e.path for e in result.entries)


def test_the_slug_gate_runs_for_every_tier():
    slug = "sk-" + secrets.token_hex(20)
    for tier in (0, 1, 2):
        rec = full(slug) if tier == 2 else thin(slug)
        assert skipped(build([rec], tier=tier)) == {ap.REASON_SLUG_FLAGGED: 1}


@pytest.mark.parametrize(
    "bad",
    [
        "",
        None,
        12,
        b"a" * 64,
        "ch",
        "A" * 64,
        "a" * 63,
        "a" * 65,
        "a" * 64 + "\n",
        "\n" + "a" * 64,
        "a" * 63 + "\ud800",
        "a" * 63 + "\x00",
        "g" * 64,
        "sha256:" + "a" * 64,
    ],
)
def test_content_hash_must_be_64_lowercase_hex_and_a_bad_one_skips_only_that_record(bad):
    result = build([full(content_hash=bad), full("guides/two")])
    assert slugs(result) == ["guides/two"]
    assert skipped(result) == {ap.REASON_RECORD_UNREADABLE: 1}


def test_a_lone_surrogate_in_text_fields_never_aborts_the_export():
    result = build([full(subject="a\ud800b", gist="c\udfffd", body="e\ud800f")])
    assert slugs(result) == ["guides/one"]
    assert "\ud800" not in all_text(result) and "\ufffd" in all_text(result)
    result.manifest_json.encode("utf-8")


@pytest.mark.parametrize("sha", ["0" * 64 + "\n", "0" * 65, "0" * 63, "G" * 64, "A" * 64, "", None])
def test_entry_row_sha256_must_be_exactly_64_lowercase_hex(sha):
    with pytest.raises(AgentPackArgumentError):
        EntryRow(**dict(_entry_dict(), sha256=sha))


@pytest.mark.parametrize("chash", ["c" * 64 + "\n", "c" * 65, "ch", "", None, "C" * 64])
def test_entry_row_content_hash_must_be_exactly_64_lowercase_hex(chash):
    with pytest.raises(AgentPackArgumentError):
        EntryRow(**dict(_entry_dict(), content_hash=chash))


ENTITY_PAYLOADS = [
    "# h",
    "## h",
    "- x",
    "* x",
    "+ x",
    "1. x",
    "2) x",
    "> q",
    "```",
    "~~~",
    "---",
    "***",
    "===",
    "<!--",
    "<b>x",
]


@pytest.mark.parametrize("entity", ENTITY_PAYLOADS)
def test_an_entity_cannot_open_block_structure(entity):
    result = build([full(entities=[entity, "alpha"])])
    lines = result.entries[0].content.splitlines()
    start = lines.index("## Entities") + 2
    rendered = [ln for ln in lines[start:] if ln.startswith("- ")][:2]
    assert len(rendered) == 2
    for ln in rendered:
        assert ln.startswith("- ")
        rest = ln[2:]
        assert not rest.startswith(("#", ">", "```", "~~~", "- ", "* ", "+ ", "---", "***", "===", "<"))
        assert re.match(r"\d+[.)]", rest) is None


def _structure(markdown: str):
    mi = pytest.importorskip("markdown_it")
    tokens = mi.MarkdownIt("commonmark").parse(markdown)
    flat = []
    for tok in tokens:
        flat.append(tok)
        flat.extend(tok.children or [])
    return flat


EXPECTED_HEADINGS = [
    "Subject of guides/one",
    "Gist",
    "Body",
    "Entities",
    "Validity",
    "Claims",
    "Claim 0",
    "Claim 1",
    "Provenance",
]

SPOOF_PAYLOADS = [
    "```\nunterminated fence",
    "~~~\nunterminated tilde",
    "<!-- unterminated comment",
    "text <!-- mid-line comment\nmore",
    "<script>x</script>",
    "<div>x",
    "[t](http://example.invalid)",
    "![i](http://example.invalid/a.png)",
    "[t][ref]\n\n[ref]: http://example.invalid",
    "# fake heading",
    "Setext\n=====",
    "a\n---",
    "\\<!-- backslash then comment",
    "    indented code",
]


def _spoofed(field: str, payload: str) -> PackRecordInput:
    row, claims = make_row(), make_claims()
    if field == "entities":
        row["entities"] = [payload, "alpha"]
    elif field in ("claim_text", "quote"):
        claims[0][field] = payload
    else:
        row[field] = payload
    return PackRecordInput(row, claims, make_sources())


@pytest.mark.parametrize("field", ["subject", "gist", "body", "entities", "claim_text", "quote"])
@pytest.mark.parametrize("payload", SPOOF_PAYLOADS)
def test_entry_structure_cannot_be_spoofed_or_hidden(field, payload):
    result = build([_spoofed(field, payload)])
    assert slugs(result) == ["guides/one"]
    content = result.entries[0].content
    tokens = _structure(content)
    types = {t.type for t in tokens}
    assert not types & {"fence", "html_block", "html_inline", "link_open", "image", "hr"}, types
    headings = []
    for i, tok in enumerate(tokens):
        if tok.type == "heading_open":
            headings.append(tokens[i + 1].content)
    if field == "subject":
        assert headings[1:] == EXPECTED_HEADINGS[1:], headings
    else:
        assert headings == EXPECTED_HEADINGS, headings


@pytest.mark.parametrize("field", ["subject", "gist", "body", "entities", "claim_text", "quote"])
def test_no_raw_html_link_or_reference_syntax_survives_in_markdown_files(field):
    payload = "<b>x</b> <!-- c [t](http://e.invalid) ![i](http://e.invalid) [t][r] \\<"
    result = build([_spoofed(field, payload)])
    for text in (result.entries[0].content, result.index_md):
        assert re.search(r"(?<!\\)<", text.replace("\\\\", "")) is None, text
        assert "](" not in text.replace("]\\(", "")
        assert "][" not in text.replace("]\\[", "")


def test_inline_escapes_double_backslashes_so_an_escape_cannot_be_neutralized():
    assert escape_markdown_block("\\<") == "\\\\\\<"
    assert escape_markdown_block("a<b") == "a\\<b"
    assert escape_markdown_block("[x](y)") == "\\[x]\\(y)"
    assert escape_markdown_block("[x][y]") == "\\[x]\\[y]"
    assert escape_markdown_block("[REDACTED] kept") == "[REDACTED] kept"
    assert escape_markdown_line("<i>") == "\\<i>"


def test_index_and_manifest_escape_subject_and_gist_exactly_once():
    result = build([thin(subject="a <b> [c](d)", gist="g <h>")], tier=1)
    assert "## a \\<b> \\[c]\\(d)\n" in result.index_md
    assert "- Gist: g \\<h>\n" in result.index_md
    assert "\\\\<" not in result.index_md
    assert json.loads(result.manifest_json)["entries"][0]["subject"] == "a <b> [c](d)"
    multi = build([thin(subject="two\nlines here")], tier=0)
    assert json.loads(multi.manifest_json)["entries"][0]["subject"] == "two lines here"


INVISIBLE = [
    "\u202e",
    "\u202d",
    "\u202a",
    "\u202c",
    "\u2066",
    "\u2069",
    "\u200e",
    "\u200f",
    "\u061c",
    "\u200b",
    "\u200d",
    "\u2060",
    "\ufeff",
]


@pytest.mark.parametrize("char", INVISIBLE)
@pytest.mark.parametrize("field", ["subject", "gist", "body", "claim_text", "quote", "entities"])
def test_bidi_and_zero_width_characters_are_removed_everywhere(char, field):
    result = build([_spoofed(field, "a" + char + "b")])
    assert char not in all_text(result)
    assert "ab" in all_text(result)


@pytest.mark.parametrize("char", ["\x00", "\x01", "\x07", "\x1b", "\x7f", "\x80", "\x90", "\x9f"])
@pytest.mark.parametrize("field", ["subject", "gist", "body", "claim_text", "quote", "entities"])
def test_control_characters_are_removed_everywhere(char, field):
    result = build([_spoofed(field, "a" + char + "b")])
    assert char not in all_text(result)
    assert "ab" in all_text(result)


@pytest.mark.parametrize(
    "name",
    [
        "aux.x",
        "con.md",
        "nul.y",
        "com1.z",
        "lpt1.a",
        "con.tar.gz",
        "com9.txt",
        "lpt9.md",
        "prn.x",
        "aux",
        "nul",
        "com5",
        "lpt3",
        "com0",
        "lpt0.x",
        "com0.tar",
    ],
)
def test_device_names_are_refused_by_the_part_before_the_first_dot(name):
    with pytest.raises(AgentPackNameError):
        validate_entry_name(name)
    with pytest.raises(AgentPackNameError):
        parse_entry_path(f"entries/{name}.md")


@pytest.mark.parametrize("name", ["console", "auxiliary.x", "com10", "lpt10.x", "icon.md", "a.con", "xcon.x"])
def test_names_that_only_resemble_devices_are_allowed(name):
    assert validate_entry_name(name) == name


def test_device_slugs_fall_back_and_reserved_names_are_exact():
    names = resolve_entry_names(["aux.x", "con.md"])
    assert names["aux.x"] == fallback_name("aux.x") and names["con.md"] == fallback_name("con.md")
    for name in ("entries", "manifest.json", "index.md", "index", "ENTRIES", "Manifest.JSON"):
        with pytest.raises(AgentPackNameError):
            validate_entry_name(name)
    assert validate_entry_name("manifest") == "manifest"
    assert validate_entry_name("indexes") == "indexes"


@pytest.mark.parametrize("namespace", [None, 5, b"corp", ["corp"]])
def test_a_row_without_a_text_namespace_fails_closed(namespace):
    result = build([thin(namespace=namespace), thin("guides/two")], tier=0)
    assert slugs(result) == ["guides/two"]
    assert skipped(result) == {ap.REASON_RECORD_UNREADABLE: 1}


def test_a_row_with_no_namespace_key_fails_closed():
    row = make_row()
    del row["namespace"]
    assert skipped(build([PackRecordInput(row)], tier=0)) == {ap.REASON_RECORD_UNREADABLE: 1}


@pytest.mark.parametrize("requested", ["VAULT", "Vault", " vault ", "vAuLt"])
def test_the_vault_namespace_request_is_matched_ignoring_case_and_padding(requested):
    # Rows carry no vault marker of their own, so only the request-level check can skip them.
    rows = [thin(namespace=NS)]
    result = build(rows, who=ROOT, namespace=requested, tier=0)
    assert slugs(result) == [] and skipped(result) == {ap.REASON_VAULT_NAMESPACE: 1}


@pytest.mark.parametrize("row_ns", ["VAULT", "Vault", " vault ", "\tvault"])
def test_a_vault_row_namespace_is_matched_ignoring_case_and_padding(row_ns):
    result = build([thin(namespace=row_ns), thin("guides/two")], tier=0)
    assert slugs(result) == ["guides/two"]
    assert skipped(result) == {ap.REASON_VAULT_NAMESPACE: 1}


def test_public_helpers_raise_only_the_typed_family():
    calls = [
        lambda: build_manifest(namespace=NS, tier=0, entries=[{}]),
        lambda: build_manifest(namespace=NS, tier=0, entries=None),
        lambda: build_manifest(namespace=NS, tier=0, entries=[{"slug": "a"}]),
        lambda: build_manifest(namespace=NS, tier=0, entries=[], producer_version=5),
        lambda: compute_entry_sha256(None),
        lambda: compute_entry_sha256(5),
        lambda: compute_entry_sha256("\ud800"),
        lambda: compute_pack_digest(None),
        lambda: compute_pack_digest([1]),
        lambda: compute_pack_digest({"a": {1, 2}}),
        lambda: compute_pack_digest({"a": "\ud800"}),
        lambda: canonical_json({1, 2}),
        lambda: canonical_json({"a": object()}),
        lambda: escape_markdown_block(None),
        lambda: escape_markdown_block(5),
        lambda: escape_markdown_block(b"x"),
        lambda: escape_markdown_line(None),
        lambda: escape_markdown_line(["x"]),
        lambda: fallback_name(5),
        lambda: fallback_name(None),
        lambda: resolve_entry_names(5),
        lambda: resolve_entry_names([1]),
        lambda: resolve_entry_names(None),
        lambda: verify_pack({"format": ap.AGENT_PACK_FORMAT, "entries": []}, None),
        lambda: verify_pack({"format": ap.AGENT_PACK_FORMAT, "entries": []}, {"a": 1}),
        lambda: verify_pack({"format": ap.AGENT_PACK_FORMAT, "entries": []}, {}, 5),
        lambda: verify_pack({"format": ap.AGENT_PACK_FORMAT, "entries": []}, {}, [1]),
        lambda: build([thin()], who=object(), tier=0),
        lambda: build([thin()], who="u1", tier=0),
        lambda: build([thin()], who={"role": "root"}, tier=0),
    ]
    for call in calls:
        with pytest.raises(AgentPackError):
            call()


def test_non_sequence_claims_and_sources_are_skipped_not_raised():
    for claims, sources in ((5, make_sources()), (make_claims(), "x"), ({"a": 1}, {"b": 2}), (None, None)):
        result = build([PackRecordInput(make_row(), claims, sources)])
        assert skipped(result) == {ap.REASON_RECORD_UNREADABLE: 1}


def test_verify_reports_a_surrogate_entry_as_a_hash_mismatch_not_an_error():
    manifest, contents = _good()
    contents["entries/a.md"] = "x\ud800"
    assert ap.DRIFT_HASH_MISMATCH in verify_pack(manifest, contents).drift_codes


def test_verify_survives_an_unhashable_digest_input():
    manifest, contents = _good()
    manifest["extra"] = {"k": {1, 2}}
    assert verify_pack(manifest, contents).drift_codes == (ap.DRIFT_UNKNOWN_FORMAT,)


def test_keys_that_collide_after_masking_make_the_record_unreadable():
    assert skipped(build([_with_claim(source_span={"a": 1, "a\u200b": 2})])) == {ap.REASON_RECORD_UNREADABLE: 1}


def test_masking_keeps_the_key_and_separator_and_replaces_only_the_value():
    t = _token()
    expected = {
        "redis_url": "redis://:[REDACTED]@cache.internal:6379/0",
        "url_user": "https://svc:[REDACTED]@host.example/p",
        "auth_single": "Authorization: [REDACTED]",
        "bearer_inline": "sent Bearer [REDACTED] here",
        "url_encoded": "x=1&password%3D[REDACTED]&y=2",
        "mixed_case": "PassWord: [REDACTED]",
        "private_key_name": "private_key = [REDACTED]",
    }
    shapes = _masked_shapes()
    for name, want in expected.items():
        assert ap._mask(shapes[name][0].replace(shapes[name][1], t)) == want.replace("[REDACTED]", "[REDACTED]"), name
    assert ap._mask("pass" + "word: " + t + " and more") == "password: [REDACTED] and more"
    assert ap._mask('{"api_' + 'key": "' + t + '", "n": 1}') == '{"api_key": [REDACTED], "n": 1}'


# -- review round 3 ---------------------------------------------------------------------------------------

_PW = "pass" + "word"
_CAP = core_config.AGENT_PACK_MAX_FIELD_BYTES
_RUN = core_config.AGENT_PACK_MAX_WORD_RUN


def _v() -> str:
    """A value no detector recognizes on its own, so only the keyword gives it away."""
    return "v" + secrets.token_hex(6)


def _rep(unit: str, size: int = _CAP) -> str:
    return (unit * (size // len(unit) + 1))[:size]


# Every hostile shape below is exactly the field cap (or under it).
_HOSTILE_SHAPES: dict[str, str] = {
    "keyword run": _rep(_PW),
    "api key run": _rep("api_" + "key"),
    "apikey run": _rep("api" + "key"),
    "token run": _rep("to" + "ken"),
    "key=value pairs": _rep(_PW + "=x "),
    "key then colon": _rep(_PW + ": "),
    "key then space": _rep(_PW + " "),
    "api key then space": _rep("api_" + "key "),
    "private key then space": _rep("private_" + "key "),
    "bearer then space": _rep("bearer "),
    "bearer with digits": _rep("Bearer abcdefg1 "),
    "authorization run": _rep("authorization"),
    "authorization bearer": _rep("Authorization: Bearer "),
    "open brackets": "[" * _CAP,
    "encoded equals": _rep("%3D"),
    "key encoded equals": _rep(_PW + "%3D"),
    "colons": ":" * _CAP,
    "equals": "=" * _CAP,
    "spaces": " " * _CAP,
    "key then spaces": _PW + " " * (_CAP - len(_PW)),
    "key equals spaces": _PW + "=" + " " * (_CAP - len(_PW) - 1),
    "unterminated double quote": _rep(_PW + '="a '),
    "unterminated single quote": _rep(_PW + "='a "),
    "json key": _rep('"' + _PW + '": "'),
    "scheme userinfo": _rep("a://:"),
    "scheme userinfo value": _rep("a://:x"),
    "long scheme": "http://" + "a" * (_CAP - 7),
    "split by emphasis": _rep("pass**word**="),
    "character references": _rep(_PW + "&#61;x "),
    "ampersand entities": _rep("&amp;"),
    "huge numeric reference": "&#" + "9" * (_CAP - 2),
    "bare ampersands": "&" * _CAP,
    "backticks": "`" * _CAP,
    "stars": "*" * _CAP,
    "backslashes": "\\" * _CAP,
    "underscores": "_" * _CAP,
    "hyphens": "-" * _CAP,
    "token joined by hyphens": _rep("eyJ-"),
    "rule lines": _rep("- "),
    "ordered items": _rep("1. "),
    "headings": "#" * _CAP,
    "quotes": ">" * _CAP,
    "angle brackets": "<" * _CAP,
    "link openers": _rep("]("),
    "newlines": "\n" * _CAP,
    "compatibility expansion": "\ufdfa" * (_CAP // 3),
}


@pytest.mark.parametrize("name", sorted(_HOSTILE_SHAPES))
def test_hostile_text_at_the_field_cap_is_handled_in_under_a_second(name):
    text = _HOSTILE_SHAPES[name]
    assert len(text.encode("utf-8")) <= _CAP
    stages = (ap._mask, ap._mask_obfuscated, ap._redacted, ap.escape_markdown_block, ap.escape_markdown_line)
    for stage in stages:
        start = time.perf_counter()
        try:
            stage(text)
        except Exception:
            pass
        assert time.perf_counter() - start < 1.0, (name, stage.__name__)
    start = time.perf_counter()
    result = build([full("a", body=text, gist=text), full("b")])
    assert time.perf_counter() - start < 2.0
    assert "b" in slugs(result)


def test_slug_checks_are_bounded_by_the_slug_length():
    start = time.perf_counter()
    for slug in ("eyj" * 66, _PW + "-" * 150, "a/" * 99 + "a", ("secret/" * 28)[:199]):
        ap._slug_flagged(slug)
    assert time.perf_counter() - start < 1.0


def test_the_field_cap_is_defined_once_in_config():
    assert ap.AGENT_PACK_MAX_FIELD_BYTES is core_config.AGENT_PACK_MAX_FIELD_BYTES
    assert ap.AGENT_PACK_MAX_WORD_RUN is core_config.AGENT_PACK_MAX_WORD_RUN
    assert ap.AGENT_PACK_MAX_RECORD_INPUT_BYTES is core_config.AGENT_PACK_MAX_RECORD_INPUT_BYTES


def test_a_field_over_the_cap_makes_only_its_record_unreadable():
    exact = "a " * (_CAP // 2 - 1) + "ab"
    assert len(exact.encode("utf-8")) == _CAP
    assert slugs(build([full("a", body=exact)])) == ["a"]
    over = exact + "c"
    result = build([full("a", body=over), full("b")])
    assert slugs(result) == ["b"]
    assert skipped(result) == {ap.REASON_FIELD_TOO_LARGE: 1}


def test_the_cap_counts_utf8_bytes_not_characters():
    wide = "\u00e9 " * (_CAP // 2)
    assert len(wide) == _CAP and len(wide.encode("utf-8")) > _CAP
    assert skipped(build([full("a", body=wide)])) == {ap.REASON_FIELD_TOO_LARGE: 1}


@pytest.mark.parametrize("field", ["subject", "gist", "body", "entities", "claim_text", "quote", "source_span"])
def test_every_free_text_field_is_capped(field):
    over = "a " * (_CAP // 2 + 1)
    assert skipped(build([_redaction_record(field, over)])) == {ap.REASON_FIELD_TOO_LARGE: 1}


def test_an_over_cap_field_never_reaches_the_shared_helper(monkeypatch):
    seen: list[str] = []
    real = ap.redact_content

    def spy(text):
        seen.append(text)
        return real(text)

    monkeypatch.setattr(ap, "redact_content", spy)
    build([full("a", body="a " * (_CAP // 2 + 1)), full("b")])
    assert seen and all(len(t.encode("utf-8")) <= _CAP for t in seen)


def test_the_shared_helper_never_sees_a_word_run_over_the_bound(monkeypatch):
    seen: list[str] = []
    real = ap.redact_content
    monkeypatch.setattr(ap, "redact_content", lambda t: (seen.append(t), real(t))[1])
    for text in ("a" * (_RUN + 1), "-".join(["ab"] * _RUN), _rep("eyJ-", _RUN * 2), "x." * _RUN):
        assert skipped(build([full("a", body=text)])) == {ap.REASON_FIELD_TOO_LARGE: 1}, text[:10]
    assert slugs(build([full("a", body="a" * _RUN)])) == ["a"]
    assert all(max(map(len, re.findall(r"[\w.\-]+", t)), default=0) <= _RUN for t in seen)


def test_a_record_whose_fields_together_pass_the_record_budget_is_unreadable():
    budget = core_config.AGENT_PACK_MAX_RECORD_INPUT_BYTES
    text = ("lorem ipsum " * 3000)[: _CAP - 1000]
    count = budget // len(text) + 2
    claims = [{"claim_index": i, "claim_text": text} for i in range(count)]
    result = build([PackRecordInput(make_row("a"), claims, make_sources()), full("b")])
    assert slugs(result) == ["b"]
    assert skipped(result) == {ap.REASON_FIELD_TOO_LARGE: 1}
    few = [{"claim_index": i, "claim_text": text} for i in range(budget // len(text) // 2)]
    assert slugs(build([PackRecordInput(make_row("a"), few, make_sources())])) == ["a"]


def test_the_record_budget_resets_for_every_record():
    text = ("lorem ipsum " * 3000)[: _CAP - 1000]
    n = core_config.AGENT_PACK_MAX_RECORD_INPUT_BYTES // len(text) // 2
    claims = [{"claim_index": i, "claim_text": text} for i in range(n)]
    records = [PackRecordInput(make_row(f"r{i}"), claims, make_sources()) for i in range(3)]
    assert slugs(build(records)) == ["r0", "r1", "r2"]


@pytest.mark.parametrize("with_credential", [True, False])
def test_text_that_grows_past_the_cap_when_normalized_is_unreadable(with_credential):
    grows = "\ufdfa " * 1900
    assert len(grows.encode("utf-8")) < _CAP < len(ap._fold(grows))
    tail = " " + _PW + "=" + _v() if with_credential else ""
    result = build([full("a", body=grows + tail), full("b")])
    assert slugs(result) == ["b"]
    assert skipped(result) == {ap.REASON_FIELD_TOO_LARGE: 1}


def test_the_bearer_mask_needs_a_digit_or_punctuation_in_the_token():
    assert ap._mask("the bearer authentication scheme") == "the bearer authentication scheme"
    assert ap._mask("sent bearer abcdefg1 now") == "sent bearer [REDACTED] now"
    assert ap._mask("sent bearer abcd-efghij now") == "sent bearer [REDACTED] now"
    assert ap._mask("sent bearer abc1 now") == "sent bearer abc1 now"


# -- hostile records never abort the export ----------------------------------------------------------------


@pytest.fixture
def deep_json_overflows(monkeypatch):
    """Make the JSON decoder behind the secret classifier overflow on a deep array.

    Whether a 32k-deep array overflows the real parser depends on the interpreter
    (it does on 3.13, it parses on 3.14), so the overflow is injected: the decoder
    raises RecursionError for deeply nested arrays and is real for everything else.
    """
    real_loads = json.loads

    def loads(text, *args, **kwargs):
        if isinstance(text, str) and text.startswith("[" * 1000):
            raise RecursionError("maximum recursion depth exceeded while decoding a JSON array")
        return real_loads(text, *args, **kwargs)

    class _JsonWithOverflow:
        def __getattr__(self, name):
            return getattr(json, name)

    shim = _JsonWithOverflow()
    shim.loads = loads
    monkeypatch.setattr(secret_detection, "json", shim)


def test_a_deeply_nested_looking_field_skips_only_its_record(deep_json_overflows):
    result = build([full("a", body="[" * (_CAP - 100)), full("b")])
    assert slugs(result) == ["b"]
    assert skipped(result) == {ap.REASON_RECORD_UNREADABLE: 1}


_RAISED = [RecursionError, ValueError, OverflowError, UnicodeError, TypeError, AttributeError, KeyError, IndexError]


class _CustomError(Exception):
    pass


def test_memory_errors_and_interrupts_are_not_ordinary_exceptions_to_swallow():
    for fatal in (KeyboardInterrupt, SystemExit):
        assert not issubclass(fatal, Exception)
    assert issubclass(MemoryError, Exception)


@pytest.mark.parametrize("raised", _RAISED + [ZeroDivisionError, RuntimeError, _CustomError])
def test_every_documented_exception_from_rendering_skips_only_its_record(monkeypatch, raised):
    real = ap._render_entry

    def render(row, claims, sources, tier):
        if row["slug"] == "a":
            raise raised("hostile")
        return real(row, claims, sources, tier)

    monkeypatch.setattr(ap, "_render_entry", render)
    result = build([full("a"), full("b")])
    assert slugs(result) == ["b"]
    assert skipped(result) == {ap.REASON_RECORD_UNREADABLE: 1}


@pytest.mark.parametrize("fatal", [KeyboardInterrupt, SystemExit, MemoryError])
def test_interrupts_and_memory_errors_are_never_swallowed(monkeypatch, fatal):
    def render(row, claims, sources, tier):
        raise fatal()

    monkeypatch.setattr(ap, "_render_entry", render)
    with pytest.raises(fatal):
        build([full("a")])


class _HostileRow(dict):
    def get(self, key, default=None):
        if key == "stale_at":
            raise TypeError("hostile mapping")
        return super().get(key, default)


def test_a_hostile_mapping_in_the_gate_phase_skips_only_its_record():
    bad = PackRecordInput(_HostileRow(make_row("a")))
    result = build([bad, full("b")])
    assert slugs(result) == ["b"]
    assert skipped(result) == {ap.REASON_RECORD_UNREADABLE: 1}


@pytest.mark.parametrize("field", ["claim_index", "source_version"])
def test_an_oversized_integer_makes_its_record_unreadable(field):
    if field == "claim_index":
        rec = _with_claim(claim_index=10**5000)
    else:
        sources = make_sources()
        sources[0]["source_version"] = 10**5000
        rec = PackRecordInput(make_row(), make_claims(), sources)
    result = build([rec, full("b")])
    assert slugs(result) == ["b"]
    assert skipped(result) == {ap.REASON_RECORD_UNREADABLE: 1}


def test_integers_at_the_render_bound_are_accepted_and_one_past_is_not():
    top = 2**63 - 1
    assert slugs(build([_with_claim(claim_index=top)])) == ["guides/one"]
    assert skipped(build([_with_claim(claim_index=top + 1)])) == {ap.REASON_RECORD_UNREADABLE: 1}
    for version, ok in ((top, True), (top + 1, False), (-top, True), (-top - 1, False)):
        sources = make_sources()
        sources[0]["source_version"] = version
        result = build([PackRecordInput(make_row(), make_claims(), sources)])
        assert (slugs(result) == ["guides/one"]) is ok, version
    assert skipped(build([full("a", revision=10**5000)])) == {ap.REASON_RECORD_UNREADABLE: 1}
    assert skipped(build([full("a", confidence=10**5000)])) == {ap.REASON_RECORD_UNREADABLE: 1}


_EARLY = datetime(1, 1, 1, tzinfo=timezone(timedelta(hours=5)))
_LATE = datetime(9999, 12, 31, 23, 0, tzinfo=timezone(timedelta(hours=-5)))


@pytest.mark.parametrize("field", ["valid_from", "valid_until", "compiled_at"])
@pytest.mark.parametrize("bad", [_EARLY, _LATE, "0001-01-01T00:00:00+05:00", "9999-12-31T23:00:00-05:00"])
def test_an_instant_with_no_utc_form_makes_its_record_unreadable(field, bad):
    result = build([full("a", **{field: bad}), full("b")])
    assert slugs(result) == ["b"]
    assert skipped(result) == {ap.REASON_RECORD_UNREADABLE: 1}


@pytest.mark.parametrize("bad", [_EARLY, _LATE, "0001-01-01T00:00:00+05:00"])
def test_normalize_instant_raises_the_typed_error_for_an_out_of_range_instant(bad):
    with pytest.raises(AgentPackArgumentError):
        normalize_instant(bad)


def test_normalize_instant_pads_the_year_to_four_digits():
    assert normalize_instant(datetime(5, 1, 2, 3, 4, 5)) == "0005-01-02T03:04:05.000000Z"
    assert normalize_instant(datetime(1, 1, 1)) == "0001-01-01T00:00:00.000000Z"
    assert normalize_instant("0999-12-31T23:59:59.5Z") == "0999-12-31T23:59:59.500000Z"
    assert normalize_instant(datetime(2026, 12, 13, 1, 2, 3, 40)) == "2026-12-13T01:02:03.000040Z"


@pytest.mark.parametrize(
    "value", ["9" * 5000, 10**5000, "1e999999999999999999999"], ids=["digit-text", "big-int", "big-exponent"]
)
def test_normalize_decimal_is_typed_for_huge_numbers(value):
    try:
        normalize_decimal(value)
    except AgentPackArgumentError:
        pass


@pytest.mark.parametrize("bad", ["0", "-1", "99999999999", "x"])
@pytest.mark.parametrize(
    "name", ["MNEMOS_AGENT_PACK_MAX_RECORDS", "MNEMOS_AGENT_PACK_MAX_ENTRY_BYTES", "MNEMOS_AGENT_PACK_MAX_TOTAL_BYTES"]
)
def test_an_out_of_range_environment_limit_is_a_typed_argument_error(monkeypatch, name, bad):
    monkeypatch.setenv(name, bad)
    with pytest.raises(AgentPackArgumentError) as err:
        build([thin()], tier=0)
    assert err.value.reason == ap.REASON_INVALID_ARGUMENT


@pytest.mark.parametrize("fn", [validate_entry_name, slug_to_entry_name, ap.entry_path])
@pytest.mark.parametrize("name", ["a\ud800", "\udfff", "a/\ud800"])
def test_a_lone_surrogate_name_raises_the_typed_name_error(fn, name):
    with pytest.raises(AgentPackNameError):
        fn(name)


def test_other_name_helpers_are_typed_for_a_lone_surrogate():
    with pytest.raises(AgentPackNameError):
        parse_entry_path("entries/a\ud800.md")
    with pytest.raises(AgentPackError):
        fallback_name("\ud800")
    with pytest.raises(AgentPackError):
        resolve_entry_names(["\ud800"])
    assert escape_markdown_block("a\ud800b") == "a\ufffdb"
    assert escape_markdown_line("a\ud800b") == "a\ufffdb"


def test_verify_survives_an_oversized_integer_in_the_manifest():
    manifest, contents = _good()
    manifest["entries"][0]["revision"] = 10**5000
    assert verify_pack(manifest, contents).drift_codes == (ap.DRIFT_UNKNOWN_FORMAT,)


# -- structured keys are folded before the credential check -----------------------------------------------


_KEY_PROBES = [
    "Pass\u200bword",
    "pass\xadword",
    "p\u0430ssword",
    "pass\u2060word",
    "passw\x00ord",
    "pass\ufeffword",
    "pass\u202eword",
    "pass word",
    "api key",
    "private key",
    "\uff30\uff21\uff33\uff33\uff37\uff2f\uff32\uff24",
    "bearer",
    "auth",
    "jwt",
    "Session",
    "cookie",
    "DSN",
    "connection_string",
    "access-key",
    "ACCESS.KEY",
    "pass**word**",
    "p\u03b1ssword",
    "pass_word",
    "TOKEN",
    "passwd",
    "pwd",
]


@pytest.mark.parametrize("key", _KEY_PROBES)
def test_a_credential_key_is_recognized_after_folding(key):
    assert ap._credential_key(key)
    value = _v()
    for field in ("source_span", "source_hashes"):
        result = build([_with_claim(**{field: {key: value, "keep": "visible"}})])
        text = all_text(result)
        assert slugs(result) == ["guides/one"]
        assert value not in text
        assert '"keep":"visible"' in text
        assert "[REDACTED]" in text


@pytest.mark.parametrize("key", ["m1", "hash", "span_start", "start", "x", "passenger", "tok", "wordpass"])
def test_ordinary_keys_are_not_masked(key):
    assert not ap._credential_key(key)
    result = build([_with_claim(source_hashes={key: "visible"})])
    assert f'"{key}":"visible"' in all_text(result)


# -- free text hidden from the keyword masks --------------------------------------------------------------


def _obfuscated(v: str) -> dict[str, str]:
    return {
        "bold": f"pass**word**={v}",
        "italic": f"to*ken*={v}",
        "code": f"api`key`={v}",
        "escaped underscore": f"pass\\_word={v}",
        "soft hyphen": f"pass\xadword={v}",
        "decimal reference": f"{_PW}&#61;{v}",
        "letter reference": f"pass&#119;ord={v}",
        "named reference": f"{_PW}&equals;{v}",
        "hex reference": f"{_PW}&#x3d;{v}",
        "look-alike letter": f"p\u0430ssword={v}",
        "fullwidth": f"\uff50\uff41\uff53\uff53\uff57\uff4f\uff52\uff44={v}",
        "colon reference": f"{_PW}&colon; {v}",
        "mixed": f"**pa**ss`wo`rd&#x3A; {v}",
        "greek": f"p\u03b1ssword: {v}",
    }


@pytest.mark.parametrize("name", sorted(_obfuscated("x")))
@pytest.mark.parametrize("field", ["body", "gist", "claim_text", "quote", "subject"])
def test_a_keyword_hidden_by_markup_escapes_or_references_is_still_masked(name, field):
    value = _v()
    text = "before " + _obfuscated(value)[name] + " after"
    result = build([_redaction_record(field, text)])
    assert slugs(result) == ["guides/one"], name
    assert value not in all_text(result), name
    assert "[REDACTED]" in all_text(result), name


def test_text_without_a_credential_is_not_rewritten_by_the_detection_pass():
    for text in ("see **bold** and `code` and a_b-c", "caf\u00e9 \u00bd &amp; more", "plain words only"):
        assert ap._mask_obfuscated(text) == text


def test_the_detection_pass_masks_the_whole_field_and_keeps_the_key():
    value = _v()
    out = ap._redacted("note: pass**word**=" + value + " end")
    assert value not in out
    assert out.startswith("note: ") and _PW + "=[REDACTED]" in out


def test_an_unreadable_character_reference_makes_the_record_unreadable():
    result = build([full("a", body="&#" + "9" * 5000), full("b")])
    assert slugs(result) == ["b"]


# -- the key/value scan is exact where the old patterns were ----------------------------------------------


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        (_PW + "=abc def", _PW + "=[REDACTED] def"),
        (_PW + ' = "a b" tail', _PW + " = [REDACTED] tail"),
        (_PW + ": 'a b' tail", _PW + ": [REDACTED] tail"),
        (_PW + ":\nnext", _PW + ":\n[REDACTED]"),
        ('{"' + _PW + '": "abc", "n": 1}', '{"' + _PW + '": [REDACTED], "n": 1}'),
        (_PW + "%3Dabc&x=1", _PW + "%3D[REDACTED]&x=1"),
        ("client_" + "secret=abc;rest", "client_" + "secret=[REDACTED];rest"),
        (_PW + "=[REDACTED]", _PW + "=[REDACTED]"),
        (_PW + '="unterminated', _PW + "=[REDACTED]"),
        (_PW + "='unterminated\nnext line", _PW + "=[REDACTED]\nnext line"),
        (_PW + "= ,x", _PW + "= ,x"),
        (_PW + " is long", _PW + " is long"),
        ("tokens are fine", "tokens are fine"),
    ],
)
def test_the_key_value_scan_replaces_only_the_value(text, expected):
    assert ap._mask_key_values(text) == expected


# -- slugs ------------------------------------------------------------------------------------------------


def _b64(obj: dict[str, Any]) -> str:
    import base64

    return base64.urlsafe_b64encode(json.dumps(obj).encode()).rstrip(b"=").decode()


def _bad_slugs() -> dict[str, str]:
    body = "".join(secrets.choice("abcdefghijklmnopqrstuvwxyz234567") for _ in range(16))
    jwt = ".".join([_b64({"alg": "HS256"}), _b64({"sub": "1234567890"}), secrets.token_urlsafe(24)]).lower() + "a"
    return {
        "lowercase akia": "aki" + "a" + body,
        "keyword dash": _PW + "-" + "a1b2c3d4e5f6g7h8",
        "bearer dash": "bearer-" + "a1b2c3d4e5f6g7h8",
        "secret path": "secret/" + "a1b2c3d4e5f6g7h8",
        "token underscore": "my_" + "token_" + "x9y8z7w6v5u4",
        "api key dash": "api-" + "key-" + "q1w2e3r4t5y6",
        "nested keyword": "guides/" + _PW + "." + "z9x8c7v6b5n4",
        "lowercase jwt": jwt,
    }


@pytest.mark.parametrize("name", sorted(_bad_slugs()))
def test_a_credential_shaped_slug_is_skipped_for_every_tier(name):
    slug = _bad_slugs()[name]
    assert ap._slug_flagged(slug), name
    for tier in (0, 1, 2):
        rec = full(slug) if tier == 2 else thin(slug)
        result = build([rec, full("guides/two") if tier == 2 else thin("guides/two")], tier=tier)
        assert skipped(result) == {ap.REASON_SLUG_FLAGGED: 1}, (name, tier)
        assert slug not in all_text(result)


@pytest.mark.parametrize(
    "slug",
    [
        "guides/" + _PW + "-reset",
        "secret-santa-plans",
        "token-bucket",
        "bearer-of-news",
        "guides/key-rotation",
        "notes/session-handling",
        "guides/one",
        "a",
        "2026/12/standup-notes",
    ],
)
def test_ordinary_slugs_are_not_flagged(slug):
    assert not ap._slug_flagged(slug)
    assert slugs(build([thin(slug)], tier=0)) == [slug]


def _tampered(**entry_over: Any):
    manifest, contents = _good()
    manifest["entries"][0].update(entry_over)
    manifest["pack_digest"] = compute_pack_digest(manifest)
    return manifest, contents


def test_verify_accepts_a_pack_whose_entry_fields_are_clean():
    manifest, contents = _tampered()
    assert verify_pack(manifest, contents).ok


@pytest.mark.parametrize("bad", ["", "xyz", "A" * 64, "a" * 63, "a" * 65, None, 5, "a" * 63 + "\n"])
def test_verify_flags_a_content_hash_that_is_not_lowercase_hex(bad):
    manifest, contents = _tampered(content_hash=bad)
    assert verify_pack(manifest, contents).drift_codes == (ap.DRIFT_BAD_CONTENT_HASH,)


def test_verify_flags_a_credential_shaped_slug():
    slug = _bad_slugs()["secret path"]
    manifest, contents = _tampered(slug=slug)
    assert verify_pack(manifest, contents).drift_codes == (ap.DRIFT_SLUG_FLAGGED,)


@pytest.mark.parametrize("bad", ["Bad Slug", "UPPER", "", None, 7, "a" * 201])
def test_verify_flags_a_slug_that_is_not_canonical(bad):
    manifest, contents = _tampered(slug=bad)
    assert ap.DRIFT_UNKNOWN_FORMAT in verify_pack(manifest, contents).drift_codes


def test_verify_flags_a_file_that_is_present_but_not_listed_without_a_file_list():
    manifest, contents = _good()
    assert verify_pack(manifest, contents).ok
    contents["entries/zzz.md"] = "extra\n"
    assert verify_pack(manifest, contents).drift_codes == (ap.DRIFT_EXTRA_FILE,)
    assert verify_pack(manifest, contents, list(contents)).drift_codes == (ap.DRIFT_EXTRA_FILE,)
    clean, original = _good()
    assert verify_pack(clean, original, [*original, "entries/other.md"]).drift_codes == (ap.DRIFT_EXTRA_FILE,)


# -- small gaps -------------------------------------------------------------------------------------------


@pytest.mark.parametrize("name", ["com\u00b9", "lpt\u00b2.x", "com\u00b3", "com0", "lpt0.txt"])
def test_numbered_device_names_including_zero_and_superscripts_are_refused(name):
    with pytest.raises(AgentPackNameError):
        validate_entry_name(name)


def test_com10_and_above_stay_allowed_because_windows_reserves_only_one_to_nine():
    for name in ("com10", "lpt11.x", "com100"):
        assert validate_entry_name(name) == name


@pytest.mark.parametrize("namespace", ["a\nb", "a\r", "\nns", "a\x00b", "a\u2028b", "a\u2029", "a\ud800", "a\x7fb"])
def test_build_manifest_refuses_a_namespace_with_a_line_break_or_control_character(namespace):
    with pytest.raises(AgentPackArgumentError):
        build_manifest(namespace=namespace, tier=0, entries=[])


def test_build_manifest_accepts_an_ordinary_namespace():
    assert build_manifest(namespace="corp-1_a.b", tier=0, entries=[]).namespace == "corp-1_a.b"


def test_the_total_bound_stops_rendering_as_soon_as_it_is_passed(monkeypatch):
    one = build([full("r00")]).entries[0].content.encode("utf-8")
    calls: list[str] = []
    real = ap._build_entry

    def counting(slug, item, tier):
        calls.append(slug)
        return real(slug, item, tier)

    monkeypatch.setattr(ap, "_build_entry", counting)
    records = [full(f"r{i:02d}") for i in range(40)]
    with pytest.raises(AgentPackTooLargeError) as err:
        build(records, max_total_bytes=len(one) + 20)
    assert err.value.reason == ap.REASON_PACK_TOO_LARGE
    assert calls == ["r00", "r01"]
    assert err.value.measured["measured_bytes"] > len(one) + 20


def test_a_pack_that_fits_only_after_the_record_bound_is_not_refused():
    one = build([full("r00")]).total_bytes
    result = build([full(f"r{i:02d}") for i in range(10)], max_records=2, max_total_bytes=one * 3)
    assert slugs(result) == ["r00", "r01"] and result.truncated


def test_rendering_stops_at_the_first_entry_past_the_record_bound(monkeypatch):
    calls: list[str] = []
    real = ap._build_entry
    monkeypatch.setattr(ap, "_build_entry", lambda slug, item, tier: (calls.append(slug), real(slug, item, tier))[1])
    result = build([full(f"r{i:02d}") for i in range(10)], max_records=2)
    assert slugs(result) == ["r00", "r01"] and result.truncated
    assert calls == ["r00", "r01", "r02"]


def test_records_are_taken_in_slug_order_whatever_the_input_order():
    shuffled = [full(s) for s in ("r03", "r01", "r04", "r00", "r02")]
    result = build(shuffled, max_records=3)
    assert slugs(result) == ["r00", "r01", "r02"] and result.truncated


def test_a_duplicate_slug_keeps_the_first_record_and_skips_the_rest():
    result = build([full("a", subject="first"), full("a", subject="second")])
    assert skipped(result) == {ap.REASON_RECORD_UNREADABLE: 1}
    assert "first" in result.entries[0].content


# -- mutation survivors from round 2 ----------------------------------------------------------------------


@pytest.mark.parametrize("falsy", [0, "", False, [], {}, 0.0])
def test_any_stale_marker_that_is_not_none_marks_the_record_stale(falsy):
    result = build([thin(stale_at=falsy), thin("guides/two")], tier=0)
    assert slugs(result) == ["guides/two"]
    assert skipped(result) == {ap.REASON_STALE: 1}


def test_claims_with_the_same_index_are_ordered_by_text_whatever_the_input_order():
    first = {"claim_index": 0, "claim_text": "alpha claim"}
    second = {"claim_index": 0, "claim_text": "beta claim"}
    one = build([PackRecordInput(make_row(), [first, second], make_sources())]).entries[0].content
    two = build([PackRecordInput(make_row(), [second, first], make_sources())]).entries[0].content
    assert one == two
    assert one.index("alpha claim") < one.index("beta claim")


# -- review round 4 ---------------------------------------------------------------------------------------

_WORK = core_config.AGENT_PACK_MAX_WORK_DEFAULT
_PER_ANCHOR = core_config.AGENT_PACK_WORK_PER_ANCHOR


def _units(text: str) -> int:
    box = [10**9]
    token = ap._WORK_BUDGET.set(box)
    try:
        ap._charge(text)
    finally:
        ap._WORK_BUDGET.reset(token)
    return 10**9 - box[0]


def _bulky(slug: str, size: int = 5_000) -> PackRecordInput:
    return full(slug, body=("lorem ipsum " * (size // 12 + 1))[:size])


_PER_WORD = core_config.AGENT_PACK_WORK_PER_WORD


def test_work_units_are_bytes_plus_a_weight_per_word_and_per_credential_anchor():
    plain = "lorem ipsum dolor " * 50
    assert _units(plain) == len(plain) + _PER_WORD * 150
    anchored = ("api_" + "key ") * 40
    assert _units(anchored) == len(anchored) + _PER_ANCHOR * 40 + _PER_WORD * 40
    assert _units("sk-" + "x " * 10) == 23 + _PER_ANCHOR + _PER_WORD * 11


def test_the_token_keyword_is_a_cost_anchor():
    assert _units("token ") == 6 + _PER_ANCHOR + _PER_WORD
    assert _units("tokenx ") == 7 + _PER_ANCHOR + _PER_WORD


def test_an_anchor_hidden_behind_a_character_reference_is_charged():
    hidden = "&#112;assword " * 10
    assert _units(hidden) >= len(hidden) + _PER_ANCHOR * 10


def test_the_work_constants_are_pinned():
    assert core_config.AGENT_PACK_MAX_WORK_HARD_CAP == 64 * 1024 * 1024
    assert core_config.AGENT_PACK_MAX_WORK_DEFAULT == 6 * 1024 * 1024
    assert core_config.AGENT_PACK_RECORD_WORK_SHARE_PERCENT == 25
    assert core_config.AGENT_PACK_WORK_PER_ANCHOR == 100 and core_config.AGENT_PACK_WORK_PER_WORD == 8


def test_charging_happens_before_any_masking(monkeypatch):
    order: list[str] = []
    real_charge, real_normalize = ap._charge, ap._normalize_text
    monkeypatch.setattr(ap, "_charge", lambda text: (order.append("charge"), real_charge(text))[1])
    monkeypatch.setattr(ap, "_normalize_text", lambda text: (order.append("mask"), real_normalize(text))[1])
    ap._redacted("hello world")
    assert order[:2] == ["charge", "mask"]


def test_a_record_skipped_by_the_word_run_check_is_still_charged():
    box = [10**9]
    token = ap._WORK_BUDGET.set(box)
    try:
        with pytest.raises(ap._FieldTooLarge):
            ap._redacted("x" * (core_config.AGENT_PACK_MAX_WORD_RUN + 1))
    finally:
        ap._WORK_BUDGET.reset(token)
    assert box[0] < 10**9


def test_one_record_cannot_spend_more_than_its_share():
    share = core_config.AGENT_PACK_RECORD_WORK_SHARE_PERCENT
    result = build([_bulky("a", 20_000), full("b")], max_work_bytes=150_000)
    assert 20_000 + _PER_WORD * 3334 > 150_000 * share // 100
    assert skipped(result) == {ap.REASON_RECORD_TOO_COSTLY: 1}
    assert slugs(result) == ["b"] and not result.truncated


def test_the_record_share_is_deterministic_and_does_not_starve_later_records():
    records = [_bulky(f"h{i:02d}", 20_000) for i in range(6)] + [full("zz-legit")]
    first = build(records, max_work_bytes=150_000)
    again = build(list(reversed(records)), max_work_bytes=150_000)
    assert first.files() == again.files()
    assert "zz-legit" in slugs(first)
    assert skipped(first)[ap.REASON_RECORD_TOO_COSTLY] == 6


def test_the_work_budget_stops_the_export_and_marks_it_truncated():
    records = [_bulky(f"r{i:02d}") for i in range(30)]
    result = build(records, max_work_bytes=100_000)
    assert result.truncated
    kept = len(result.entries)
    gone = skipped(result)[ap.REASON_BUDGET_EXHAUSTED]
    assert 0 < kept < 30 and kept + gone == 30
    assert slugs(result) == [f"r{i:02d}" for i in range(kept)]


def test_a_spent_budget_is_a_typed_result_never_an_exception():
    result = build([_bulky("a"), _bulky("b")], max_work_bytes=1)
    assert result.entries == () and result.truncated
    assert skipped(result) == {ap.REASON_BUDGET_EXHAUSTED: 2}
    assert verify_pack(result.manifest.to_dict(), {}).ok


def test_the_work_budget_counts_records_that_are_skipped_later():
    records = [_bulky(f"r{i:02d}") for i in range(30)]
    result = build(records, max_work_bytes=100_000, max_entry_bytes=500)
    assert result.entries == () and result.truncated
    counts = skipped(result)
    assert counts[ap.REASON_ENTRY_TOO_LARGE] > 0 and counts[ap.REASON_BUDGET_EXHAUSTED] > 0
    assert sum(counts.values()) == 30


def test_the_work_budget_is_per_export_and_the_default_leaves_room():
    first = build([_bulky(f"r{i}") for i in range(5)])
    again = build([_bulky(f"r{i}") for i in range(5)])
    assert first.files() == again.files() and not first.truncated
    assert _WORK == 6 * 1024 * 1024


@pytest.mark.parametrize("bad", [0, -1, True, 1.5, "5", core_config.AGENT_PACK_MAX_WORK_HARD_CAP + 1])
def test_the_work_budget_argument_is_validated(bad):
    with pytest.raises(AgentPackArgumentError):
        build([thin()], tier=0, max_work_bytes=bad)
    assert slugs(build([thin()], tier=0, max_work_bytes=core_config.AGENT_PACK_MAX_WORK_HARD_CAP)) == ["guides/one"]


@pytest.mark.parametrize("bad", ["0", "-1", "99999999999", "x"])
def test_an_out_of_range_work_budget_environment_value_is_a_typed_argument_error(monkeypatch, bad):
    monkeypatch.setenv("MNEMOS_AGENT_PACK_MAX_WORK_BYTES", bad)
    with pytest.raises(AgentPackArgumentError):
        build([thin()], tier=0)


def test_the_work_budget_environment_value_is_honored(monkeypatch):
    monkeypatch.setenv("MNEMOS_AGENT_PACK_MAX_WORK_BYTES", "1")
    assert skipped(build([thin()], tier=0)) == {ap.REASON_BUDGET_EXHAUSTED: 1}


def test_an_oversized_record_is_refused_before_any_masking(monkeypatch):
    calls: list[int] = []
    real = ap._redacted
    monkeypatch.setattr(ap, "_redacted", lambda text: (calls.append(len(text)), real(text))[1])
    text = ("lorem ipsum " * 3000)[: _CAP - 1000]
    count = core_config.AGENT_PACK_MAX_RECORD_INPUT_BYTES // len(text) + 2
    claims = [{"claim_index": i, "claim_text": text} for i in range(count)]
    result = build([PackRecordInput(make_row("a"), claims, make_sources())])
    assert skipped(result) == {ap.REASON_FIELD_TOO_LARGE: 1}
    assert calls == []


def test_the_pre_check_sees_text_nested_in_structured_values():
    big = {"k": ["a " * (_CAP // 2 - 2)] * 12}
    result = build([_with_claim(source_span=big)])
    assert skipped(result) == {ap.REASON_FIELD_TOO_LARGE: 1}


def test_the_limits_are_the_ones_the_review_asked_for():
    assert core_config.AGENT_PACK_MAX_WORD_RUN == 128
    assert core_config.AGENT_PACK_MAX_RECORD_INPUT_BYTES == 256 * 1024


def _hostile_corpus(text):
    records = []
    for i in range(200):
        claims = [{"claim_index": n, "claim_text": text} for n in range(4)]
        records.append(PackRecordInput(make_row(f"h{i:03d}", gist=text, body=text), claims, make_sources()))
    return records


def _split_chain_text():
    rng = random.Random(1)
    lines = ["".join(rng.choices(string.ascii_lowercase, k=6)) for _ in range(5000)]
    return "\n".join(" ".join(lines[i : i + 3]) for i in range(0, 4500, 3))[:_CAP]


@pytest.mark.parametrize(("shape", "ceiling"), [("api_key", 15.0), ("split", 20.0)])
def test_two_hundred_hostile_records_at_the_caps_finish_within_the_budget_time(shape, ceiling):
    text = _rep("api_" + "key ") if shape == "api_key" else _split_chain_text()
    start = time.perf_counter()
    result = build(_hostile_corpus(text))
    elapsed = time.perf_counter() - start
    assert elapsed < ceiling, elapsed
    assert result.truncated and skipped(result)[ap.REASON_BUDGET_EXHAUSTED] > 0
    assert sum(skipped(result).values()) + len(result.entries) == 200


def test_two_hundred_hostile_records_that_are_all_skipped_are_cheap():
    big = "a " * (_CAP // 2 + 10)
    records = [full(f"h{i:03d}", body=big) for i in range(200)]
    start = time.perf_counter()
    result = build(records)
    assert time.perf_counter() - start < 5.0
    assert skipped(result) == {ap.REASON_FIELD_TOO_LARGE: 200}


# -- foreign objects never escape the per-record boundary --------------------------------------------------


class _Boom(Exception):
    pass


class _GetBoom(dict):
    def get(self, *args, **kwargs):
        raise _Boom("get")

    def __getitem__(self, key):
        raise _Boom("getitem")

    def items(self):
        raise _Boom("items")


class _IterBoom(dict):
    def __iter__(self):
        raise _Boom("iter")

    def items(self):
        raise _Boom("items")

    def keys(self):
        raise _Boom("keys")

    def values(self):
        raise _Boom("values")


class _ListBoom(list):
    def __iter__(self):
        raise _Boom("iter")


class _StripBoom(str):
    def strip(self, *args):
        raise _Boom("strip")


class _EncodeBoom(str):
    def encode(self, *args, **kwargs):
        raise _Boom("encode")


class _EqBoom(str):
    __hash__ = str.__hash__

    def __eq__(self, other):
        raise _Boom("eq")

    def __ne__(self, other):
        raise _Boom("ne")


def _mapping_cases():
    def row(rec, mk):
        return PackRecordInput(mk(rec.row), rec.claims, rec.sources)

    def permission(rec, mk):
        rec.row["permission"] = mk({"scope": "namespace"})

    def claim(rec, mk):
        rec.claims[0] = mk(rec.claims[0])

    def source(rec, mk):
        rec.sources[0] = mk(rec.sources[0])

    def span(rec, mk):
        rec.claims[0]["source_span"] = mk({"a": 1})

    def hashes(rec, mk):
        rec.claims[0]["source_hashes"] = mk({"m1": "h"})

    return {"row": row, "permission": permission, "claim": claim, "source": source, "span": span, "hashes": hashes}


def _list_cases():
    def entities(rec, mk):
        rec.row["entities"] = mk(["alpha"])

    def claims(rec, mk):
        return PackRecordInput(rec.row, mk(rec.claims), rec.sources)

    def sources(rec, mk):
        return PackRecordInput(rec.row, rec.claims, mk(rec.sources))

    def ids(rec, mk):
        rec.claims[0]["source_memory_ids"] = mk(["m1"])

    def span(rec, mk):
        rec.claims[0]["source_span"] = mk([1, 2])

    def hashes(rec, mk):
        rec.claims[0]["source_hashes"] = mk(["x"])

    def principals(rec, mk):
        rec.row["permission"] = {"scope": "private", "principals": mk(["u1"])}

    return {
        "entities": entities,
        "claims": claims,
        "sources": sources,
        "ids": ids,
        "span": span,
        "hashes": hashes,
        "principals": principals,
    }


def _str_cases():
    def row_field(name):
        def apply(rec, mk):
            rec.row[name] = mk(rec.row[name])

        return apply

    def claim_field(name):
        def apply(rec, mk):
            rec.claims[0][name] = mk(rec.claims[0].get(name) or "text value")

        return apply

    def source_field(name):
        def apply(rec, mk):
            rec.sources[0][name] = mk(rec.sources[0][name])

        return apply

    def entity(rec, mk):
        rec.row["entities"] = [mk("alpha")]

    def memory_id(rec, mk):
        rec.claims[0]["source_memory_ids"] = [mk("m1")]

    def leaf_span(rec, mk):
        rec.claims[0]["source_span"] = {"k": mk("v")}

    def leaf_hashes(rec, mk):
        rec.claims[0]["source_hashes"] = {"m1": mk("h")}

    cases = {name: row_field(name) for name in ("subject", "gist", "body", "namespace", "state", "compiler_version")}
    cases.update({name: claim_field(name) for name in ("claim_text", "quote", "quote_hash")})
    cases.update({name: source_field(name) for name in ("source_memory_id", "content_hash")})
    cases.update({"entity": entity, "memory_id": memory_id, "leaf_span": leaf_span, "leaf_hashes": leaf_hashes})
    return cases


def _hostile_family():
    cases = []
    for name, apply in _mapping_cases().items():
        for kind, mk in (("get", _GetBoom), ("iter", _IterBoom)):
            cases.append((f"mapping-{kind}-{name}", apply, mk))
    for name, apply in _list_cases().items():
        cases.append((f"list-iter-{name}", apply, _ListBoom))
    for name, apply in _str_cases().items():
        kinds = [("strip", _StripBoom), ("encode", _EncodeBoom)]
        if name in ("namespace", "state"):
            kinds = [("strip", _StripBoom), ("eq", _EqBoom)]
        elif name in ("leaf_span", "leaf_hashes"):
            kinds = [("encode", _EncodeBoom)]
        for kind, mk in kinds:
            cases.append((f"str-{kind}-{name}", apply, mk))
    return cases


_FAMILY = _hostile_family()


def test_the_hostile_family_has_at_least_forty_six_cases():
    assert len(_FAMILY) >= 46


@pytest.mark.parametrize(("name", "apply", "mk"), _FAMILY, ids=[c[0] for c in _FAMILY])
def test_a_foreign_object_skips_only_its_own_record(name, apply, mk):
    rec = full("a")
    rec = apply(rec, mk) or rec
    result = build([rec, full("b")])
    assert slugs(result) == ["b"], name
    assert skipped(result) == {ap.REASON_RECORD_UNREADABLE: 1}, name
    assert dict(result.unreadable_detail).get("_Boom", 0) == 1


class _LeakyError(Exception):
    pass


class _BadNameMeta(type):
    @property
    def __name__(cls):
        raise _Boom("name")


class _BadNameError(Exception, metaclass=_BadNameMeta):
    pass


class _NonStrNameMeta(type):
    @property
    def __name__(cls):
        return 42


class _NonStrNameError(Exception, metaclass=_NonStrNameMeta):
    pass


def _long_named():
    return type("L" * 80, (Exception,), {})


def _marker_named():
    return type("pw_" + _v()[:12].replace("-", "_"), (Exception,), {})


def _punct_named():
    return type("x y;z", (Exception,), {})


@pytest.mark.parametrize(
    ("make", "expected"),
    [
        (lambda: _LeakyError, "_LeakyError"),
        (lambda: ValueError, "ValueError"),
        (_marker_named, "Exception"),
        (_long_named, "Exception"),
        (_punct_named, "Exception"),
        (lambda: _BadNameError, "Exception"),
        (lambda: _NonStrNameError, "Exception"),
    ],
    ids=["module-class", "builtin", "user-built", "oversized", "punctuation", "raising-name", "non-str-name"],
)
def test_the_exception_class_name_is_sanitized(make, expected):
    cls = make()
    assert ap._safe_class_name(cls("x")) == expected


@pytest.mark.parametrize("maker", [_long_named, _punct_named], ids=["long", "punct"])
def test_a_resolvable_class_with_an_unsafe_name_is_still_reported_as_exception(maker, monkeypatch):
    cls = maker()
    monkeypatch.setattr(sys.modules[cls.__module__], cls.__name__, cls, raising=False)
    assert ap._safe_class_name(cls("x")) == "Exception"


@pytest.mark.parametrize("maker", [_marker_named, _long_named, _punct_named], ids=["marker", "long", "punct"])
def test_a_user_built_exception_class_never_reaches_the_result_or_the_log(maker, caplog):
    import logging

    cls = maker()

    def render(row, claims, sources, tier):
        raise cls("boom")

    caplog.set_level(logging.DEBUG, logger=ap.__name__)
    original = ap._render_entry
    ap._render_entry = render
    try:
        result = build([full("a")])
    finally:
        ap._render_entry = original
    assert result.unreadable_detail == (("Exception", 1),)
    assert cls.__name__ not in caplog.text and cls.__name__ not in repr(result)


def test_the_unreadable_detail_names_exception_classes_only(caplog):
    secret = _v()

    def render(row, claims, sources, tier):
        raise _LeakyError("the value was " + secret)

    import logging

    caplog.set_level(logging.DEBUG, logger=ap.__name__)
    original = ap._render_entry
    ap._render_entry = render
    try:
        result = build([full("a"), full("b")])
    finally:
        ap._render_entry = original
    assert result.unreadable_detail == (("_LeakyError", 2),)
    assert secret not in caplog.text and "_LeakyError" in caplog.text
    assert secret not in repr(result.unreadable_detail) and secret not in all_text(result)


def test_a_clean_export_has_no_unreadable_detail():
    assert build([full("a")]).unreadable_detail == ()


def test_the_detail_counts_every_kind_of_unreadable_record(deep_json_overflows):
    result = build([full("a", body="[" * (_CAP - 100)), full("b", revision=10**5000), full("c")])
    names = dict(result.unreadable_detail)
    assert sum(names.values()) == 2 and slugs(result) == ["c"]


# -- leaks found in round 3 review -----------------------------------------------------------------------


@pytest.mark.parametrize(
    "template",
    [
        "9postgres://a:{v}@h",
        "note:%20postgres://admin:{v}@db/x",
        "x9redis://:{v}@cache/0",
        "see(postgres://u:{v}@h)",
    ],
)
def test_a_url_with_userinfo_is_masked_whatever_precedes_the_scheme(template):
    value = _v()
    out = ap._mask(template.format(v=value))
    assert value not in out and "[REDACTED]@" in out


@pytest.mark.parametrize(
    "template",
    [
        _PW + ':%20"{v}"',
        _PW + ":: {v}",
        _PW + "=:{v}",
        _PW + ":%09{v}",
        _PW + ":%20%20'{v}'",
        _PW + " := {v}",
        _PW + "%3D%3D{v}",
        "pass.word={v}",
        "pass/word={v}",
        "pass:word={v}",
        "to.ken: {v}",
        "api.key={v}",
        "api/key: {v}",
        "sec.ret=%20{v}",
    ],
)
@pytest.mark.parametrize("field", ["body", "gist", "claim_text"])
def test_separators_and_split_keywords_do_not_hide_the_value(template, field):
    value = _v()
    text = "before " + template.format(v=value) + " after"
    result = build([_redaction_record(field, text)])
    assert slugs(result) == ["guides/one"]
    assert value not in all_text(result)


def test_keyword_splitting_does_not_rewrite_the_rest_of_the_text():
    value = _v()
    out = ap._mask("see https://example.org/a.b/c:d and pass.word=" + value + " then x.y/z:w")
    assert out == "see https://example.org/a.b/c:d and pass.word=[REDACTED] then x.y/z:w"
    assert ap._redacted("a.b/c:d_e-f") == "a.b/c:d_e-f"


def test_the_scan_stays_linear_with_repeated_separators_and_gaps():
    for text in (_PW + ":" * _CAP, _PW + "=%20" * (_CAP // 4), "p.a.s.s.w.o.r.d" * (_CAP // 15), "p" + "." * _CAP):
        start = time.perf_counter()
        ap._mask(text)
        assert time.perf_counter() - start < 1.0


# -- indented code blocks ---------------------------------------------------------------------------------


def _html(markdown: str) -> str:
    md = pytest.importorskip("markdown_it")
    return md.MarkdownIt("commonmark").render(markdown)


@pytest.mark.parametrize(
    "text",
    [
        "intro\n\n    code line",
        "intro\n\n\tcode line",
        "    leading code",
        "intro\n\n      deep\n\n        deeper",
        "intro\n\n \t mixed",
        "intro\n\n    - item\n    - other",
    ],
)
@pytest.mark.parametrize("field", ["body", "gist", "claim_text", "quote"])
def test_no_field_can_open_an_indented_code_block(text, field):
    result = build([_redaction_record(field, text)])
    assert result.entries
    assert "<pre" not in _html(result.entries[0].content)


def test_indent_handling_is_exact():
    assert escape_markdown_block("a\n\n    b") == "a\n\n  b"
    assert escape_markdown_block("\tb") == "  b"
    assert escape_markdown_block("   b") == "   b"
    assert escape_markdown_block("  \t b") == "  b"
    assert escape_markdown_line("    b") == "b"


# -- duplicate slugs --------------------------------------------------------------------------------------


def test_an_unreadable_first_record_does_not_suppress_a_later_valid_one_with_the_same_slug():
    bad = full("a", revision=10**5000, subject="bad one")
    good = full("a", subject="good one")
    result = build([bad, good, full("b")])
    assert slugs(result) == ["a", "b"]
    assert "good one" in result.entries[0].content and "bad one" not in result.entries[0].content
    assert skipped(result) == {ap.REASON_RECORD_UNREADABLE: 1}


def test_a_valid_first_record_wins_and_later_ones_count_as_unreadable():
    result = build([full("a", subject="first"), full("a", revision=10**5000), full("a", subject="third")])
    assert slugs(result) == ["a"] and "first" in result.entries[0].content
    assert skipped(result) == {ap.REASON_RECORD_UNREADABLE: 2}
    assert dict(result.unreadable_detail)["DuplicateSlug"] == 2


def test_duplicates_of_a_kept_slug_are_not_rendered(monkeypatch):
    calls: list[str] = []
    real = ap._build_entry
    monkeypatch.setattr(ap, "_build_entry", lambda slug, item, tier: (calls.append(slug), real(slug, item, tier))[1])
    build([full("a"), full("a"), full("a"), full("b")])
    assert calls == ["a", "b"]


def test_a_foreign_string_slug_is_exported_as_an_exact_string():
    class _Slug(str):
        def strip(self, *args):
            raise _Boom("strip")

    result = build([full("a"), full(_Slug("guides/two"))])
    assert slugs(result) == ["a", "guides/two"]
    assert all(
        type(e.slug) is str and type(e.state) is str and type(e.content_hash) is str for e in result.manifest.entries
    )


# -- J3 import round trip (fake backend, runs everywhere) --------------------


class _FakeImportRepo:
    """An in-memory compiled-record repository with the real fence semantics."""

    def __init__(self, fail: dict[str, BaseException] | None = None) -> None:
        self.stored: dict[str, dict[str, Any]] = {}
        self.fail = fail or {}
        self.writes: list[str] = []

    def seed(
        self,
        namespace: str,
        slug: str,
        *,
        revision: int,
        content_hash: str,
        permission: Any = None,
        sources: list[dict[str, Any]] | None = None,
    ) -> None:
        self.stored[f"{namespace}/{slug}"] = {
            "slug": slug,
            "revision": revision,
            "content_hash": content_hash,
            "permission": permission,
            "sources": sources or [],
        }

    async def list_record_sources(self, tx: Any, *, namespace: str, slug: str) -> list[dict[str, Any]]:
        row = self.stored.get(f"{namespace}/{slug}")
        return list(row.get("sources", [])) if row else []

    async def get_record(self, tx: Any, *, namespace: str, slug: str) -> dict[str, Any] | None:
        row = self.stored.get(f"{namespace}/{slug}")
        return dict(row) if row is not None else None

    async def replace_record(self, tx: Any, **kwargs: Any) -> dict[str, Any]:
        from mnemos.persistence.base import StaleContentHash

        key = f"{kwargs['namespace']}/{kwargs['slug']}"
        if kwargs["slug"] in self.fail:
            raise self.fail[kwargs["slug"]]
        expected = kwargs.get("expected_revision")
        current = self.stored.get(key)
        if current is None:
            if expected is not None:
                raise StaleContentHash("no row exists")
            revision = 1
        else:
            if expected is None or expected != current["revision"]:
                raise StaleContentHash("revision moved")
            revision = current["revision"] + 1
        self.stored[key] = {**kwargs, "revision": revision}
        self.writes.append(key)
        return dict(self.stored[key])


class _FakeImportBackend:
    def __init__(self, repo: _FakeImportRepo) -> None:
        self.pinakes_records = repo

    @property
    def capabilities(self) -> set[str]:
        return {PINAKES_RECORDS_CAPABILITY}

    def transactional(self):  # type: ignore[no-untyped-def]
        from contextlib import asynccontextmanager

        repo = self.pinakes_records

        @asynccontextmanager
        async def _tx():
            saved_stored = {k: dict(v) for k, v in repo.stored.items()}
            saved_writes = list(repo.writes)
            try:
                yield object()
            except BaseException:
                repo.stored.clear()
                repo.stored.update(saved_stored)
                repo.writes[:] = saved_writes
                raise

        return _tx()


def _run(coro):  # type: ignore[no-untyped-def]
    import asyncio

    return asyncio.run(coro)


def _envelope(pack) -> tuple[dict[str, Any], dict[str, str]]:
    return json.loads(pack.manifest_json), {f.path: f.content for f in pack.entries}


def _reseal(manifest: dict[str, Any], contents: dict[str, str]) -> dict[str, Any]:
    """Recompute entry hashes and the digest so edited entry text still verifies."""
    sealed = json.loads(json.dumps(manifest))
    for row in sealed["entries"]:
        row["sha256"] = ap.compute_entry_sha256(contents[row["path"]])
    sealed["pack_digest"] = ap.compute_pack_digest(sealed)
    return sealed


def _import(repo: _FakeImportRepo, manifest, contents, **kw):  # type: ignore[no-untyped-def]
    return _run(
        ap.import_envelope(_FakeImportBackend(repo), namespace=NS, user=USER, manifest=manifest, entries=contents, **kw)
    )


def test_import_derives_every_record_from_the_entries():
    pack = build([full("a"), full("b", body="Another body.")])
    manifest, contents = _envelope(pack)
    repo = _FakeImportRepo()
    result = _import(repo, manifest, contents)
    assert result.imported == 2 and result.conflict_skipped == 0 and result.refused == 0
    stored = repo.stored[f"{NS}/a"]
    assert stored["state"] == "compiled"
    assert stored["content_hash"] == hashlib.sha256(b"a").hexdigest()
    assert stored["subject"] == "Subject of a" and stored["gist"] == "One line gist."
    assert stored["body"] == "Body text." and sorted(stored["entities"]) == ["alpha", "zeta"]
    assert [c["claim_index"] for c in stored["claims"]] == [0, 1]
    assert stored["claims"][1]["quote"] == "line one\nline two" and stored["claims"][1]["source_span"] == [4, 9]
    assert [s["source_memory_id"] for s in stored["sources"]] == ["m1", "m2"]
    assert repo.stored[f"{NS}/b"]["body"] == "Another body."
    assert stored["permission"] is None


def test_import_has_no_way_to_supply_unrelated_records():
    pack = build([full("a")])
    manifest, contents = _envelope(pack)
    assert "records" not in inspect.signature(ap.import_envelope).parameters
    repo = _FakeImportRepo()
    with pytest.raises(TypeError):
        _import(repo, manifest, contents, records=[{"slug": "evil", "content_hash": "0" * 64}])
    assert repo.writes == []
    assert not hasattr(ap, "import_pack_records")


def test_round_trip_from_pack_bytes_reproduces_entry_bytes_and_hashes():
    escaping = "line one\n\n# heading\n- bullet\n1. item\n> quote <b>x</b> [l](u) back\\slash\n```\nfence\n```"
    first = build([full("a", body=escaping), full("b"), full("c", gist="Gist with # hash.")])
    manifest, contents = _envelope(first)
    repo = _FakeImportRepo()
    assert _import(repo, manifest, contents).imported == 3
    inputs = []
    for _, row in sorted(repo.stored.items()):
        header = {**row, "namespace": NS, "state": "compiled", "stale_at": None}
        inputs.append(PackRecordInput(header, row["claims"], row["sources"]))
    second = build(inputs)
    assert {f.path: f.content for f in second.entries} == contents
    assert [(e.slug, e.content_hash) for e in second.manifest.entries] == [
        (e.slug, e.content_hash) for e in first.manifest.entries
    ]


def test_import_unframes_a_framed_export():
    from mnemos.core.injection_defense import frame_untrusted

    pack = build([full("a")])
    manifest, contents = _envelope(pack)
    framed = {path: frame_untrusted(text) for path, text in contents.items()}
    sealed = _reseal(manifest, framed)
    repo = _FakeImportRepo()
    result = _import(repo, sealed, framed)
    assert result.imported == 1 and repo.stored[f"{NS}/a"]["body"] == "Body text."


def test_import_refuses_an_entry_that_is_not_what_the_exporter_writes():
    pack = build([full("a")])
    manifest, contents = _envelope(pack)
    path = pack.entries[0].path
    # An extra line in the claims block still verifies once the pack is resealed,
    # but no record reproduces those bytes.
    tampered = dict(contents)
    tampered[path] = contents[path].replace("- Sources: m1", "- Sources: m1\n- Injected: yes", 1)
    assert tampered[path] != contents[path]
    repo = _FakeImportRepo()
    with pytest.raises(ap.AgentPackArgumentError):
        _import(repo, _reseal(manifest, tampered), tampered)
    assert repo.writes == [] and repo.stored == {}


def test_import_refuses_an_entry_that_parses_but_does_not_reproduce():
    pack = build([full("a")])
    manifest, contents = _envelope(pack)
    path = pack.entries[0].path
    padded = dict(contents)
    padded[path] = contents[path].replace("One line gist.", "One line gist.   ", 1)
    assert padded[path] != contents[path]
    repo = _FakeImportRepo()
    with pytest.raises(ap.AgentPackArgumentError, match="not reproducible"):
        _import(repo, _reseal(manifest, padded), padded)
    assert repo.stored == {}


def test_import_refuses_a_verified_entry_that_does_not_parse():
    pack = build([full("a")])
    manifest, contents = _envelope(pack)
    path = pack.entries[0].path
    junk = dict(contents)
    junk[path] = "just some text\n"
    repo = _FakeImportRepo()
    with pytest.raises(ap.AgentPackArgumentError):
        _import(repo, _reseal(manifest, junk), junk)
    assert repo.stored == {}


def test_import_refuses_a_tampered_entry_with_nothing_written():
    pack = build([full("a"), full("b")])
    manifest, contents = _envelope(pack)
    contents[pack.entries[0].path] += "x"
    repo = _FakeImportRepo()
    result = _import(repo, manifest, contents)
    assert result.imported == 0 and result.refused == 2
    assert repo.writes == [] and repo.stored == {}
    assert all(o.reason and "hash_mismatch" in o.reason for _, o in result.outcomes)


def test_import_only_takes_tier_2_packs():
    pack = build([full("a")], tier=1)
    manifest, contents = _envelope(pack)
    repo = _FakeImportRepo()
    with pytest.raises(ap.AgentPackArgumentError, match="tier 2"):
        _import(repo, manifest, contents)
    assert repo.writes == []


def test_import_does_not_overwrite_a_stored_record_with_other_content():
    pack = build([full("a")])  # the pack names revision 3
    manifest, contents = _envelope(pack)
    repo = _FakeImportRepo()
    repo.seed(NS, "a", revision=5, content_hash="e" * 64)
    before = dict(repo.stored[f"{NS}/a"])
    result = _import(repo, manifest, contents)
    assert result.imported == 0 and result.conflict_skipped == 1
    assert result.for_slug("a").reason == ap.IMPORT_REASON_STORED_NOT_OLDER
    assert repo.stored[f"{NS}/a"] == before and repo.writes == []


def test_import_does_not_rebuild_a_record_with_a_stored_permission():
    pack = build([full("a")])  # revision 3
    manifest, contents = _envelope(pack)
    repo = _FakeImportRepo()
    private = {"scope": "private", "principals": ["u9"]}
    repo.seed(NS, "a", revision=2, content_hash="e" * 64, permission=private)
    before = dict(repo.stored[f"{NS}/a"])
    result = _import(repo, manifest, contents)
    assert result.imported == 0 and result.conflict_skipped == 1
    assert result.for_slug("a").reason == ap.IMPORT_REASON_STORED_RESTRICTED
    assert repo.stored[f"{NS}/a"] == before and repo.stored[f"{NS}/a"]["permission"] == private
    assert repo.writes == []


def test_import_does_not_rebuild_a_record_with_a_vaulted_source():
    pack = build([full("a")])
    manifest, contents = _envelope(pack)
    repo = _FakeImportRepo()
    repo.seed(
        NS,
        "a",
        revision=2,
        content_hash="e" * 64,
        sources=[{"source_memory_id": "m1", "vault_state": "vaulted"}],
    )
    result = _import(repo, manifest, contents)
    assert result.for_slug("a").reason == ap.IMPORT_REASON_STORED_RESTRICTED and repo.writes == []


def test_import_rebuilds_when_stored_permission_is_null_and_sources_are_open():
    pack = build([full("a")])
    manifest, contents = _envelope(pack)
    repo = _FakeImportRepo()
    repo.seed(NS, "a", revision=2, content_hash="e" * 64, sources=[{"source_memory_id": "m1", "vault_state": "open"}])
    assert _import(repo, manifest, contents).imported == 1


def test_import_equal_revision_with_other_content_is_not_overwritten():
    pack = build([full("a")])  # the pack names revision 3
    manifest, contents = _envelope(pack)
    repo = _FakeImportRepo()
    repo.seed(NS, "a", revision=3, content_hash="e" * 64)
    result = _import(repo, manifest, contents)
    assert result.for_slug("a").reason == ap.IMPORT_REASON_STORED_NOT_OLDER and repo.writes == []
    repo.seed(NS, "a", revision=2, content_hash="e" * 64)
    assert _import(repo, manifest, contents).imported == 1


def test_import_stores_no_hash_for_a_masked_source_hash_and_marks_sources_open():
    secret_shaped = hashlib.sha256(b"source").hexdigest()
    sources = make_sources()
    sources[0]["content_hash"] = secret_shaped
    claims = make_claims()
    claims[0]["quote_hash"] = hashlib.sha256(b"quote").hexdigest()
    claims[0]["source_hashes"] = {"m2": hashlib.sha256(b"m2").hexdigest(), "m1": "plain-h1"}
    pack = build([PackRecordInput(make_row("a"), claims, sources)])
    manifest, contents = _envelope(pack)
    entry = contents[pack.entries[0].path]
    assert "[REDACTED]" in entry and secret_shaped not in entry
    repo = _FakeImportRepo()
    assert _import(repo, manifest, contents).imported == 1
    stored = repo.stored[f"{NS}/a"]
    by_id = {src["source_memory_id"]: src for src in stored["sources"]}
    assert by_id["m2"]["content_hash"] is None and by_id["m1"]["content_hash"] == "sh1"
    assert all(src["vault_state"] == "open" for src in stored["sources"])
    claim = next(c for c in stored["claims"] if c["claim_index"] == 1)
    assert "quote_hash" not in claim and claim["source_hashes"] == {"m1": "plain-h1"}
    assert "[REDACTED]" not in repr(stored["sources"]) and "[REDACTED]" not in repr(stored["claims"])


def test_import_binds_the_content_hash_to_the_pack_digest():
    pack = build([full("a")])
    manifest, contents = _envelope(pack)
    forged = json.loads(json.dumps(manifest))
    forged["entries"][0]["content_hash"] = "f" * 64
    repo = _FakeImportRepo()
    result = _import(repo, forged, contents)
    assert result.imported == 0 and result.refused == 1 and repo.writes == []
    assert "digest_mismatch" in (result.for_slug("a").reason or "")
    # A malformed value is refused even when the pack is resealed.
    malformed = json.loads(json.dumps(manifest))
    malformed["entries"][0]["content_hash"] = "not-a-hash"
    malformed["pack_digest"] = ap.compute_pack_digest(malformed)
    result = _import(repo, malformed, contents)
    assert result.imported == 0 and repo.writes == []
    # The hash is a compiler value the entry text does not carry, so a pack that is
    # resealed with a different well-formed hash is a different pack, and the stored
    # hash is the one the pack names.
    resealed = _reseal(forged, contents)
    assert _import(repo, resealed, contents).imported == 1
    assert repo.stored[f"{NS}/a"]["content_hash"] == "f" * 64


def test_import_requires_the_entry_path_to_match_the_slug():
    pack = build([full("a"), full("b")])
    manifest, contents = _envelope(pack)
    other = json.loads(json.dumps(manifest))
    old_path = other["entries"][0]["path"]
    new_path = "entries/some-other-name.md"
    other["entries"][0]["path"] = new_path
    renamed = {(new_path if path == old_path else path): text for path, text in contents.items()}
    sealed = _reseal(other, renamed)
    assert ap.verify_pack(sealed, renamed).ok
    repo = _FakeImportRepo()
    with pytest.raises(ap.AgentPackArgumentError, match="slug maps to"):
        _import(repo, sealed, renamed)
    assert repo.writes == [] and repo.stored == {}


def test_parse_instant_is_a_real_check():
    assert ap._parse_instant("none") is None and ap._parse_instant("unknown") is None
    assert ap._parse_instant("2026-01-02T03:04:05Z").year == 2026
    with pytest.raises(ap.AgentPackArgumentError):
        ap._parse_instant("not an instant")


def test_import_leaves_an_unchanged_record_alone():
    pack = build([full("a")])
    manifest, contents = _envelope(pack)
    repo = _FakeImportRepo()
    repo.seed(NS, "a", revision=3, content_hash=hashlib.sha256(b"a").hexdigest())
    result = _import(repo, manifest, contents)
    assert result.conflict_skipped == 1 and result.for_slug("a").reason == ap.IMPORT_REASON_UNCHANGED
    assert repo.writes == []


def test_import_rebuilds_a_stored_record_only_when_the_pack_is_newer():
    pack = build([full("a")])  # revision 3
    manifest, contents = _envelope(pack)
    repo = _FakeImportRepo()
    repo.seed(NS, "a", revision=2, content_hash="e" * 64)
    result = _import(repo, manifest, contents)
    assert result.imported == 1 and repo.stored[f"{NS}/a"]["revision"] == 3
    assert repo.stored[f"{NS}/a"]["content_hash"] == hashlib.sha256(b"a").hexdigest()


def test_import_counts_a_write_time_fence_mismatch_as_a_conflict():
    pack = build([full("a")])
    manifest, contents = _envelope(pack)
    repo = _FakeImportRepo()
    repo.seed(NS, "a", revision=2, content_hash="e" * 64)

    real = repo.replace_record

    async def _moved(tx: Any, **kwargs: Any) -> Any:
        # A concurrent rebuild lands between the import's read and its write.
        repo.stored[f"{NS}/a"]["revision"] = 9
        return await real(tx, **kwargs)

    repo.replace_record = _moved  # type: ignore[method-assign]
    result = _import(repo, manifest, contents)
    assert result.conflict_skipped == 1 and result.for_slug("a").reason == ap.IMPORT_REASON_STALE
    assert repo.stored[f"{NS}/a"]["revision"] == 9 and repo.writes == []


def test_import_holds_entries_to_the_export_bounds(monkeypatch):
    pack = build([full("a")])
    manifest, contents = _envelope(pack)
    repo = _FakeImportRepo()
    huge = dict(contents)
    huge[pack.entries[0].path] = contents[pack.entries[0].path] + ("x" * (20 * 1024 * 1024))
    with pytest.raises(ap.AgentPackTooLargeError):
        _import(repo, manifest, huge)
    monkeypatch.setenv("MNEMOS_AGENT_PACK_MAX_ENTRY_BYTES", "1024")
    small = dict(contents)
    small[pack.entries[0].path] = contents[pack.entries[0].path] + ("y" * 2048)
    with pytest.raises(ap.AgentPackTooLargeError):
        _import(repo, manifest, small)
    monkeypatch.delenv("MNEMOS_AGENT_PACK_MAX_ENTRY_BYTES")
    two, two_contents = _envelope(build([full("a"), full("b")]))
    monkeypatch.setenv("MNEMOS_AGENT_PACK_MAX_RECORDS", "1")
    with pytest.raises(ap.AgentPackTooLargeError):
        _import(repo, two, two_contents)
    monkeypatch.delenv("MNEMOS_AGENT_PACK_MAX_RECORDS")
    monkeypatch.setenv("MNEMOS_AGENT_PACK_MAX_TOTAL_BYTES", "1024")
    with pytest.raises(ap.AgentPackTooLargeError):
        _import(repo, two, two_contents)
    assert repo.writes == [] and repo.stored == {}


def test_import_batch_failure_rolls_back_only_its_batch():
    pack = build([full("a"), full("b"), full("c")])
    manifest, contents = _envelope(pack)
    repo = _FakeImportRepo(fail={"c": ValueError("bad claim")})
    result = _import(repo, manifest, contents, batch_size=2)
    assert result.imported == 2 and result.refused == 1
    assert [name for name, _ in result.outcomes] == ["a", "b", "c"]
    refused = result.for_slug("c")
    assert refused.reason == "batch_rolled_back" and refused.detail == "ValueError"


def test_import_mid_batch_domain_failure_refuses_the_whole_batch(caplog):
    pack = build([full("a"), full("b")])
    manifest, contents = _envelope(pack)
    repo = _FakeImportRepo(fail={"b": ValueError("bad claim")})
    with caplog.at_level("WARNING", logger=ap.__name__):
        result = _import(repo, manifest, contents, batch_size=50)
    assert result.imported == 0 and result.refused == 2
    assert repo.writes == [] and repo.stored == {}
    assert all(o.detail == "ValueError" for _, o in result.outcomes)
    assert any("rolled back" in rec.getMessage() and "ValueError" in rec.getMessage() for rec in caplog.records)


def test_import_infrastructure_errors_propagate_and_roll_back(caplog):
    pack = build([full("a"), full("b")])
    manifest, contents = _envelope(pack)
    repo = _FakeImportRepo(fail={"b": ConnectionError("link down")})
    with caplog.at_level("ERROR", logger=ap.__name__):
        with pytest.raises(ConnectionError):
            _import(repo, manifest, contents, batch_size=50)
    assert repo.writes == [] and repo.stored == {}
    assert any("ConnectionError" in rec.getMessage() for rec in caplog.records)


def test_import_checks_every_record_before_the_first_write():
    repo = _FakeImportRepo()
    good = ap.ImportRecordInput(slug="a", content_hash="a" * 64)
    bad = {"slug": "ok/slug", "content_hash": "x"}
    with pytest.raises(ap.AgentPackArgumentError):
        _run(ap._write_import_records(_FakeImportBackend(repo), namespace=NS, user=USER, records=[good, bad]))
    assert repo.writes == []


def test_import_rejects_duplicate_slugs():
    record = ap.ImportRecordInput(slug="a", content_hash="a" * 64)
    with pytest.raises(ap.AgentPackArgumentError, match="unique"):
        ap.check_import_records([record, record])


def test_import_write_fence_allows_only_the_caller_namespace():
    pack = build([full("a")])
    manifest, contents = _envelope(pack)
    repo = _FakeImportRepo()
    with pytest.raises(ap.AgentPackScopeError):
        _run(
            ap.import_envelope(
                _FakeImportBackend(repo), namespace="other", user=USER, manifest=manifest, entries=contents
            )
        )
    assert repo.writes == []
    root = user(role="root", user_id="admin", namespace="root-home")
    result = _run(
        ap.import_envelope(_FakeImportBackend(repo), namespace="other", user=root, manifest=manifest, entries=contents)
    )
    assert result.imported == 1 and "other/a" in repo.stored
    with pytest.raises(ap.AgentPackScopeError):
        _run(
            ap.import_envelope(
                _FakeImportBackend(repo), namespace="other", user=None, manifest=manifest, entries=contents
            )
        )


def test_import_batch_size_is_bounded():
    with pytest.raises(ap.AgentPackArgumentError):
        ap.import_batch_size(0)
    assert ap.import_batch_size() == ap.IMPORT_BATCH_SIZE
    assert ap.import_batch_size(3) == 3


def test_import_outcome_codes_are_stable():
    assert ap.IMPORT_OUTCOME_CONFLICT_SKIPPED == "conflict_skipped"
    assert "conflict_skipped" in ap.IMPORT_OUTCOMES
    assert ap.IMPORT_STATE == "compiled"
