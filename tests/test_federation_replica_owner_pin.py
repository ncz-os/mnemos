"""Documented pin: federation replica owner literal (moved out of the SSE suite).

Standalone source-reading check, deliberately NOT part of the MCP NATS SSE
bridge suite (``tests/test_mcp_nats_sse.py``) because it is unrelated to the
bridge and brittle: it asserts against the source tree of the persistence
backends and therefore fails on any installed/wheel layout without sources,
and it will fail on purpose if someone fixes the bug it documents.

The documented behaviour
-------------------------
A federated-memory INSERT stamps the row's ``owner_id`` with the hardcoded
literal ``'federation'`` in every backend that carries its own INSERT.
Consequence: a real account whose user id is exactly ``'federation'`` would
own (or appear to own) every replica.

Why it is pinned and not fixed
------------------------------
The blast radius is outside the SSE bridge. In Postgres the replicated row is
also stamped ``federation_source``, which makes it readable by EVERY caller
via the federation disjunct of ``read_visibility_predicate`` -- so widening a
replica to one more owner changes nothing in an RLS-carrying deployment, while
changing the owner literal would touch six backends, the RLS predicate and
every federation test. Keep this file; update or delete it only as a
deliberate, documented change when the literal is actually replaced.
"""

import re
from pathlib import Path


def test_pin_federation_replica_owner_literal():
    """Every backend with its own federated INSERT carries the literal owner."""
    root = Path(__file__).resolve().parent.parent / "mnemos" / "persistence"
    pattern = re.compile(r"owner_id[\s\S]{0,400}?'federation'")
    backends = ["postgres.py", "sqlite.py", "mysql.py", "oracle.py", "db2.py"]
    literal_owners = []
    for name in backends:
        source = (root / name).read_text(encoding="utf-8")
        if "'federation'" in source and "federation_source" in source:
            if pattern.search(source):
                literal_owners.append(name)
    # The shipped behaviour: the federated-memory INSERT pins the owner.
    # Every backend with its own federated INSERT must carry the literal;
    # mariadb.py is exempt by construction (subclasses MysqlBackend and
    # inherits its INSERT, so it carries no literal of its own).
    assert sorted(literal_owners) == sorted(backends), f"missing literal in: {set(backends) - set(literal_owners)}"
