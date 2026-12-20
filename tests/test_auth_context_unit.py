from dataclasses import asdict, replace

import pytest

from mnemos.core.auth_context import UserContext


def test_required_fields_and_optional_defaults():
    context = UserContext("user-1", ["group-1", "group-2"], "reader", "space-1", True)

    assert asdict(context) == {
        "user_id": "user-1",
        "group_ids": ["group-1", "group-2"],
        "role": "reader",
        "namespace": "space-1",
        "authenticated": True,
        "session_id": None,
        "api_key_id": None,
        "agent_id": None,
        "agent_scopes": None,
    }


def test_optional_ids_and_mutable_fields():
    groups = []
    context = UserContext(
        user_id="",
        group_ids=groups,
        role="",
        namespace="",
        authenticated=False,
        session_id="session-1",
        api_key_id="key-1",
    )

    assert context.session_id == "session-1"
    assert context.api_key_id == "key-1"
    assert context.authenticated is False
    assert context.group_ids is groups
    groups.append("group-1")
    context.role = "reader"
    assert context.group_ids == ["group-1"]
    assert context.role == "reader"


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("user_id", "other"),
        ("group_ids", ["other"]),
        ("role", "other"),
        ("namespace", "other"),
        ("authenticated", False),
        ("session_id", "session-1"),
        ("api_key_id", "key-1"),
    ],
)
def test_equality_compares_each_field(field, value):
    context = UserContext("user-1", ["group-1"], "reader", "space-1", True)

    assert context == replace(context, group_ids=["group-1"])
    assert context != replace(context, **{field: value})
    assert context != object()


@pytest.mark.parametrize("field", ["user_id", "group_ids", "role", "namespace", "authenticated"])
def test_missing_required_field_raises(field):
    values = {
        "user_id": "user-1",
        "group_ids": [],
        "role": "reader",
        "namespace": "space-1",
        "authenticated": True,
    }
    del values[field]

    with pytest.raises(TypeError, match=field):
        UserContext(**values)


def test_unexpected_field_raises():
    with pytest.raises(TypeError, match="unexpected keyword argument"):
        UserContext("user-1", [], "reader", "space-1", True, unknown=True)
