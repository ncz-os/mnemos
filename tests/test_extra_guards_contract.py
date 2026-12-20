"""Contract tests for the add-on gating public API in ``mnemos/api/extra_guards.py``.

``mnemos/api/extra_guards.py`` is the add-on gating seam: add-on routers attach
``require_extra("<extra>")`` so an absent extra returns HTTP 503 with the
standard missing-extra detail. These tests pin the public names of that module
so a rename or removal is a deliberate, reviewed act. The routing edge cases
(503 payloads, label handling) are covered by
``tests/test_extra_guards_characterisation_20261107.py``.
"""

from __future__ import annotations

import inspect

import pytest
from fastapi.params import Depends as DependsParameter

from mnemos.api import extra_guards


def test_module_exposes_only_require_extra() -> None:
    """The public callable surface of ``extra_guards`` is ``require_extra``."""
    public_functions = {
        name
        for name, value in vars(extra_guards).items()
        if not name.startswith("_") and inspect.isfunction(value) and value.__module__ == extra_guards.__name__
    }
    assert public_functions == {"require_extra"}


def test_require_extra_signature_is_name_and_keyword_label() -> None:
    """``require_extra(name, *, label=None)`` keeps its parameter shape."""
    parameters = list(inspect.signature(extra_guards.require_extra).parameters.values())
    assert [parameter.name for parameter in parameters] == ["name", "label"]

    name, label = parameters
    assert name.kind is inspect.Parameter.POSITIONAL_OR_KEYWORD
    assert name.default is inspect.Parameter.empty
    assert label.kind is inspect.Parameter.KEYWORD_ONLY
    assert label.default is None


def test_require_extra_returns_a_depends_object() -> None:
    """The factory returns a ``fastapi.Depends`` parameter, not a bare callable."""
    dependency = extra_guards.require_extra("knemon")
    assert isinstance(dependency, DependsParameter)
    assert callable(dependency.dependency)


def test_module_exposes_no_public_classes_or_constants() -> None:
    """``extra_guards`` grows no other public names without this pin changing."""
    public_names = {
        name
        for name, value in vars(extra_guards).items()
        if not name.startswith("_")
        and (inspect.isclass(value) or inspect.isfunction(value))
        and getattr(value, "__module__", None) == extra_guards.__name__
    }
    assert public_names == {"require_extra"}


def test_require_extra_missing_extra_is_http_503(monkeypatch: pytest.MonkeyPatch) -> None:
    """Smoke-check the gating contract: absent extra raises HTTP 503."""
    from fastapi import HTTPException

    monkeypatch.setattr(extra_guards, "is_extra_installed", lambda name: False)
    dependency = extra_guards.require_extra("knemon")
    with pytest.raises(HTTPException) as excinfo:
        dependency.dependency()
    assert excinfo.value.status_code == 503
    assert isinstance(excinfo.value.detail, dict)
