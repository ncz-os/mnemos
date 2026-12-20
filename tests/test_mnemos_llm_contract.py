"""Contract tests for the add-on public API in ``mnemos/llm.py``.

``mnemos/llm.py`` is the ledger-recording call wrapper the add-on packages
(GRAEAE, KNEMON, PANTHEON, STIPHOS) use to route a task through PANTHEON
triage and GRAEAE and record usage. Its ``call`` outcome vocabulary and
signature are part of that public surface: they are pinned here so a change
to either is a deliberate, reviewed act rather than a silent break.

Add-on edge cases (the outcome recorded for each routing result) live in
``tests/test_llm_call_contract.py``; this file pins the vocabulary itself
and the shape of the call entry point.
"""

from __future__ import annotations

import ast
import inspect
from pathlib import Path

from mnemos import llm

_LLM_PATH = Path(llm.__file__)


def _module_tree() -> ast.Module:
    return ast.parse(_LLM_PATH.read_text(encoding="utf-8"))


def _outcome_assignments(tree: ast.Module) -> list[ast.Assign]:
    """Return every ``outcome = ...`` assignment in ``mnemos/llm.py``."""
    return [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.Assign)
        and any(isinstance(target, ast.Name) and target.id == "outcome" for target in node.targets)
    ]


def _outcome_strings(assignments: list[ast.Assign]) -> set[str]:
    """Collect the strings an ``outcome`` assignment can hold.

    Only the value side of each assignment is considered: a conditional like
    ``"ok" if result.get("status") == "success" else "err"`` contributes
    ``{"ok", "err"}``, not the strings it compares against.
    """
    strings: set[str] = set()

    def _collect(expr: ast.expr) -> None:
        if isinstance(expr, ast.Constant) and isinstance(expr.value, str):
            strings.add(expr.value)
        elif isinstance(expr, ast.IfExp):
            _collect(expr.body)
            _collect(expr.orelse)

    for assignment in assignments:
        _collect(assignment.value)
    return strings


def test_call_outcome_vocabulary_is_exactly_ok_timeout_err() -> None:
    """The only strings recorded in ``outcome`` are ``ok``, ``timeout`` and ``err``."""
    assignments = _outcome_assignments(_module_tree())
    assert assignments, "mnemos/llm.py must assign an outcome before recording usage"

    recorded: set[str] = set()
    for assignment in assignments:
        recorded |= _outcome_strings([assignment])

    assert recorded == {"ok", "timeout", "err"}


def test_call_outcome_defaults_to_err() -> None:
    """The pre-assigned outcome -- the value the ``try`` block starts from -- is ``err``."""
    tree = _module_tree()
    # The first plain-constant ``outcome`` assignment (the value before the
    # try block) is the conservative default. Later constant assignments are
    # the TimeoutError arm, which is pinned by the vocabulary test below.
    defaults = [
        assignment.value.value
        for assignment in _outcome_assignments(tree)
        if isinstance(assignment.value, ast.Constant)
    ]
    assert defaults[0] == "err"


def test_call_is_async_and_takes_task_or_dict() -> None:
    """``call(task)`` accepts a ``Task`` or a plain dict and is awaited."""
    assert inspect.iscoroutinefunction(llm.call)

    parameters = list(inspect.signature(llm.call).parameters.values())
    assert [parameter.name for parameter in parameters] == ["task"]
    annotation = str(parameters[0].annotation)
    assert "Task" in annotation
    assert "dict" in annotation


def test_call_only_parameter_is_required() -> None:
    """``call`` takes no optional or keyword-only extras beyond ``task``."""
    parameter = next(iter(inspect.signature(llm.call).parameters.values()))
    assert parameter.default is inspect.Parameter.empty
    assert parameter.kind is inspect.Parameter.POSITIONAL_OR_KEYWORD


def test_task_accepts_the_documented_request_fields() -> None:
    """``Task`` exposes the fields add-ons set when calling ``call``."""
    fields = set(llm.Task.model_fields)
    assert {
        "prompt",
        "messages",
        "task_kind",
        "priority",
        "ctx_size",
        "quality_need",
        "caller_subsystem",
        "tier",
        "timeout",
        "generation_params",
        "request_params",
    } <= fields


def test_public_exports_are_task_and_call() -> None:
    """``mnemos.llm`` exports exactly ``Task`` and ``call``."""
    assert sorted(llm.__all__) == ["Task", "call"]
