from __future__ import annotations

from copy import deepcopy
from types import MappingProxyType

import pytest

from mnemos.api.openapi_compat import (
    GPT_ACTIONS_DESCRIPTION_LIMIT,
    GPT_ACTIONS_PARAMETER_DESCRIPTION_LIMIT,
    truncate_for_gpt_actions,
)


def test_documented_limits():
    assert GPT_ACTIONS_DESCRIPTION_LIMIT == 300
    assert GPT_ACTIONS_PARAMETER_DESCRIPTION_LIMIT == 700


@pytest.mark.parametrize("method", ["get", "put", "post", "delete", "options", "head", "patch", "trace", "GET"])
def test_truncates_each_operation_method(method):
    long_operation = "é" * (GPT_ACTIONS_DESCRIPTION_LIMIT + 1)
    long_parameter = "界" * (GPT_ACTIONS_PARAMETER_DESCRIPTION_LIMIT + 1)
    spec = {
        "paths": {
            "/items": {
                method: {
                    "summary": long_operation,
                    "description": long_operation,
                    "parameters": [{"name": "q", "description": long_parameter}],
                    "requestBody": {"description": long_parameter},
                }
            }
        },
        "tags": [{"name": "items", "description": long_operation}],
    }
    original = deepcopy(spec)

    result = truncate_for_gpt_actions(spec)
    operation = result["paths"]["/items"][method]

    assert operation["summary"] == "é" * (GPT_ACTIONS_DESCRIPTION_LIMIT - 1) + "…"
    assert operation["description"] == "é" * (GPT_ACTIONS_DESCRIPTION_LIMIT - 1) + "…"
    assert operation["parameters"][0]["description"] == "界" * (GPT_ACTIONS_PARAMETER_DESCRIPTION_LIMIT - 1) + "…"
    assert operation["requestBody"]["description"] == "界" * (GPT_ACTIONS_PARAMETER_DESCRIPTION_LIMIT - 1) + "…"
    assert result["tags"][0]["description"] == "é" * (GPT_ACTIONS_DESCRIPTION_LIMIT - 1) + "…"
    assert spec == original


@pytest.mark.parametrize("difference", [-1, 0, 1])
def test_length_boundaries(difference):
    operation_text = "a" * (GPT_ACTIONS_DESCRIPTION_LIMIT + difference)
    parameter_text = "b" * (GPT_ACTIONS_PARAMETER_DESCRIPTION_LIMIT + difference)
    spec = {
        "paths": {
            "/": {
                "get": {
                    "summary": operation_text,
                    "description": operation_text,
                    "parameters": [{"description": parameter_text}],
                    "requestBody": {"description": parameter_text},
                }
            }
        },
        "tags": [{"description": operation_text}],
    }

    result = truncate_for_gpt_actions(spec)
    operation = result["paths"]["/"]["get"]
    expected_operation = operation_text if difference <= 0 else operation_text[:299] + "…"
    expected_parameter = parameter_text if difference <= 0 else parameter_text[:699] + "…"
    assert operation["summary"] == operation["description"] == expected_operation
    assert operation["parameters"][0]["description"] == expected_parameter
    assert operation["requestBody"]["description"] == expected_parameter
    assert result["tags"][0]["description"] == expected_operation


def test_only_targeted_fields_are_changed_and_result_is_deep_copied():
    long_text = "x" * 800
    spec = {
        "description": long_text,
        "paths": {
            "/items": {
                "parameters": [{"description": long_text}],
                "$ref": long_text,
                "custom": {"description": long_text},
                "get": {
                    "summary": long_text,
                    "parameters": [{"description": long_text, "schema": {"description": long_text}}],
                    "requestBody": {"description": long_text, "content": {"description": long_text}},
                    "responses": {"200": {"description": long_text}},
                },
            }
        },
        "components": {"schemas": {"Item": {"description": long_text}}},
    }
    original = deepcopy(spec)

    result = truncate_for_gpt_actions(MappingProxyType(spec))
    path = result["paths"]["/items"]
    operation = path["get"]
    assert result["description"] == long_text
    assert path["parameters"][0]["description"] == path["$ref"] == path["custom"]["description"] == long_text
    assert operation["parameters"][0]["schema"]["description"] == long_text
    assert operation["requestBody"]["content"]["description"] == long_text
    assert operation["responses"]["200"]["description"] == long_text
    assert result["components"]["schemas"]["Item"]["description"] == long_text
    assert spec == original
    result["components"]["schemas"]["Item"]["description"] = "changed"
    assert spec == original


def test_malformed_optional_fields_are_preserved():
    spec = {
        "paths": {
            "/bad": None,
            "/items": {
                "get": None,
                "post": {
                    "summary": 123,
                    "description": None,
                    "parameters": [None, "bad", {}, {"description": 42}],
                    "requestBody": [],
                },
                "put": {"parameters": {}, "requestBody": {"description": ["bad"]}},
            },
        },
        "tags": [None, "bad", {}, {"description": False}],
    }
    assert truncate_for_gpt_actions(spec) == spec


@pytest.mark.parametrize("value", [None, [], "bad", 42])
def test_non_mapping_paths_and_non_list_tags_are_preserved(value):
    spec = {"paths": value, "tags": value}
    assert truncate_for_gpt_actions(spec) == spec


def test_invalid_spec_raises_type_error():
    with pytest.raises(TypeError):
        truncate_for_gpt_actions(None)


def test_empty_spec_and_repeated_conversion():
    assert truncate_for_gpt_actions({}) == {}
    spec = {"paths": {"/": {"get": {"description": "x" * 301}}}}
    result = truncate_for_gpt_actions(spec)
    assert truncate_for_gpt_actions(result) == result
