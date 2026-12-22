"""Provider token prefixes are classified and masked, also mid-sentence."""

from __future__ import annotations

import pytest

from mnemos.core.secret_detection import PREFILTER_SAMPLES, SecretClass, classify

FAMILIES = ("buildkite", "cloudflare", "nvidia_api", "groq", "docker_pat", "pypi", "huggingface", "npm")


@pytest.mark.parametrize("family", FAMILIES)
def test_provider_token_in_prose_is_masked(family: str) -> None:
    token = PREFILTER_SAMPLES[family]
    text = f"Stored the value `{token}` in the key file."
    result = classify(text)
    assert result.cls is not SecretClass.CLEAN
    start = text.index(token)
    assert any(a <= start and b >= start + len(token) for a, b in result.spans)


@pytest.mark.parametrize("text", ["see hf_hub_download in the docs", "run npm_config_cache=1", "the gsk_ prefix"])
def test_identifiers_sharing_a_prefix_stay_clean(text: str) -> None:
    assert classify(text).cls is SecretClass.CLEAN
