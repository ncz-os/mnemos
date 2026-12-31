"""A model setting establishes the producer only for the backend it configures."""

from __future__ import annotations

import pytest

from mnemos.core import config


@pytest.fixture
def only_gguf_path(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config, "embed_model_choice_env", lambda: "")
    monkeypatch.setattr(config, "embed_space_model_env", lambda: "")
    monkeypatch.setattr(config, "_stated_model_path", lambda: "/models/nomic-embed-text-v1.5.Q8_0.gguf")
    monkeypatch.setattr(config, "embed_uses_http", lambda: False)
    monkeypatch.setattr(config, "embed_backend_env", lambda: "auto")
    monkeypatch.delenv("MNEMOS_EMBED_OV_MODEL_ID", raising=False)
    monkeypatch.delenv("MNEMOS_EMBED_CIX_MODEL_PATH", raising=False)


@pytest.mark.parametrize(("backend", "stated"), [("llamacpp", True), ("openvino", False), ("cix-npu", False)])
def test_gguf_path_names_only_the_llamacpp_producer(
    only_gguf_path: None, monkeypatch: pytest.MonkeyPatch, backend: str, stated: bool
) -> None:
    monkeypatch.setattr(config, "embed_backend_selected", lambda requested=None: (backend, "test"))
    assert config.embed_producer_stated() is stated
    assert config.embed_historical_producer_known(768) is (backend == "llamacpp")
