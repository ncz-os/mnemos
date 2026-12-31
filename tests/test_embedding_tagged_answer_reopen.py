"""A store recorded under an endpoint's tagged answer opens again under the configured name."""

from __future__ import annotations

import pytest

from mnemos.core.embedding_identity import (
    ProducerCheck,
    known_width,
    may_share_space,
    names_other_space,
    producer_can_serve,
    space_satisfies,
    vector_space,
)


@pytest.mark.parametrize("store_space", [None, "search"])
def test_workers_require_a_known_answer_to_match_the_configured_model(store_space):
    for answer in ("bge-m3", "gte-large", "gpustack/bge-m3-GGUF:Q8_0"):
        worker = ProducerCheck("search", store_space=store_space, width=1024)
        with pytest.raises(ValueError, match="answers with model"):
            worker.check(answer)
        assert not worker.settled
        assert worker.check("search").model == "search"


@pytest.mark.parametrize("separator", ["-", "_"])
@pytest.mark.parametrize("version", ["-v2", "_v2", "-version-2", "-2"])
def test_custom_version_before_a_width_is_compared_and_kept(separator, version):
    answer = f"encoder{version}{separator}768"
    assert known_width(answer) == 768
    worker = ProducerCheck("encoder-v2", width=768, pinned_space="encoder-v2")
    identity = worker.check(answer)
    assert identity.model == "encoder-v2"
    worker.settle(answer, identity, 768)
    other = f"encoder-v3{separator}768"
    for check in (worker, ProducerCheck("encoder-v2", width=768), ProducerCheck(answer, width=768)):
        with pytest.raises(ValueError):
            check.check(other)
    with pytest.raises(ValueError, match="dimensions"):
        worker.check(f"encoder-v2{separator}1024")
    assert names_other_space(answer, "search")
    assert ProducerCheck("encoder", width=768).check(answer).model == answer


@pytest.mark.parametrize("model", ["bge-m3", "encoder-v2", "team/encoder"])
def test_a_configured_tag_requires_the_tag_on_the_claim(monkeypatch, model):
    from mnemos.core import config, lifecycle
    from mnemos.persistence.stored_width import StoredVectors

    tagged = f"{model}:v2"
    assert producer_can_serve(model, tagged)
    assert not producer_can_serve(tagged, model)
    monkeypatch.setenv("MNEMOS_EMBED_BACKEND", "http")
    monkeypatch.setenv("MNEMOS_EMBED_HTTP_MODEL", tagged)
    monkeypatch.delenv("MNEMOS_EMBED_SPACE_MODEL", raising=False)
    for stored in (StoredVectors(width=1024, claim=model), StoredVectors(width=1024, populated=True, spaces=(model,))):
        with pytest.raises(RuntimeError, match="reembed"):
            lifecycle._space_of_store(stored, 1024, maintenance=False)
        with pytest.raises(RuntimeError, match="reembed"):
            lifecycle._refuse_contradiction(stored, 1024, model, tagged)
    monkeypatch.setenv("MNEMOS_EMBED_SPACE_MODEL", model)
    assert config.embed_model_choice_error()


def test_configured_name_reopens_the_store_its_first_answer_recorded() -> None:
    recorded = vector_space(ProducerCheck("encoder").check("encoder:v2").model)
    assert recorded is not None and not names_other_space("encoder:v2", "encoder")
    assert may_share_space("encoder", recorded)
    assert ProducerCheck("encoder", store_space=recorded).check("encoder:v2")


def test_another_tag_is_still_another_space() -> None:
    assert not may_share_space("encoder:v1", "encoder:v2")
    assert not may_share_space("acme/encoder", "other/encoder:v2")
    with pytest.raises(ValueError):
        ProducerCheck("encoder", store_space="encoder:v2").check("encoder:v3")


@pytest.mark.parametrize("configured", ["bge-m3", "BAAI/bge-m3", "bge-m3:latest"])
def test_endpoint_reopens_with_its_recorded_tag(monkeypatch, configured):
    from mnemos.core import lifecycle
    from mnemos.persistence.stored_width import StoredVectors

    recorded = vector_space(ProducerCheck(configured).check("bge-m3:v2").model)
    assert recorded == "bge-m3:v2"
    monkeypatch.setenv("MNEMOS_EMBED_BACKEND", "http")
    monkeypatch.setenv("MNEMOS_EMBED_HTTP_MODEL", configured)
    stored = StoredVectors(width=1024, populated=True, claim=recorded)
    space = lifecycle._space_of_store(stored, 1024, maintenance=False)
    assert space == recorded
    reopened = ProducerCheck(configured, store_space=space)
    assert vector_space(reopened.check("bge-m3:v2").model) == space
    for other in ("bge-m3", "bge-m3:v1", "another/bge-m3:v2", None):
        with pytest.raises(ValueError):
            reopened.check(other)


@pytest.mark.parametrize("tag", ["blue", "green"])
def test_version_alias_keeps_the_answer_tag_or_obeys_an_exact_pin(tag):
    answer = f"encoder:{tag}"
    assert ProducerCheck("encoder-v2").check(answer).model == f"encoder-v2:{tag}"
    with pytest.raises(ValueError):
        ProducerCheck("encoder-v2", pinned_space="encoder-v2").check(answer)
    with pytest.raises(ValueError):
        ProducerCheck("encoder-v2:red").check(answer)


def test_a_tagged_pin_keeps_the_tag_separate_from_the_model_version():
    assert producer_can_serve("team/encoder", "encoder-v2:blue", exact=False)
    assert not producer_can_serve("team/encoder", "encoder-v2:blue")
    assert space_satisfies("encoder-v2:blue", "encoder:blue")
    assert not space_satisfies("encoder:blue-v2", "encoder:blue")
    assert not space_satisfies("other/bge-m3:blue", "bge-m3:blue")
    assert space_satisfies("registry:5000/team/encoder-v2:blue", "registry:5000/team/encoder:blue")


def test_a_custom_gguf_answer_keeps_its_publisher():
    answer = "team-b/encoder_v2-GGUF:Q8_0"
    with pytest.raises(ValueError):
        ProducerCheck("team-a/encoder-v2").check(answer)
    assert ProducerCheck("encoder-v2").check(answer).model == "team-b/encoder-v2"


@pytest.mark.parametrize("answer", ["other:blue", "other@2", "team/other", "other_v2", "encoder@red"])
def test_a_versioned_alias_requires_compatible_details(answer):
    with pytest.raises(ValueError):
        ProducerCheck("encoder-v2@blue").check(answer)


@pytest.mark.parametrize("suffix", ["_v2", ".v2", "-version-2", "-2", "_2"])
def test_version_spellings_preserve_the_publisher(suffix):
    for configured, answer in (("encoder-v2", f"encoder{suffix}"), (f"encoder{suffix}", "encoder-v2")):
        with pytest.raises(ValueError):
            ProducerCheck(f"team-a/{configured}").check(f"team-b/{answer}")
        assert ProducerCheck(configured).check(f"team-b/{answer}").model == f"team-b/{configured}"
        with pytest.raises(ValueError):
            ProducerCheck(configured).check("encoder_v3")


@pytest.mark.parametrize(
    ("configured", "answer"),
    [("encoder", "team/encoder-v2:blue@stable"), ("encoder-v2", "team/encoder:blue@stable")],
)
def test_version_alias_refinement_in_both_directions(configured, answer):
    model = ProducerCheck(configured).check(answer).model
    assert model == "team/encoder-v2:blue@stable"
    assert ProducerCheck(configured, store_space=model).check(answer).model == model
