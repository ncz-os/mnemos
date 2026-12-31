import pytest

from mnemos.core.embedding_identity import _versioned_form


@pytest.mark.parametrize("answer", ["encoder-v768", "encoder_v768", "encoder-version-768"])
@pytest.mark.parametrize("configured", ["encoder-768", "encoder_768"])
def test_repeated_width_is_not_a_version(answer, configured):
    assert not _versioned_form(answer, configured)


def test_real_version_still_matches():
    assert _versioned_form("encoder-v2", "encoder-768")
    assert _versioned_form("encoder-v2-768", "encoder-768")
