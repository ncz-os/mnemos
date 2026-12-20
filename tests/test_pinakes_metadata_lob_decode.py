"""The PINAKES metadata/document decoders refuse a LOB they cannot materialize.

Every engine can hand a stored column back as a LOB object instead of plain
text: an Oracle/Db2 CLOB, a streamed MySQL/MariaDB ``LONGTEXT``. The sync
driver's ``read()`` returns the text directly; the async driver's ``read()``
returns a coroutine that a synchronous decoder cannot await (``asyncio.run()``
fails outright when an event loop is already running — the common case in
async database code and test suites).

The contract these tests pin, across the three decode helpers the shipped
read paths use (``pinakes_review._decode_source_metadata``,
``pinakes_records._decode_document``, ``pinakes.lifecycle.
_decode_source_metadata``):

* a synchronous LOB is materialized through ``read()`` and decoded;
* a ``read()`` that raises, or an async ``read()`` returning a coroutine, is
  UNDECODABLE (``None``) — never a crash, never a raw blob;
* the refusal closes a real coroutine so the interpreter never warns
  "coroutine ... was never awaited", and a custom awaitable without
  ``close()`` — or a ``close()`` that raises — must not turn the refusal into
  a second error;
* a ``read()`` that returns another LOB-like value is refused, not chased;
* the already-decoded shapes (mapping, text, bytes, NULL) keep their existing
  behaviour unchanged.

There is no Oracle driver in this tree, so the fakes below model the two
documented ``read()`` shapes plus the pathological awaitables.
"""

from __future__ import annotations

import warnings

import pytest

from mnemos.domain.pinakes.lifecycle import _decode_source_metadata as _lifecycle_decode
from mnemos.persistence.pinakes_records import _decode_document
from mnemos.persistence.pinakes_review import _decode_source_metadata


class _SyncLob:
    """Sync driver LOB: ``read()`` returns the text directly."""

    def __init__(self, content):
        self._content = content

    def read(self):
        return self._content


class _RaisingLob:
    def read(self):
        raise RuntimeError("LOB read failed")


class _AsyncLob:
    """Async driver LOB: ``read()`` is a coroutine."""

    def __init__(self, content):
        self._content = content

    async def read(self):
        return self._content


class _CustomAwaitable:
    """An awaitable that is not a coroutine: no ``close()`` at all."""

    def __await__(self):
        yield
        return '{"key": "value"}'


class _CustomAwaitableLob:
    def read(self):
        return _CustomAwaitable()


class _RaisingCloseAwaitable:
    """An awaitable whose ``close()`` raises."""

    def __await__(self):
        yield
        return '{"key": "value"}'

    def close(self):
        raise RuntimeError("close failed")


class _RaisingCloseLob:
    def read(self):
        return _RaisingCloseAwaitable()


class _DoubleLob:
    """A pathological ``read()`` that returns another LOB-like value."""

    def read(self):
        return _SyncLob("{}")


#: The three decode helpers, keyed by the name the tests report.
HELPERS = {
    "pinakes_review": _decode_source_metadata,
    "pinakes_records": _decode_document,
    "pinakes_lifecycle": _lifecycle_decode,
}

HELPER_IDS = sorted(HELPERS)


def _lob_decode(name: str):
    helper = HELPERS[name]
    # ``_decode_document`` returns any plain value (it decodes documents, not
    # only mappings); the metadata helpers narrow to a mapping. The assertions
    # below only ever check mappings and ``None``, so one table serves both.
    return helper


@pytest.mark.parametrize("helper_name", HELPER_IDS)
def test_a_sync_lob_is_materialized_and_decoded(helper_name):
    decode = _lob_decode(helper_name)
    assert decode(_SyncLob('{"key": "value"}')) == {"key": "value"}


@pytest.mark.parametrize("helper_name", HELPER_IDS)
def test_a_sync_lob_returning_bytes_is_decoded(helper_name):
    decode = _lob_decode(helper_name)
    assert decode(_SyncLob(b'{"key": "value"}')) == {"key": "value"}


@pytest.mark.parametrize("helper_name", HELPER_IDS)
def test_a_lob_whose_read_raises_is_undecodable(helper_name):
    decode = _lob_decode(helper_name)
    assert decode(_RaisingLob()) is None


@pytest.mark.parametrize("helper_name", HELPER_IDS)
def test_an_async_lob_is_refused_without_leaking_a_coroutine(helper_name):
    decode = _lob_decode(helper_name)
    # A refused coroutine that is never awaited or closed makes the
    # interpreter emit a RuntimeWarning; the test turns that warning into an
    # error, so a regression that drops the close() fails here.
    with warnings.catch_warnings():
        warnings.simplefilter("error", RuntimeWarning)
        assert decode(_AsyncLob('{"key": "value"}')) is None


@pytest.mark.parametrize("helper_name", HELPER_IDS)
def test_a_custom_awaitable_without_close_is_refused(helper_name):
    decode = _lob_decode(helper_name)
    # The refusal path must not assume a close(): an AttributeError leaking
    # out would break the helpers' never-raises contract.
    assert decode(_CustomAwaitableLob()) is None


@pytest.mark.parametrize("helper_name", HELPER_IDS)
def test_a_raiseing_close_is_refused_not_a_second_error(helper_name):
    decode = _lob_decode(helper_name)
    assert decode(_RaisingCloseLob()) is None


@pytest.mark.parametrize("helper_name", HELPER_IDS)
def test_a_double_read_lob_is_refused_not_chased(helper_name):
    decode = _lob_decode(helper_name)
    assert decode(_DoubleLob()) is None


@pytest.mark.parametrize("helper_name", HELPER_IDS)
def test_the_decoded_shapes_keep_their_existing_behaviour(helper_name):
    decode = _lob_decode(helper_name)
    # NULL, an already-decoded mapping, text and bytes all decode as before.
    assert decode(None) is None
    assert decode({"key": "value"}) == {"key": "value"}
    assert decode('{"key": "value"}') == {"key": "value"}
    assert decode(b'{"key": "value"}') == {"key": "value"}
    # Text that is not a JSON object stays absent: the trust gate reads the
    # page as untrusted rather than on a half-read record.
    assert decode("not json") is None


def test_the_review_and_lifecycle_metadata_decoders_agree_on_a_lob():
    # The same LOB shapes must settle the same way through both metadata
    # decode paths (the review adapter's row materializer and the lifecycle
    # domain's row reader), or one read path would trust a page the other
    # refuses.
    assert _decode_source_metadata(_SyncLob('{"tier": "internal"}')) == {"tier": "internal"}
    assert _lifecycle_decode(_SyncLob('{"tier": "internal"}')) == {"tier": "internal"}
    assert _decode_source_metadata(_AsyncLob("{}")) is None
    assert _lifecycle_decode(_AsyncLob("{}")) is None
