"""Body-limit disconnect handling and the 503 capability identifier.

Two independent hardening fixes are pinned here:

* **Body-limit disconnect.** The ASGI body-size middleware buffers the
  request body before the app runs. A non-``http.request`` message can
  arrive where a body message was expected (typically ``http.disconnect``
  when the client goes away mid-upload). The middleware used to return
  silently in that case: no ``http.response.start`` was ever emitted, so
  the client was left with a bare closed connection and no status to act
  on. It must answer with an explicit 400 JSON response instead.

* **503 capability identifier.** ``translate_persistence_error`` maps a
  ``NotImplementedError`` to a 503. When the exception class is known the
  detail carries a *stable capability identifier* (e.g. ``model-registry``
  for ``ModelRegistryNotSupported``), so the operator still gets the
  actionable pip-extra hint AGENTS.md requires for absent subsystems. The
  raw exception text is never client-visible.
"""

from __future__ import annotations

import json

import pytest
from fastapi import HTTPException

from mnemos.api.errors import translate_persistence_error
from mnemos.persistence.base import ModelRegistryNotSupported


# ── Body-limit: a non-request message gets an explicit 400 ────────────────


@pytest.mark.asyncio
async def test_body_limit_answers_400_when_a_non_request_message_arrives():
    """A disconnect during body buffering must produce a 400, not silence."""
    from mnemos.api.main import _BodySizeLimitASGI

    sent = []

    async def receive():
        return {'type': 'http.disconnect'}

    async def send(message):
        sent.append(message)

    async def app(scope, receive, send):  # pragma: no cover - must not run
        raise AssertionError('the app must not run when the body never arrives')

    await _BodySizeLimitASGI(app, 1024)(
        {'type': 'http', 'method': 'POST', 'path': '/v1/memories'},
        receive,
        send,
    )

    starts = [m for m in sent if m['type'] == 'http.response.start']
    assert starts, 'a response must be sent even when the body never arrives'
    assert [m['status'] for m in starts] == [400]
    bodies = [m for m in sent if m['type'] == 'http.response.body']
    assert bodies, 'the 400 must carry a body'
    payload = json.loads(bodies[0]['body'].decode('utf-8'))
    assert payload['detail']


@pytest.mark.asyncio
async def test_body_limit_400_is_json_with_content_length():
    """The 400 body is JSON and its content-length header matches it."""
    from mnemos.api.main import _BodySizeLimitASGI

    sent = []

    async def receive():
        return {'type': 'http.disconnect'}

    async def send(message):
        sent.append(message)

    async def app(scope, receive, send):  # pragma: no cover - must not run
        raise AssertionError('the app must not run when the body never arrives')

    await _BodySizeLimitASGI(app, 1024)(
        {'type': 'http', 'method': 'POST', 'path': '/v1/memories'},
        receive,
        send,
    )

    start = next(m for m in sent if m['type'] == 'http.response.start')
    body = next(m for m in sent if m['type'] == 'http.response.body')
    headers = dict(start['headers'])
    assert headers[b'content-type'] == b'application/json'
    # content-length counts BYTES on the wire, so it must equal the length
    # of the encoded body -- not a character count of its text.
    assert headers[b'content-length'] == str(len(body['body'])).encode('ascii')
    json.loads(body['body'].decode('utf-8'))


@pytest.mark.asyncio
async def test_body_limit_still_rejects_oversized_body_with_413():
    """The 413 path is unchanged by the disconnect handling."""
    from mnemos.api.main import _BodySizeLimitASGI

    sent = []
    calls = 0

    async def receive():
        nonlocal calls
        calls += 1
        return {'type': 'http.request', 'body': b'12345', 'more_body': True}

    async def send(message):
        sent.append(message)

    async def app(scope, receive, send):  # pragma: no cover - must not run
        raise AssertionError('the app must not run for an oversized body')

    await _BodySizeLimitASGI(app, 4)(
        {'type': 'http', 'method': 'POST', 'path': '/v1/memories'},
        receive,
        send,
    )

    starts = [m for m in sent if m['type'] == 'http.response.start']
    assert [m['status'] for m in starts] == [413]


@pytest.mark.asyncio
@pytest.mark.parametrize('method', ['GET', 'HEAD', 'OPTIONS'])
async def test_body_limit_passes_bodyless_methods_through(method):
    """Body-less methods reach the app untouched; receive() is never called."""
    from mnemos.api.main import _BodySizeLimitASGI

    sent = []

    async def receive():  # pragma: no cover - must never be called
        raise AssertionError('receive() must not be called for a body-less method')

    async def send(message):
        sent.append(message)

    async def app(scope, receive, send):
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': b''})

    await _BodySizeLimitASGI(app, 4)(
        {'type': 'http', 'method': method, 'path': '/health'},
        receive,
        send,
    )

    starts = [m for m in sent if m['type'] == 'http.response.start']
    assert [m['status'] for m in starts] == [200]


# ── 503: a stable capability identifier, never raw exception text ─────────


def test_503_carries_the_stable_capability_identifier():
    """A known NotImplementedError class maps to a stable capability id."""
    exc = ModelRegistryNotSupported('oracle', 'list_models')

    error = translate_persistence_error(exc)

    assert error.status_code == 503
    assert 'model-registry' in error.detail
    assert 'model-registry' in translate_persistence_error(
        ModelRegistryNotSupported('db2')
    ).detail


def test_503_never_carries_raw_exception_text():
    """The detail carries the capability id, not the exception's message."""
    exc = ModelRegistryNotSupported('oracle', 'list_models')

    detail = str(translate_persistence_error(exc).detail)

    assert 'unsupported backend' not in detail
    assert 'oracle' not in detail
    assert 'list_models' not in detail


def test_503_keeps_the_generic_detail_for_an_unknown_not_implemented():
    """An unrecognised NotImplementedError keeps the fixed generic detail."""
    error = translate_persistence_error(NotImplementedError('secret internal detail'))

    assert error.status_code == 503
    assert error.detail == 'Capability temporarily unavailable'
    assert 'secret internal detail' not in error.detail


def test_unknown_capability_class_is_not_matched_by_name_lookalike():
    """The allowlist matches the exception class name exactly."""
    class ModelRegistryNotSupportedLookalike(NotImplementedError):
        pass

    error = translate_persistence_error(ModelRegistryNotSupportedLookalike('x'))

    assert error.detail == 'Capability temporarily unavailable'


def test_http_exception_is_passed_through_unchanged():
    """An HTTPException keeps its own status and detail."""
    original = HTTPException(status_code=418, detail='teapot')

    assert translate_persistence_error(original) is original


def test_unexpected_error_stays_a_generic_500():
    """An unrelated exception is still a fixed 500 without its text."""
    error = translate_persistence_error(RuntimeError('boom'))

    assert error.status_code == 500
    assert error.detail == 'Internal server error'
    assert 'boom' not in str(error.detail)
