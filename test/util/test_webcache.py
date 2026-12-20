import asyncio
import datetime
import json

import httpx
import pytest
from httpx_caching import CachingClient

from uscensus.util.errors import (
    CensusConnectionError,
    CensusError,
    CensusHTTPError,
    CensusKeyError,
)
from uscensus.util.datastores import AsyncNopDataStore, SyncNopDataStore
from uscensus.util.webcache import afetch, fetch, make_client


class MockAsyncTransport(httpx.AsyncBaseTransport):
    async def handle_async_request(self, req):
        message = {'text': 'Hello, world!'}
        content = json.dumps(message).encode('utf-8')
        stream = httpx.ByteStream(content)
        headers = [(b'content-type', b'application/json')]
        return httpx.Response(200, headers=headers, stream=stream, request=req)


class MockSyncTransport(httpx.BaseTransport):
    def handle_request(self, req):
        message = {'text': 'Hello, world!'}
        content = json.dumps(message).encode('utf-8')
        stream = httpx.ByteStream(content)
        headers = [(b'content-type', b'application/json')]
        return httpx.Response(200, headers=headers, stream=stream, request=req)


def test_fetch():
    session = CachingClient(httpx.Client(transport=MockSyncTransport()))
    r = fetch(session, 'https://fake.invalid')
    r.raise_for_status()
    assert r.status_code == 200
    assert r.headers['content-type'] == 'application/json'
    assert r.json()['text'] == 'Hello, world!'
    assert r.request.url == 'https://fake.invalid'


@pytest.mark.asyncio
async def test_afetch():
    session = CachingClient(httpx.AsyncClient(transport=MockAsyncTransport()))
    r = await afetch(session, 'https://fake.invalid')
    r.raise_for_status()
    assert r.status_code == 200
    assert r.headers['content-type'] == 'application/json'
    assert r.json()['text'] == 'Hello, world!'
    assert r.request.url == 'https://fake.invalid'


def test_fetch_sends_client_key(sync_cache):
    session = make_client(cache=sync_cache, key='KEY', sync=True,
                          transport=MockSyncTransport())
    r = fetch(session, 'https://api.census.gov/data', params={'get': 'NAME'})
    assert r.request.url.params['key'] == 'KEY'
    assert r.request.url.params['get'] == 'NAME'


@pytest.mark.asyncio
async def test_afetch_sends_client_key(async_cache):
    session = make_client(cache=async_cache, key='KEY', sync=False,
                          transport=MockAsyncTransport())
    r = await afetch(session, 'https://api.census.gov/data')
    assert r.request.url.params['key'] == 'KEY'


class StatusTransport(httpx.BaseTransport):
    """Returns the given statuses in turn, recording each request."""

    def __init__(self, *statuses):
        self.statuses = list(statuses)
        self.calls = 0

    def handle_request(self, req):
        status = self.statuses[min(self.calls, len(self.statuses) - 1)]
        self.calls += 1
        return httpx.Response(status, text='error: unknown variable', request=req)


def test_fetch_client_error_not_retried_and_redacted(sync_cache, monkeypatch):
    monkeypatch.setattr('time.sleep', lambda s: None)
    transport = StatusTransport(400)
    session = make_client(cache=sync_cache, key='SECRETKEY', sync=True,
                          transport=transport)
    with pytest.raises(CensusHTTPError) as exc_info:
        fetch(session, 'https://api.census.gov/data', params={'get': 'X'})
    assert transport.calls == 1
    message = str(exc_info.value)
    assert 'SECRETKEY' not in message
    assert 'unknown variable' in message
    assert 'get=X' in message


def test_fetch_server_error_retried(sync_cache, monkeypatch):
    monkeypatch.setattr('time.sleep', lambda s: None)
    transport = StatusTransport(503, 200)
    session = make_client(cache=sync_cache, sync=True, transport=transport)
    assert fetch(session, 'https://api.census.gov/data').status_code == 200
    assert transport.calls == 2


class KeyErrorTransport(httpx.BaseTransport):
    """Redirects like the Census Data API without a valid key."""

    def __init__(self, page):
        self.page = page

    def handle_request(self, req):
        if req.url.path.endswith('.html'):
            return httpx.Response(200, text='<html>Missing Key</html>',
                                  request=req)
        return httpx.Response(
            302, request=req, headers={
                'location': f'https://api.census.gov/data/{self.page}',
                'x-datawebapi-keyerror': '1'})


@pytest.mark.parametrize('page,message', [
    ('missing_key.html', 'needs an API key'),
    ('invalid_key.html', 'rejected the API key'),
])
def test_fetch_key_error_raises(sync_cache, page, message):
    session = make_client(cache=sync_cache, key='SECRETKEY', sync=True,
                          transport=KeyErrorTransport(page))
    with pytest.raises(CensusKeyError, match=message) as exc_info:
        fetch(session, 'https://api.census.gov/data/2020/dec/pl',
              params={'get': 'P1_001N'})
    assert 'SECRETKEY' not in str(exc_info.value)
    assert 'get=P1_001N' in str(exc_info.value)


def test_fetch_key_only_sent_to_api_host(sync_cache):
    session = make_client(cache=sync_cache, key='KEY', sync=True,
                          transport=MockSyncTransport())
    r = fetch(session, 'https://tigerweb.geo.census.gov/arcgis/rest/services',
              params={'f': 'json'})
    assert 'key' not in r.request.url.params
    assert r.request.url.params['f'] == 'json'


@pytest.mark.asyncio
async def test_afetch_key_only_sent_to_api_host(async_cache):
    session = make_client(cache=async_cache, key='KEY', sync=False,
                          transport=MockAsyncTransport())
    r = await afetch(session, 'https://www2.census.gov/geo/x.zip')
    assert 'key' not in r.request.url.params


class ScriptedTransport:
    """Plays a script of outcomes: a status code to return, or an
    exception to raise.  Wrapped by Sync/AsyncScripted below.
    """

    def __init__(self, *script):
        self.script = list(script)
        self.calls = 0

    def _next(self, req):
        outcome = self.script[min(self.calls, len(self.script) - 1)]
        self.calls += 1
        if isinstance(outcome, Exception):
            raise outcome
        return httpx.Response(outcome, text='body', request=req)


class SyncScripted(httpx.BaseTransport):
    def __init__(self, *script):
        self.inner = ScriptedTransport(*script)

    def handle_request(self, req):
        return self.inner._next(req)


class AsyncScripted(httpx.AsyncBaseTransport):
    def __init__(self, *script):
        self.inner = ScriptedTransport(*script)

    async def handle_async_request(self, req):
        return self.inner._next(req)


@pytest.fixture
def run_fetch(sync_cache, async_cache, monkeypatch, request):
    """Run fetch or afetch (per the `mode` param) against a scripted
    transport, recording backoff delays instead of sleeping.
    """
    delays = []
    monkeypatch.setattr('time.sleep', delays.append)

    async def no_sleep(seconds):
        delays.append(seconds)
    monkeypatch.setattr('asyncio.sleep', no_sleep)

    def run(*script, retries=3):
        if request.param == 'sync':
            transport = SyncScripted(*script)
            session = make_client(cache=sync_cache, sync=True, transport=transport)
            call = lambda: fetch(session, 'https://api.census.gov/data', retries=retries)  # noqa: E731
        else:
            transport = AsyncScripted(*script)
            session = make_client(cache=async_cache, sync=False, transport=transport)
            call = lambda: asyncio.run(afetch(  # noqa: E731
                session, 'https://api.census.gov/data', retries=retries))
        return call, transport.inner, delays
    return run


both = pytest.mark.parametrize('run_fetch', ['sync', 'async'], indirect=True)


@both
def test_connection_error_retried(run_fetch):
    call, transport, delays = run_fetch(httpx.ConnectError('down'), 200)
    assert call().status_code == 200
    assert transport.calls == 2
    assert delays == [1]


@both
def test_connection_error_raised_after_last_attempt(run_fetch):
    call, transport, delays = run_fetch(httpx.ConnectError('down'))
    with pytest.raises(CensusConnectionError) as exc_info:
        call()
    assert transport.calls == 3
    assert delays == [1, 3]
    # A CensusError, not an httpx one; the httpx error is the cause.
    error = exc_info.value
    assert isinstance(error, CensusError)
    assert not isinstance(error, httpx.HTTPError)
    assert type(error.__cause__) is httpx.ConnectError
    assert 'ConnectError for url https://' in str(error)
    assert 'after 3 attempts: down' in str(error)
    assert error.url.startswith('https://')


@both
def test_server_error_raised_after_last_attempt(run_fetch):
    call, transport, delays = run_fetch(503)
    with pytest.raises(CensusHTTPError, match='503') as exc_info:
        call()
    assert not isinstance(exc_info.value, httpx.HTTPError)
    assert exc_info.value.status_code == 503
    assert exc_info.value.response.status_code == 503
    assert exc_info.value.url.startswith('https://')
    assert transport.calls == 3
    assert delays == [1, 3]


@both
def test_rate_limit_retried(run_fetch):
    call, transport, _ = run_fetch(429, 429, 200)
    assert call().status_code == 200
    assert transport.calls == 3


@both
def test_client_error_not_retried(run_fetch):
    call, transport, delays = run_fetch(404, 200)
    with pytest.raises(CensusHTTPError, match='404'):
        call()
    assert transport.calls == 1
    assert delays == []


@both
def test_invalid_retries(run_fetch):
    call, transport, _ = run_fetch(200, retries=0)
    with pytest.raises(ValueError, match='Invalid retries value 0'):
        call()
    assert transport.calls == 0


def test_fetch_rejects_wrong_client(sync_cache, async_cache):
    async_session = make_client(cache=async_cache, sync=False,
                                transport=MockAsyncTransport())
    with pytest.raises(CensusError, match='Sync fetch with async httpx client'):
        fetch(async_session, 'https://api.census.gov/data')
    with pytest.raises(CensusError, match='Caching not enabled'):
        fetch(httpx.Client(transport=MockSyncTransport()), 'https://api.census.gov/data')


@pytest.mark.asyncio
async def test_afetch_rejects_wrong_client(sync_cache):
    sync_session = make_client(cache=sync_cache, sync=True,
                               transport=MockSyncTransport())
    with pytest.raises(CensusError, match='Async fetch with sync httpx client'):
        await afetch(sync_session, 'https://api.census.gov/data')
    with pytest.raises(CensusError, match='Caching not enabled'):
        await afetch(httpx.AsyncClient(transport=MockAsyncTransport()),
                     'https://api.census.gov/data')


# ---- make_client: what kind of client, and its cache


def test_make_client_kind_follows_cache(sync_cache, async_cache):
    assert isinstance(make_client(cache=sync_cache), httpx.Client)
    assert isinstance(make_client(cache=async_cache), httpx.AsyncClient)


def test_make_client_without_cache():
    client = make_client()
    assert isinstance(client, httpx.Client)
    assert isinstance(client._transport.cache, SyncNopDataStore)  # noqa: SLF001
    aclient = make_client(sync=False)
    assert isinstance(aclient, httpx.AsyncClient)
    assert isinstance(aclient._transport.cache, AsyncNopDataStore)  # noqa: SLF001


@pytest.mark.parametrize('sync,cache_fixture', [(False, 'sync_cache'), (True, 'async_cache')])
def test_make_client_sync_must_match_cache(request, sync, cache_fixture):
    with pytest.raises(TypeError):
        make_client(cache=request.getfixturevalue(cache_fixture), sync=sync)


@pytest.mark.parametrize('days', [0, -1])
def test_make_client_cache_days_positive(days):
    with pytest.raises(ValueError, match='cache_days'):
        make_client(cache_days=days)


def test_make_client_cache_days():
    heuristic = make_client(cache_days=2)._transport.heuristic  # noqa: SLF001
    assert heuristic.delta == datetime.timedelta(days=2)
