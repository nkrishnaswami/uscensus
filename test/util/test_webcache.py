import json

import httpx
import pytest
from httpx_caching import CachingClient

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
    r = fetch('https://fake.invalid', session)
    r.raise_for_status()
    assert r.status_code == 200
    assert r.headers['content-type'] == 'application/json'
    assert r.json()['text'] == 'Hello, world!'
    assert r.request.url == 'https://fake.invalid'


@pytest.mark.asyncio
async def test_afetch():
    session = CachingClient(httpx.AsyncClient(transport=MockAsyncTransport()))
    r = await afetch('https://fake.invalid', session)
    r.raise_for_status()
    assert r.status_code == 200
    assert r.headers['content-type'] == 'application/json'
    assert r.json()['text'] == 'Hello, world!'
    assert r.request.url == 'https://fake.invalid'


def test_fetch_sends_client_key(sync_cache):
    session = make_client(cache=sync_cache, key='KEY', sync=True,
                          transport=MockSyncTransport())
    r = fetch('https://api.census.gov/data', session, params={'get': 'NAME'})
    assert r.request.url.params['key'] == 'KEY'
    assert r.request.url.params['get'] == 'NAME'


@pytest.mark.asyncio
async def test_afetch_sends_client_key(async_cache):
    session = make_client(cache=async_cache, key='KEY', sync=False,
                          transport=MockAsyncTransport())
    r = await afetch('https://api.census.gov/data', session)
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
    with pytest.raises(httpx.HTTPStatusError) as exc_info:
        fetch('https://api.census.gov/data', session, params={'get': 'X'})
    assert transport.calls == 1
    message = str(exc_info.value)
    assert 'SECRETKEY' not in message
    assert 'unknown variable' in message
    assert 'get=X' in message


def test_fetch_server_error_retried(sync_cache, monkeypatch):
    monkeypatch.setattr('time.sleep', lambda s: None)
    transport = StatusTransport(503, 200)
    session = make_client(cache=sync_cache, sync=True, transport=transport)
    assert fetch('https://api.census.gov/data', session).status_code == 200
    assert transport.calls == 2


def test_fetch_key_only_sent_to_api_host(sync_cache):
    session = make_client(cache=sync_cache, key='KEY', sync=True,
                          transport=MockSyncTransport())
    r = fetch('https://tigerweb.geo.census.gov/arcgis/rest/services',
              session, params={'f': 'json'})
    assert 'key' not in r.request.url.params
    assert r.request.url.params['f'] == 'json'


@pytest.mark.asyncio
async def test_afetch_key_only_sent_to_api_host(async_cache):
    session = make_client(cache=async_cache, key='KEY', sync=False,
                          transport=MockAsyncTransport())
    r = await afetch('https://www2.census.gov/geo/x.zip', session)
    assert 'key' not in r.request.url.params
