import asyncio
import json
import logging
import pickle
import threading
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib.metadata import version

import httpx
import pytest

from uscensus.util import webcache
from uscensus.util.cache import SqliteCache, _AsyncCachingTransport, _CachingTransport
from uscensus.util.errors import (
    CensusConnectionError,
    CensusError,
    CensusHTTPError,
    CensusKeyError,
    CensusResponseError,
)
from uscensus.util.webcache import (
    DEFAULT_CACHE,
    DEFAULT_TIMEOUT,
    _concurrency_limit,
    afetch,
    default_cache_path,
    fetch,
    make_client,
)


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
    session = httpx.Client(transport=MockSyncTransport())
    r = fetch(session, 'https://fake.invalid')
    r.raise_for_status()
    assert r.status_code == 200
    assert r.headers['content-type'] == 'application/json'
    assert r.json()['text'] == 'Hello, world!'
    assert r.request.url == 'https://fake.invalid'


@pytest.mark.asyncio
async def test_afetch():
    session = httpx.AsyncClient(transport=MockAsyncTransport())
    r = await afetch(session, 'https://fake.invalid')
    r.raise_for_status()
    assert r.status_code == 200
    assert r.headers['content-type'] == 'application/json'
    assert r.json()['text'] == 'Hello, world!'
    assert r.request.url == 'https://fake.invalid'


class RecordingTransport(httpx.MockTransport):
    """Answers every request with `status`, recording the URLs sent."""

    def __init__(self, status=200, headers=None):
        self.urls = []
        super().__init__(lambda request: (
            self.urls.append(request.url),
            httpx.Response(status, headers=headers, text='body'))[1])


def test_fetch_sends_client_key(caplog):
    caplog.set_level(logging.DEBUG)
    transport = RecordingTransport()
    with make_client(key='SECRETKEY', transport=transport) as client:
        r = fetch(client, 'https://api.census.gov/data', params={'get': 'NAME'})
    [sent] = transport.urls
    assert sent.params['key'] == 'SECRETKEY'
    assert sent.params['get'] == 'NAME'
    # The client's request, which httpx logs, doesn't have it.
    assert r.request.url == 'https://api.census.gov/data?get=NAME'
    assert 'HTTP Request: GET https://api.census.gov/data' in caplog.text
    assert 'SECRETKEY' not in caplog.text


@pytest.mark.asyncio
async def test_afetch_sends_client_key(caplog):
    caplog.set_level(logging.DEBUG)
    transport = RecordingTransport()
    async with make_client(key='SECRETKEY', sync=False,
                           transport=transport) as client:
        r = await afetch(client, 'https://api.census.gov/data')
    assert [url.params['key'] for url in transport.urls] == ['SECRETKEY']
    assert 'key' not in r.request.url.params
    assert 'SECRETKEY' not in caplog.text


@pytest.mark.parametrize('url', [
    'https://example.org/x', 'https://tigerweb.geo.census.gov/arcgis',
    'http://api.census.gov/data'])
def test_key_only_sent_to_the_api_over_https(url):
    transport = RecordingTransport()
    client = make_client(key='KEY', transport=transport)
    client.get(url)
    client.post(url, content=b'a')
    fetch(client, url)
    assert transport.urls == [url] * 3


def test_request_with_its_own_key():
    transport = RecordingTransport()
    client = make_client(key='KEY', transport=transport)
    fetch(client, 'https://api.census.gov/data', params={'key': 'OTHER'})
    assert transport.urls == ['https://api.census.gov/data?key=OTHER']


def test_other_clients_key_not_sent_to_other_hosts():
    transport = RecordingTransport()
    client = httpx.Client(params={'key': 'KEY'}, transport=transport)
    fetch(client, 'https://www2.census.gov/x')
    assert 'key' not in transport.urls[0].params


@pytest.mark.parametrize('text, redacted', [
    ('bad url /data?key=SECRETKEY&get=X', 'bad url /data?key=[redacted]&get=X'),
    ('<a href="/data?get=X&KEY=SECRETKEY">',
     '<a href="/data?get=X&KEY=[redacted]">'),
    ('next=%2Fdata%3Fkey%3DSECRETKEY', 'next=%2Fdata%3Fkey%3D[redacted]'),
])
def test_key_repeated_by_the_server_redacted(text, redacted):
    client = make_client(transport=httpx.MockTransport(
        lambda request: httpx.Response(400, text=text)))
    with pytest.raises(CensusHTTPError) as exc_info:
        fetch(client, 'https://api.census.gov/data')
    assert str(exc_info.value).endswith(redacted)


def test_key_not_in_errors_request():
    client = make_client(key='SECRETKEY', transport=RecordingTransport(400))
    with pytest.raises(CensusHTTPError) as exc_info:
        fetch(client, 'https://api.census.gov/data')
    assert 'SECRETKEY' not in str(exc_info.value.response.request.url)


class StatusTransport(httpx.BaseTransport):
    """Returns the given statuses in turn, recording each request."""

    def __init__(self, *statuses):
        self.statuses = list(statuses)
        self.calls = 0

    def handle_request(self, req):
        status = self.statuses[min(self.calls, len(self.statuses) - 1)]
        self.calls += 1
        return httpx.Response(status, text='error: unknown variable', request=req)


def test_fetch_client_error_not_retried_and_redacted(monkeypatch):
    monkeypatch.setattr('time.sleep', lambda s: None)
    transport = StatusTransport(400)
    session = make_client(key='SECRETKEY', sync=True,
                          transport=transport)
    with pytest.raises(CensusHTTPError) as exc_info:
        fetch(session, 'https://api.census.gov/data', params={'get': 'X'})
    assert transport.calls == 1
    message = str(exc_info.value)
    assert 'SECRETKEY' not in message
    assert 'unknown variable' in message
    assert 'get=X' in message


def test_fetch_server_error_retried(monkeypatch):
    monkeypatch.setattr('time.sleep', lambda s: None)
    transport = StatusTransport(503, 200)
    session = make_client(sync=True, transport=transport)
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
def test_fetch_key_error_raises(page, message):
    session = make_client(key='SECRETKEY', sync=True,
                          transport=KeyErrorTransport(page))
    with pytest.raises(CensusKeyError, match=message) as exc_info:
        fetch(session, 'https://api.census.gov/data/2020/dec/pl',
              params={'get': 'P1_001N'})
    assert 'SECRETKEY' not in str(exc_info.value)
    assert 'get=P1_001N' in str(exc_info.value)


def test_fetch_key_only_sent_to_api_host():
    session = make_client(key='KEY', sync=True,
                          transport=MockSyncTransport())
    r = fetch(session, 'https://tigerweb.geo.census.gov/arcgis/rest/services',
              params={'f': 'json'})
    assert 'key' not in r.request.url.params
    assert r.request.url.params['f'] == 'json'


@pytest.mark.asyncio
async def test_afetch_key_only_sent_to_api_host():
    session = make_client(key='KEY', sync=False,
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
        if isinstance(outcome, str):
            return httpx.Response(200, html=outcome, request=req)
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
def run_fetch(monkeypatch, request):
    """Run fetch or afetch (per the `mode` param) against a scripted
    transport, recording backoff delays instead of sleeping.
    """
    delays = []
    monkeypatch.setattr('time.sleep', delays.append)
    monkeypatch.setattr('random.uniform', lambda low, high: 1)

    async def no_sleep(seconds):
        delays.append(seconds)
    monkeypatch.setattr('asyncio.sleep', no_sleep)

    def run(*script, retries=3):
        if request.param == 'sync':
            transport = SyncScripted(*script)
            session = make_client(sync=True, transport=transport)
            call = lambda: fetch(session, 'https://api.census.gov/data', retries=retries)
        else:
            transport = AsyncScripted(*script)
            session = make_client(sync=False, transport=transport)
            call = lambda: asyncio.run(afetch(
                session, 'https://api.census.gov/data', retries=retries))
        return call, transport.inner, delays
    return run


both = pytest.mark.parametrize('run_fetch', ['sync', 'async'], indirect=True)


@both
def test_connection_error_retried(run_fetch, caplog):
    call, transport, delays = run_fetch(httpx.ConnectError('down'), 200)
    with caplog.at_level(logging.WARNING, logger='uscensus.util.webcache'):
        assert call().status_code == 200
    assert transport.calls == 2
    assert delays == [5]
    # A warning, with no (absent) traceback.
    (record,) = caplog.records
    assert record.levelno == logging.WARNING and record.exc_info is None
    assert record.getMessage() == (
        'ConnectError for https://api.census.gov/data; retrying: down')


@both
def test_connection_error_raised_after_last_attempt(run_fetch):
    call, transport, delays = run_fetch(httpx.ConnectError('down'))
    with pytest.raises(CensusConnectionError) as exc_info:
        call()
    assert transport.calls == 3
    assert delays == [5, 20]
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
    assert delays == [5, 20]


MAINTENANCE = '<html>Down for maintenance, see /x?key=SECRET</html>'


@both
def test_web_page_in_place_of_data(run_fetch):
    call, transport, delays = run_fetch(MAINTENANCE)
    with pytest.raises(CensusResponseError, match='Down for maintenance') as exc_info:
        call()
    assert 'SECRET' not in str(exc_info.value)
    assert exc_info.value.url == 'https://api.census.gov/data'
    assert exc_info.value.response.status_code == 200
    assert transport.calls == 3
    assert delays == [5, 20]
    pickled = pickle.loads(pickle.dumps(CensusResponseError('m', url='u')))
    assert (str(pickled), pickled.url) == ('m', 'u')


@both
def test_web_page_in_place_of_data_retried(run_fetch):
    call, transport, _ = run_fetch(MAINTENANCE, 200)
    assert call().text == 'body'
    assert transport.calls == 2


def _redirecting(request):
    """Redirects a directory without its slash to the one with it, and
    a file to a notice."""
    target = {'/geo': '/geo/', '/a.zip': '/sorry.html'}.get(request.url.path)
    if target:
        return httpx.Response(302, headers={'location': target})
    return httpx.Response(200, html='<html>page</html>')


@pytest.mark.parametrize('url', [
    'https://www2.census.gov/geo', 'https://www2.census.gov/geo/',
    'https://www2.census.gov/about.html', 'https://www.census.gov/topics'])
def test_web_pages_asked_for(url):
    client = make_client(transport=httpx.MockTransport(_redirecting))
    assert fetch(client, url).text == '<html>page</html>'


def test_redirect_to_a_notice():
    client = make_client(transport=httpx.MockTransport(_redirecting))
    with pytest.raises(CensusResponseError, match=r'url https://www2.*/a\.zip'):
        fetch(client, 'https://www2.census.gov/a.zip', retries=1)


@both
def test_rate_limit_retried(run_fetch):
    call, transport, _ = run_fetch(429, 429, 200)
    assert call().status_code == 200
    assert transport.calls == 3


@pytest.mark.parametrize('sync', [True, False])
def test_user_agent_names_the_package(sync):
    client = make_client(key='SECRETKEY', sync=sync)
    assert client.headers['User-Agent'] == (
        f'uscensus/{version("uscensus")} '
        '(+https://github.com/nkrishnaswami/uscensus)')


def _busy(retry_after):
    return httpx.Response(429, text='busy', headers={'retry-after': retry_after})


def _date(seconds, zone='GMT'):
    """An HTTP date `seconds` from now."""
    when = datetime.now(UTC) + timedelta(seconds=seconds)
    return when.strftime(f'%a, %d %b %Y %H:%M:%S {zone}')


@pytest.mark.parametrize('retry_after, expected', [
    ('30', 30), ('1', 5), ('0', 5), ('soon', 5), ('-5', 5), ('', 5),
    (_date(-100), 5)])
def test_waits_as_long_as_asked(monkeypatch, retry_after, expected):
    monkeypatch.setattr('random.uniform', lambda low, high: 1)
    assert webcache._wait(_busy(retry_after), 0) == expected


@pytest.mark.parametrize('zone', ['GMT', '-0000'])
def test_waits_until_the_date_asked(zone):
    assert 25 < webcache._requested_wait(_busy(_date(30, zone))) <= 30


def test_waits_grow_up_to_a_minute(monkeypatch):
    monkeypatch.setattr('random.uniform', lambda low, high: 1)
    error = httpx.ConnectError('down')
    assert [webcache._wait(error, i) for i in range(5)] == [5, 20, 60, 60, 60]


def test_waits_vary():
    waits = [webcache._wait(httpx.ConnectError('down'), 1) for _ in range(200)]
    assert len(set(waits)) > 100
    assert 15 <= min(waits) < max(waits) <= 25
    # Never sooner than the service asks.
    waits = [webcache._wait(_busy('40'), 0) for _ in range(200)]
    assert 40 <= min(waits) < max(waits) <= 50


def test_fetch_follows_retry_after(monkeypatch):
    delays = []
    monkeypatch.setattr('time.sleep', delays.append)
    responses = iter([_busy('60'), httpx.Response(200, text='data')])
    client = make_client(transport=httpx.MockTransport(lambda _: next(responses)))
    assert fetch(client, 'https://api.census.gov/data').text == 'data'
    assert 60 <= delays[0] <= 75


def test_fetch_gives_up_when_asked_for_a_long_wait():
    # Without waiting: time.sleep is not replaced.
    client = make_client(transport=httpx.MockTransport(lambda _: _busy('3600')))
    with pytest.raises(CensusHTTPError, match=(
            r'data \(the service asks to wait 3600 seconds before trying '
            r'again\): busy')):
        fetch(client, 'https://api.census.gov/data')


def test_fetch_makes_three_attempts(monkeypatch):
    monkeypatch.setattr('time.sleep', lambda s: None)
    transport = StatusTransport(503)
    with pytest.raises(CensusHTTPError):
        fetch(make_client(transport=transport), 'https://api.census.gov/data')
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


def test_fetch_rejects_wrong_client():
    async_client = make_client(sync=False, transport=MockAsyncTransport())
    with pytest.raises(CensusError, match='fetch needs an httpx.Client'):
        fetch(async_client, 'https://api.census.gov/data')


@pytest.mark.asyncio
async def test_afetch_rejects_wrong_client():
    sync_client = make_client(transport=MockSyncTransport())
    with pytest.raises(CensusError, match='afetch needs an httpx.AsyncClient'):
        await afetch(sync_client, 'https://api.census.gov/data')


# ---- make_client


def test_make_client_kinds():
    assert isinstance(make_client(), httpx.Client)
    assert isinstance(make_client(sync=False), httpx.AsyncClient)


def test_make_client_without_cache_has_no_caching_transport(monkeypatch):
    # Explicitly, and by default with USCENSUS_CACHE empty (as conftest
    # sets it).
    monkeypatch.setenv('USCENSUS_CACHE', 'unused.db')
    assert not isinstance(make_client(cache=None)._transport,
                          _CachingTransport)
    assert not isinstance(make_client(cache=None, sync=False)._transport,
                          _AsyncCachingTransport)
    monkeypatch.setenv('USCENSUS_CACHE', '')
    assert default_cache_path() is None
    assert not isinstance(make_client()._transport, _CachingTransport)


def test_default_cache_in_home(monkeypatch, tmp_path):
    monkeypatch.delenv('USCENSUS_CACHE')
    monkeypatch.setenv('HOME', str(tmp_path))
    assert default_cache_path() == str(tmp_path / '.uscensus-cache.db')
    client = make_client(transport=MockSyncTransport())
    assert isinstance(client._transport, _CachingTransport)
    assert client._transport.policy.owned
    assert (tmp_path / '.uscensus-cache.db').exists()
    client.close()


def test_default_cache_from_environment(monkeypatch, tmp_path):
    monkeypatch.setenv('HOME', str(tmp_path))
    monkeypatch.setenv('USCENSUS_CACHE', '~/census/cache.db')
    assert default_cache_path() == str(tmp_path / 'census' / 'cache.db')
    client = make_client(cache=DEFAULT_CACHE, transport=MockSyncTransport())
    assert isinstance(client._transport, _CachingTransport)
    assert (tmp_path / 'census' / 'cache.db').exists()
    assert repr(DEFAULT_CACHE) == 'DEFAULT_CACHE'
    client.close()


@pytest.mark.parametrize('sync,transport', [
    (True, MockAsyncTransport()), (False, MockSyncTransport())])
def test_make_client_transport_must_match_sync(sync, transport):
    with pytest.raises(TypeError, match='transport'):
        make_client(sync=sync, transport=transport)


@pytest.mark.parametrize('days', [0, -1])
def test_make_client_cache_days_positive(days):
    with pytest.raises(ValueError, match='cache_days'):
        make_client(cache_days=days)


def test_make_client_cache_from_path(tmp_path):
    path = tmp_path / 'sub' / 'cache.db'
    client = make_client(cache=path, cache_days=2, transport=MockSyncTransport())
    transport = client._transport
    assert isinstance(transport, _CachingTransport)
    assert isinstance(transport.policy.cache, SqliteCache)
    assert transport.policy.max_age == 2 * 24 * 60 * 60
    assert transport.policy.owned
    assert path.exists()
    client.close()


def test_make_client_shares_given_cache():
    cache = SqliteCache()
    client = make_client(cache=cache, transport=MockSyncTransport())
    assert client._transport.policy.cache is cache
    client.close()
    # Not the client's to close: still usable.
    cache.set('k', b'v')


@pytest.mark.parametrize('timeout,expected', [
    (DEFAULT_TIMEOUT, httpx.Timeout(connect=10, write=10, read=60, pool=None)),
    # Waiting for a connection is not limited.
    (600, httpx.Timeout(600, pool=None)),
    (None, httpx.Timeout(None)),
    (httpx.Timeout(3), httpx.Timeout(3)),
])
def test_make_client_timeout(timeout, expected):
    assert make_client(timeout=timeout).timeout == expected
    assert make_client(timeout=timeout, sync=False).timeout == expected


def test_make_client_default_timeout():
    assert make_client().timeout == DEFAULT_TIMEOUT


def test_redirect_not_followed():
    client = httpx.Client(transport=httpx.MockTransport(_redirecting))
    with pytest.raises(CensusHTTPError, match='follow_redirects=True') as exc_info:
        fetch(client, 'https://www2.census.gov/a.zip')
    assert exc_info.value.status_code == 302


# ---- Proxies


@pytest.fixture
def proxy(monkeypatch):
    """A local HTTP proxy, which answers every request itself, listing
    the URLs asked for."""
    urls = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            urls.append(self.path)
            self.send_response(200)
            self.send_header('Content-Length', '5')
            self.end_headers()
            self.wfile.write(b'proxy')

        def log_message(self, *args):
            pass

    for name in ('http', 'https', 'all', 'no'):
        monkeypatch.delenv(f'{name}_proxy', raising=False)
        monkeypatch.delenv(f'{name.upper()}_PROXY', raising=False)
    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    thread = threading.Thread(target=server.serve_forever, args=(0.01,))
    thread.start()
    # Without a scheme, as some systems set it.
    yield f'127.0.0.1:{server.server_port}', urls
    server.shutdown()
    thread.join()
    server.server_close()


@pytest.mark.parametrize('variable', ['http_proxy', 'ALL_PROXY'])
def test_environment_proxy(proxy, monkeypatch, variable):
    address, urls = proxy
    monkeypatch.setenv(variable, address)
    with make_client() as client:
        assert fetch(client, 'http://files.invalid/a').text == 'proxy'
    assert urls == ['http://files.invalid/a']


@pytest.mark.asyncio
async def test_async_environment_proxy(proxy, monkeypatch):
    address, urls = proxy
    monkeypatch.setenv('HTTP_PROXY', f'http://{address}')
    async with make_client(sync=False) as client:
        assert (await afetch(client, 'http://files.invalid/a')).text == 'proxy'
    assert urls == ['http://files.invalid/a']


def test_proxy_routes(proxy, monkeypatch):
    address, _ = proxy
    assert isinstance(make_client()._transport, httpx.HTTPTransport)
    monkeypatch.setenv('HTTPS_PROXY', address)
    monkeypatch.setenv('NO_PROXY', 'census.gov')
    with make_client() as client:
        router = client._transport
        secure = router.proxies['https']
        assert router.route(httpx.URL('https://files.invalid/')) is secure
        assert router.route(httpx.URL('http://files.invalid/')) is router.direct
        assert router.route(
            httpx.URL('https://www2.census.gov/')) is router.direct


# ---- Limits


def test_concurrency_limit():
    client = make_client(sync=False)

    async def limits():
        first = _concurrency_limit(client, 'tigerweb', 4)
        assert _concurrency_limit(client, 'tigerweb', 4) is first
        assert _concurrency_limit(client, 'lodes', 4) is not first
        return first

    # Another event loop (a second asyncio.run) needs its own.
    assert asyncio.run(limits()) is not asyncio.run(limits())
