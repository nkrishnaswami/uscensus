import gzip
import sqlite3
import threading
import time

import httpx
import pytest

from uscensus.util import cache as cache_module
from uscensus.util.cache import Cache, SqliteCache
from uscensus.util.errors import CensusHTTPError
from uscensus.util.webcache import afetch, fetch, make_client

API_URL = 'https://api.census.gov/data/2021/acs/acs5'


class Server:
    """Answers each request with `status` (and `headers`), counting the
    requests per URL (without the key).
    """

    def __init__(self, status=200, headers=(), body=b'{"ok": true}'):
        self.status = status
        self.headers = list(headers)
        self.body = body
        self.calls: dict[str, int] = {}

    def respond(self, request):
        url = str(request.url.copy_remove_param('key'))
        self.calls[url] = self.calls.get(url, 0) + 1
        return httpx.Response(self.status, headers=self.headers,
                              content=self.body, request=request)


class SyncServer(Server, httpx.BaseTransport):
    def handle_request(self, request):
        return self.respond(request)


class AsyncServer(Server, httpx.AsyncBaseTransport):
    async def handle_async_request(self, request):
        return self.respond(request)


def total(server):
    return sum(server.calls.values())


# ---- What's cached


def test_repeat_answered_from_cache():
    server = SyncServer(headers=[('content-type', 'application/json')])
    client = make_client(cache=':memory:', transport=server)
    first = fetch(client, API_URL, params={'get': 'NAME'})
    second = fetch(client, API_URL, params={'get': 'NAME'})
    assert total(server) == 1
    assert not first.extensions.get('from_cache')
    assert second.extensions['from_cache']
    assert second.json() == first.json() == {'ok': True}
    assert second.headers['content-type'] == 'application/json'
    assert second.request.url.params['get'] == 'NAME'
    # Other parameters are another request.
    fetch(client, API_URL, params={'get': 'B01001_001E'})
    assert total(server) == 2


@pytest.mark.asyncio
async def test_async_repeat_answered_from_cache():
    server = AsyncServer()
    async with make_client(cache=':memory:', sync=False, transport=server) as client:
        await afetch(client, API_URL)
        second = await afetch(client, API_URL)
    assert total(server) == 1
    assert second.extensions['from_cache']
    assert second.json() == {'ok': True}


def test_key_not_stored_or_part_of_cache_key(tmp_path):
    path = tmp_path / 'cache.db'
    server = SyncServer()
    with make_client(cache=path, key='SECRETKEY', transport=server) as client:
        fetch(client, API_URL)
    # Another key gets the cached response.
    with make_client(cache=path, key='OTHERKEY', transport=server) as client:
        assert fetch(client, API_URL).extensions['from_cache']
    assert total(server) == 1
    with sqlite3.connect(path) as db:
        rows = db.execute('SELECT key, value FROM responses').fetchall()
    assert rows and all(b'SECRETKEY' not in key.encode() + value
                        for key, value in rows)


def test_key_passed_as_a_parameter_not_stored():
    cache = DictCache()
    client = make_client(cache=cache, transport=SyncServer())
    fetch(client, API_URL, params={'get': 'NAME', 'key': 'SECRETKEY'})
    assert list(cache.values) == [f'GET {API_URL}?get=NAME']


@pytest.mark.parametrize('status,headers', [
    (404, []),
    (500, []),
    (200, [('cache-control', 'private, no-store')]),
])
def test_not_cached(status, headers):
    server = SyncServer(status=status, headers=headers)
    client = make_client(cache=':memory:', transport=server)
    for _ in range(2):
        if status == 200:
            fetch(client, API_URL)
        else:
            with pytest.raises(CensusHTTPError):
                fetch(client, API_URL, retries=1)
    assert total(server) == 2


ERROR = b'{"error": {"code": 504, "message": "Timed out", "details": []}}'


def test_arcgis_error_not_cached():
    # ArcGIS servers send errors with status 200.
    server = SyncServer(body=ERROR)
    client = make_client(cache=':memory:', transport=server)
    assert 'error' in fetch(client, API_URL).json()
    server.body = b'{"features": []}'
    for _ in range(2):
        assert fetch(client, API_URL).json() == {'features': []}
    assert total(server) == 2


@pytest.mark.asyncio
async def test_async_arcgis_error_not_cached():
    server = AsyncServer(body=ERROR)
    async with make_client(cache=':memory:', sync=False, transport=server) as client:
        await afetch(client, API_URL)
        await afetch(client, API_URL)
    assert total(server) == 2


HTML = [('content-type', 'text/html; charset=UTF-8')]
FILE_URL = 'https://files.invalid/geo/places.txt'


def test_web_page_in_place_of_data_not_cached():
    server = SyncServer(body=b'\r\n<!DOCTYPE html><p>Maintenance</p>', headers=HTML)
    client = make_client(cache=':memory:', transport=server)
    fetch(client, FILE_URL)
    server.body, server.headers = b'STATE|PLACE', []
    for _ in range(2):
        assert fetch(client, FILE_URL).content == b'STATE|PLACE'
    assert total(server) == 2


@pytest.mark.parametrize('url,body', [
    ('https://files.invalid/geo/', b'<html>listing</html>'),
    ('https://files.invalid/geo/About.HTML', b'<html>about</html>'),
    # Data with the wrong type.
    (FILE_URL, b'STATE|PLACE'),
])
def test_other_html_cached(url, body):
    server = SyncServer(body=body, headers=HTML)
    client = make_client(cache=':memory:', transport=server)
    for _ in range(2):
        assert fetch(client, url).content == body
    assert total(server) == 1


def test_arcgis_error_cached_by_earlier_versions_ignored():
    cache = SqliteCache()
    cache.set(f'GET {API_URL}', cache_module._encode(
        httpx.Response(200, content=ERROR)))
    server = SyncServer()
    client = make_client(cache=cache, transport=server)
    assert fetch(client, API_URL).json() == {'ok': True}
    assert fetch(client, API_URL).extensions['from_cache']
    assert total(server) == 1


@pytest.mark.parametrize('body', [
    b'[["error"], ["1"]]',
    b'{"error": null, "features": []}',
    b'not JSON: "error"',
    b'{"error": {}, "padding": "' + b'x' * cache_module._MAX_ERROR_SIZE + b'"}',
], ids=['data', 'null', 'text', 'large'])
def test_other_mentions_of_errors_cached(body):
    server = SyncServer(body=body)
    client = make_client(cache=':memory:', transport=server)
    fetch(client, API_URL)
    assert fetch(client, API_URL).content == body
    assert total(server) == 1


def test_redirect_not_cached():
    # Like the Census Data API's redirect for a missing key: the page
    # it redirects to may be cached, but not the redirect itself.
    calls = []

    def respond(request):
        calls.append(request.url.path)
        if request.url.path.endswith('.html'):
            return httpx.Response(200, text='<html>page</html>', request=request)
        return httpx.Response(302, headers={'location': '/data/other.html'},
                              request=request)

    client = make_client(cache=':memory:', transport=httpx.MockTransport(respond))
    for _ in range(2):
        client.get(API_URL)
    assert calls == ['/data/2021/acs/acs5', '/data/other.html',
                     '/data/2021/acs/acs5']


def test_post_not_cached():
    server = SyncServer()
    client = make_client(cache=':memory:', transport=server)
    for _ in range(2):
        client.post('https://geocoding.geo.census.gov/geocoder/x', content=b'a')
    assert total(server) == 2


def test_server_lifetime_ignored():
    # TIGERweb says max-age=0; cache anyway.
    server = SyncServer(headers=[('cache-control', 'max-age=0,must-revalidate')])
    client = make_client(cache=':memory:', transport=server)
    fetch(client, 'https://tigerweb.geo.census.gov/arcgis/rest/services')
    fetch(client, 'https://tigerweb.geo.census.gov/arcgis/rest/services')
    assert total(server) == 1


def test_expired_responses_refetched(monkeypatch):
    now = [1_000_000.0]

    class Clock:
        @staticmethod
        def time():
            return now[0]

    # Only the cache module's clock: time.time itself is left alone.
    monkeypatch.setattr(cache_module, 'time', Clock)
    server = SyncServer()
    client = make_client(cache=':memory:', cache_days=1, transport=server)
    fetch(client, API_URL)
    now[0] += 23 * 3600
    fetch(client, API_URL)
    assert total(server) == 1
    now[0] += 2 * 3600
    fetch(client, API_URL)
    assert total(server) == 2
    # The new response restarts the clock.
    now[0] += 23 * 3600
    fetch(client, API_URL)
    assert total(server) == 2


def test_compressed_response_replayed_decoded():
    body = b'{"rows": ' + b'1' * 1000 + b'}'
    server = SyncServer(headers=[('content-encoding', 'gzip')],
                        body=gzip.compress(body))
    client = make_client(cache=':memory:', transport=server)
    assert fetch(client, API_URL).content == body
    cached = fetch(client, API_URL)
    assert cached.extensions['from_cache']
    assert cached.content == body
    assert 'content-encoding' not in cached.headers
    assert cached.headers['content-length'] == str(len(body))


# ---- Storage


def test_sqlite_cache_persists_in_file(tmp_path):
    path = tmp_path / 'dir' / 'cache.db'
    first = SqliteCache(path)
    first.set('k', b'value')
    first.close()
    second = SqliteCache(str(path))
    value, stored = second.get('k')
    assert value == b'value' and stored > 0
    assert second.get('missing') is None
    second.set('k', b'new')
    assert second.get('k')[0] == b'new'
    second.clear()
    assert second.get('k') is None


def test_sqlite_cache_waits_for_other_processes(tmp_path):
    # sqlite3 gives up after 5 seconds by default.
    cache = SqliteCache(tmp_path / 'cache.db')
    assert cache._db.execute('PRAGMA busy_timeout').fetchone() == (60_000,)
    cache.close()


def test_sqlite_cache_threads():
    cache = SqliteCache()

    def work(n):
        for i in range(50):
            cache.set(f'{n}-{i}', bytes([i]))
            assert cache.get(f'{n}-{i}')[0] == bytes([i])

    threads = [threading.Thread(target=work, args=(n,)) for n in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert cache.get('7-49')[0] == bytes([49])


class DictCache(Cache):
    def __init__(self):
        self.values = {}

    def get(self, key):
        return self.values.get(key)

    def set(self, key, value):
        self.values[key] = (value, time.time())

    def clear(self):
        self.values.clear()


def test_custom_cache():
    cache = DictCache()
    server = SyncServer()
    client = make_client(cache=cache, transport=server)
    fetch(client, API_URL)
    fetch(client, API_URL)
    assert total(server) == 1
    assert list(cache.values) == [f'GET {API_URL}']


@pytest.mark.asyncio
async def test_async_not_cached():
    server = AsyncServer(status=404)
    async with make_client(cache=':memory:', sync=False, transport=server) as client:
        for _ in range(2):
            with pytest.raises(CensusHTTPError):
                await afetch(client, API_URL, retries=1)
            await client.post('https://geocoding.geo.census.gov/geocoder/x',
                              content=b'a')
    assert total(server) == 4


@pytest.mark.asyncio
async def test_async_custom_cache_left_open():
    # A cache the caller passed in is theirs to close.
    cache = SqliteCache(':memory:')
    server = AsyncServer()
    async with make_client(cache=cache, sync=False, transport=server) as client:
        await afetch(client, API_URL)
    assert cache.get(f'GET {API_URL}') is not None
    cache.close()


# ---- Keeping the cache current and small


def _age(cache, days):
    with cache._db:
        cache._db.execute('UPDATE responses SET stored = stored - ?',
                          (days * 24 * 60 * 60,))


def test_refresh():
    server = SyncServer()
    with SqliteCache() as cache:
        fetch(make_client(cache=cache, transport=server), API_URL)
        _age(cache, 1)
        client = make_client(cache=cache, transport=server, refresh=True)
        for _ in range(2):
            fetch(client, API_URL)
        assert total(server) == 2
        # The new copy is there for other clients.
        fetch(make_client(cache=cache, transport=server), API_URL)
        assert total(server) == 2


def test_prune(tmp_path):
    path = tmp_path / 'cache.db'
    with SqliteCache(path) as cache:
        cache.set('old', b'x' * 1_000_000)
        _age(cache, 40)
        cache.set('new', b'y')
        size = path.stat().st_size
        assert cache.prune(50) == 0
        assert path.stat().st_size == size
        assert cache.prune(30) == 1
        assert path.stat().st_size < size / 10
        assert cache.get('old') is None
        assert cache.get('new')[0] == b'y'
        with pytest.raises(ValueError, match='days must be positive, not 0'):
            cache.prune(0)


def test_clear_shrinks_the_file(tmp_path):
    path = tmp_path / 'cache.db'
    with SqliteCache(path) as cache:
        cache.set('key', b'x' * 1_000_000)
        cache.clear()
        assert cache.get('key') is None
        assert path.stat().st_size < 100_000


def test_shrinking_needs_the_file(tmp_path, monkeypatch, caplog):
    monkeypatch.setattr(cache_module, '_LOCK_TIMEOUT', 0)
    path = tmp_path / 'cache.db'
    with SqliteCache(path) as cache:
        cache.set('key', b'x')
        # Another process, in the middle of reading.
        other = sqlite3.connect(path, isolation_level=None)
        other.execute('BEGIN')
        other.execute('SELECT * FROM responses').fetchone()
        cache._shrink()
        other.close()
        assert 'Could not make' in caplog.text
        assert cache.get('key')[0] == b'x'


def test_cache_paths(monkeypatch, tmp_path):
    monkeypatch.setenv('HOME', str(tmp_path))
    with SqliteCache('~/cache.db') as cache:
        assert cache.path == str(tmp_path / 'cache.db')
    assert (tmp_path / 'cache.db').exists()
    with pytest.raises(TypeError, match=r'make_client\(cache=None\)'):
        SqliteCache(None)
