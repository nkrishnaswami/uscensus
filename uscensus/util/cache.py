"""The cache behind the clients `make_client` creates.

Census data and metadata change rarely, and boundary files and TIGERweb
layers about once a year, so a client from `make_client` keeps each
successful response for `cache_days` days and answers repeats from the
cache.  A response is kept when:

 * the request is a GET and the response's status is 200 (so errors,
   and the Census Data API's redirects for a missing or invalid key, are
   never kept);
 * the body isn't an error report: ArcGIS servers, such as TIGERweb,
   send errors, even passing ones, with status 200;
 * the body isn't a web page in place of data, such as a notice that a
   service is down for maintenance; and
 * the response doesn't say `Cache-Control: no-store` (the geocoder's
   do).

The servers' other caching headers are ignored, on purpose: the Census
Data API sends no lifetime, and TIGERweb says `max-age=0` for data that
changes yearly.  Responses aren't revalidated either; the Census Data
API and TIGERweb don't support conditional requests.

The API key is left out of the cache key, so it's never stored, and one
cache can serve clients with different keys.

Responses are stored in a `Cache`: `SqliteCache` keeps them in an SQLite
database, in a file or in memory.  To store them elsewhere, subclass
`Cache`.
"""
import asyncio
import json
import logging
import os
import sqlite3
import threading
import time
from abc import ABC, abstractmethod
from typing import Self

import httpx

_logger = logging.getLogger(__name__)

# Response headers not stored with a cached response's body, which is
# stored decoded: they describe the body as it was sent.
_TRANSFER_HEADERS = frozenset({'content-encoding', 'content-length',
                               'transfer-encoding'})

# The longest body, in bytes, to check for an error report.  ArcGIS's are
# a message and a few details, and parsing every response, some of them
# many megabytes, would be slow.
_MAX_ERROR_SIZE = 64 * 1024

# How many seconds to wait for another process to finish with the cache
# file.  Sessions share the default one, and storing files of hundreds of
# megabytes can take longer than sqlite3's default of 5 seconds.
_LOCK_TIMEOUT = 60

# Seconds in a day.
_DAY = 24 * 60 * 60


# ---- Storage


class Cache(ABC):
    """Storage for the responses a client caches: values (bytes) under
    keys (strings), with when each was stored.

    The methods are plain functions; clients from `make_client` with
    `sync=False` call them in worker threads, so an implementation has
    to be safe to call from several threads.

    A cache is a context manager; leaving the `with` block calls `close`.
    """

    @abstractmethod
    def get(self, key: str) -> tuple[bytes, float] | None:
        """Look up a value.

        Args:
            key: The key.

        Returns:
            The value stored under `key` and when it was stored (as
            `time.time()`), or None if there is none.
        """

    @abstractmethod
    def set(self, key: str, value: bytes) -> None:
        """Store a value, replacing any stored under the same key.

        Args:
            key: The key.
            value: The value.
        """

    @abstractmethod
    def clear(self) -> None:
        """Remove every stored value."""

    def close(self) -> None:
        """Release any resources the cache holds."""

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()


class SqliteCache(Cache):
    """A cache in an SQLite database.

    Args:
        path: The database file, created (with any missing directories)
            if it doesn't exist (`~` is the home directory); or `':memory:'` to keep the cache in
            memory, for as long as the cache object lasts.

    Example:
        ```python
        from uscensus.util import SqliteCache, make_client

        cache = SqliteCache('census-cache.db')
        client = make_client(cache=cache, key=api_key)
        ...
        cache.clear()  # e.g. to fetch new boundary files

        # Make the default cache file smaller
        with SqliteCache(default_cache_path()) as cache:
            cache.prune(30)
        ```

    Raises:
        TypeError: `path` isn't a path (e.g. None; for no cache, use
            `make_client(cache=None)`).
    """

    def __init__(self, path: str | os.PathLike[str] = ':memory:') -> None:
        if not isinstance(path, str | os.PathLike):
            raise TypeError(f'path must be a path or ":memory:", not {path!r}; '
                            'for no cache, use make_client(cache=None)')
        self.path = os.path.expanduser(os.fspath(path))
        if self.path != ':memory:' and (directory := os.path.dirname(self.path)):
            os.makedirs(directory, exist_ok=True)
        # One connection, shared by the threads async clients use, with
        # a lock so only one uses it at a time.
        self._lock = threading.Lock()
        self._db = sqlite3.connect(self.path, timeout=_LOCK_TIMEOUT,
                                   check_same_thread=False)
        with self._lock, self._db:
            self._db.execute(
                'CREATE TABLE IF NOT EXISTS responses ('
                'key TEXT PRIMARY KEY, stored REAL NOT NULL, value BLOB NOT NULL)')

    def get(self, key: str) -> tuple[bytes, float] | None:
        with self._lock:
            row = self._db.execute(
                'SELECT value, stored FROM responses WHERE key = ?', (key,)).fetchone()
        return None if row is None else (bytes(row[0]), row[1])

    def set(self, key: str, value: bytes) -> None:
        with self._lock, self._db:
            self._db.execute(
                'INSERT OR REPLACE INTO responses (key, stored, value) VALUES (?, ?, ?)',
                (key, time.time(), value))

    def clear(self) -> None:
        """Remove every stored value, and make the file smaller."""
        with self._lock:
            with self._db:
                self._db.execute('DELETE FROM responses')
            self._shrink()

    def prune(self, days: float) -> int:
        """Remove the values stored more than `days` days ago, and make
        the file smaller.

        Clients ignore values older than their `cache_days`, but do not
        remove them, since other clients may accept older ones.

        Args:
            days: The age, in days, of the oldest values to keep.

        Returns:
            How many values were removed.

        Raises:
            ValueError: `days` isn't positive.
        """
        if not days > 0:
            raise ValueError(f'days must be positive, not {days}')
        with self._lock:
            with self._db:
                removed = self._db.execute(
                    'DELETE FROM responses WHERE stored < ?',
                    (time.time() - days * _DAY,)).rowcount
            if removed:
                self._shrink()
        return removed

    def _shrink(self) -> None:
        """Give the space of removed values back to the disk.  This
        rewrites the file, which needs room for a copy and that no other
        process is using it; otherwise SQLite reuses the space for new
        values.
        """
        try:
            self._db.execute('VACUUM')
        except sqlite3.OperationalError as e:
            _logger.warning('Could not make %s smaller: %s', self.path, e)

    def close(self) -> None:
        with self._lock:
            self._db.close()


# ---- What to cache, shared by the sync and async transports


class _Policy:
    """Which requests are answered from `cache`, and which responses are
    stored in it, for at most `max_age` seconds.  `owned` says whether
    the cache was made for the client, to be closed with it.  With
    `refresh`, responses stored before now are not used.
    """

    def __init__(self, cache: Cache, max_age: float, owned: bool,
                 refresh: bool = False) -> None:
        self.cache = cache
        self.max_age = max_age
        self.owned = owned
        self.oldest = time.time() if refresh else 0.0

    @staticmethod
    def key(request: httpx.Request) -> str | None:
        """The cache key for `request` (its URL, without the API key), or
        None if it isn't cached.
        """
        if request.method != 'GET':
            return None
        url = request.url
        if 'key' in url.params:
            url = url.copy_remove_param('key')
        return f'GET {url}'

    def lookup(self, key: str, request: httpx.Request) -> httpx.Response | None:
        """The cached response for `request`, if there's one fresh enough."""
        found = self.cache.get(key)
        if found is None or found[1] < max(self.oldest,
                                           time.time() - self.max_age):
            return None
        response = _decode(found[0], request)
        # Earlier versions stored error reports.
        return None if _is_unusable(response, request.url) else response

    @staticmethod
    def storable(response: httpx.Response) -> bool:
        cache_control = response.headers.get('cache-control', '').lower()
        return response.status_code == 200 and 'no-store' not in cache_control


def _reports_error(response: httpx.Response) -> bool:
    """Whether a read response is an ArcGIS error report: a JSON object
    with an object `error`, whatever its status.
    """
    body = response.content
    if len(body) > _MAX_ERROR_SIZE or b'"error"' not in body:
        return False
    try:
        doc = json.loads(body)
    except ValueError:
        return False
    return isinstance(doc, dict) and isinstance(doc.get('error'), dict)


def _is_web_page(response: httpx.Response, url: httpx.URL) -> bool:
    """Whether a read response is a web page, though `url` is not one's:
    a directory's (such as the Gazetteer files' listing) or an HTML
    file's.
    """
    return ('html' in response.headers.get('content-type', '').lower()
            and response.content[:1024].lstrip(b'\xef\xbb\xbf \t\r\n')[:1] == b'<'
            and not url.path.lower().endswith(('/', '.html', '.htm')))


def _is_unusable(response: httpx.Response, url: httpx.URL) -> bool:
    """Whether a read response to a request for `url` has something other
    than data, whatever its status.
    """
    return _reports_error(response) or _is_web_page(response, url)


def _encode(response: httpx.Response) -> bytes:
    """A read response's status, headers and (decoded) body, as bytes."""
    headers = [(k, v) for k, v in response.headers.multi_items()
               if k.lower() not in _TRANSFER_HEADERS]
    meta = json.dumps({'status': response.status_code,
                       'headers': headers}).encode()
    return len(meta).to_bytes(4, 'big') + meta + response.content


def _decode(value: bytes, request: httpx.Request) -> httpx.Response:
    size = int.from_bytes(value[:4], 'big')
    meta = json.loads(value[4:4 + size])
    headers = [(name, value) for name, value in meta['headers']]
    return httpx.Response(meta['status'], headers=headers,
                          content=value[4 + size:], request=request,
                          extensions={'from_cache': True})


# ---- Transports


class _CachingTransport(httpx.BaseTransport):
    """Answers requests from the cache, and sends the rest through
    `transport`, caching what `policy` allows.
    """

    def __init__(self, transport: httpx.BaseTransport, policy: _Policy) -> None:
        self.transport = transport
        self.policy = policy

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        key = self.policy.key(request)
        if key is not None and (hit := self.policy.lookup(key, request)):
            return hit
        response = self.transport.handle_request(request)
        if key is not None and self.policy.storable(response):
            response.read()
            if not _is_unusable(response, request.url):
                self.policy.cache.set(key, _encode(response))
        return response

    def close(self) -> None:
        self.transport.close()
        if self.policy.owned:
            self.policy.cache.close()


class _AsyncCachingTransport(httpx.AsyncBaseTransport):
    """See `_CachingTransport`.  The cache is used in worker threads, so
    it doesn't block the event loop.
    """

    def __init__(self, transport: httpx.AsyncBaseTransport, policy: _Policy) -> None:
        self.transport = transport
        self.policy = policy

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        key = self.policy.key(request)
        if key is not None and (
                hit := await asyncio.to_thread(self.policy.lookup, key, request)):
            return hit
        response = await self.transport.handle_async_request(request)
        if key is not None and self.policy.storable(response):
            await response.aread()
            if not _is_unusable(response, request.url):
                await asyncio.to_thread(self.policy.cache.set, key,
                                        _encode(response))
        return response

    async def aclose(self) -> None:
        await self.transport.aclose()
        if self.policy.owned:
            self.policy.cache.close()
