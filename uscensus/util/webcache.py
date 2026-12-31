"""HTTP clients for Census services (`make_client`), and requests that
retry failures (`fetch`, `afetch`).

Every request the package makes goes through `fetch` or `afetch`, with
a client from `make_client`, which caches responses (see
`uscensus.util.cache`).
"""
import asyncio
import logging
import os
import re
import time
from typing import Literal, overload

import httpx

from uscensus.util.cache import (
    Cache,
    SqliteCache,
    _AsyncCachingTransport,
    _CachingTransport,
    _is_web_page,
    _Policy,
)
from uscensus.util.errors import (
    CensusError,
    CensusHTTPError,
    CensusKeyError,
    CensusResponseError,
    _connection_error,
)

_logger = logging.getLogger(__name__)


def _redacted_url(url: httpx.URL) -> httpx.URL:
    """Return `url` without the API key, for logging."""
    return url.copy_remove_param('key') if 'key' in url.params else url


# The host the API key is meant for.
API_HOST = 'api.census.gov'

# The hosts the package reads data from.  A web page from one of them,
# unless its URL is a page's, is a notice in place of the data.  Other
# hosts' pages are left to the caller.
_DATA_HOSTS = frozenset({
    API_HOST,
    'api.bls.gov',
    'geocoding.geo.census.gov',
    'lehd.ces.census.gov',
    'prd-tnm.s3.amazonaws.com',
    'tigerweb.geo.census.gov',
    'www2.census.gov',
})

# The pages the Census Data API redirects a request to when its key is
# missing or invalid, and what each means.
_KEY_ERROR_PAGES = {
    'missing_key.html': 'needs an API key',
    'invalid_key.html': 'rejected the API key',
}


def _build_request(client: httpx.Client | httpx.AsyncClient, url: str,
                   method: str = 'GET', **kwargs) -> httpx.Request:
    """Build a request.  build_request (unlike constructing
    httpx.Request directly) merges in the client's default params.  A
    client from `make_client` adds its key later (`_KeyTransport`), but
    another client's default params may have one: drop it for other
    hosts (e.g. TIGERweb or www2.census.gov), which don't need it.
    """
    req = client.build_request(method, url, **kwargs)
    if req.url.host != API_HOST and 'key' in req.url.params:
        req.url = req.url.copy_remove_param('key')
    return req


# An API key in the text of an error response, e.g. in a URL it repeats,
# which may be percent-encoded.
_KEY_IN_TEXT = re.compile(r'((?:\b|%3F|%26)key(?:=|%3D))[^&\s"\'<>]+', re.IGNORECASE)


def _error_text(r: httpx.Response) -> str:
    """The start of an error response's text, without any API key."""
    return _KEY_IN_TEXT.sub(r'\1[redacted]', r.text.strip())[:500]


def _key_page(r: httpx.Response) -> str | None:
    """What the Census Data API's page about a missing or invalid key
    means, if it redirected the request to one.
    """
    if r.url.host != API_HOST:
        return None
    return _KEY_ERROR_PAGES.get(r.url.path.rsplit('/', 1)[-1])


def _original_url(r: httpx.Response) -> httpx.URL:
    """The URL requested, before any redirects."""
    return r.history[0].request.url if r.history else r.request.url


def _is_notice(r: httpx.Response) -> bool:
    """Whether a successful response is a web page in place of data."""
    url = _original_url(r)
    # A directory's URL without its slash is redirected to the one with it.
    if r.url.path == f'{url.path}/':
        url = r.url
    return (r.is_success and url.host in _DATA_HOSTS and _is_web_page(r, url)
            and _key_page(r) is None)


def _is_retryable(r: httpx.Response) -> bool:
    """Server errors, rate limiting and maintenance pages may be
    transient; other client errors (bad variables, geographies, etc.)
    will not succeed on retry.
    """
    return r.status_code >= 500 or r.status_code == 429 or _is_notice(r)


def _check_response(r: httpx.Response) -> httpx.Response:
    """Log cache status and raise `CensusHTTPError` for an error
    response.  The message includes the server's error text (the
    Census API explains bad requests in the body) and omits the API key.
    Raise `CensusKeyError` when the Census Data API redirected the
    request to its page about a missing or invalid key, and
    `CensusResponseError` for a web page in place of data.
    """
    url = _redacted_url(r.request.url)
    if r.extensions.get('from_cache'):
        _logger.debug(f'Cache hit for {url}')
    else:
        _logger.debug(f'Cache miss for {url}')
    if (problem := _key_page(r)) is not None:
        original = _redacted_url(_original_url(r))
        raise CensusKeyError(
            f'The Census Data API {problem} (for url '
            f'{original}): sign up for one at '
            'https://api.census.gov/data/key_signup.html and pass it to '
            'make_client(key=...)')
    if r.is_error:
        raise CensusHTTPError(
            f'{r.status_code} {r.reason_phrase} for url {url}: '
            f'{_error_text(r)}',
            url=str(url), response=r)
    if _is_notice(r):
        url = _redacted_url(_original_url(r))
        raise CensusResponseError(
            f'A web page instead of data for url {url}; the service may be '
            f'down for maintenance: {_error_text(r)}',
            url=str(url), response=r)
    return r


# ---- The API key


def _with_key(request: httpx.Request, key: str) -> httpx.Request:
    """A copy of `request` with the API key if it's an https request to
    the Census Data API (and has none of its own), otherwise `request`.
    """
    url = request.url
    if url.scheme != 'https' or url.host != API_HOST or 'key' in url.params:
        return request
    return httpx.Request(request.method, url.copy_add_param('key', key),
                         headers=request.headers, stream=request.stream,
                         extensions=request.extensions)


class _KeyTransport(httpx.BaseTransport):
    """Adds the API key to requests as they're sent.

    The client's own request never has the key, so it isn't in httpx's
    logs (which have each request's URL), responses or errors, and isn't
    sent to other hosts, whoever makes the request.
    """

    def __init__(self, transport: httpx.BaseTransport, key: str) -> None:
        self.transport = transport
        self.key = key

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        return self.transport.handle_request(_with_key(request, self.key))

    def close(self) -> None:
        self.transport.close()


class _AsyncKeyTransport(httpx.AsyncBaseTransport):
    """See `_KeyTransport`."""

    def __init__(self, transport: httpx.AsyncBaseTransport, key: str) -> None:
        self.transport = transport
        self.key = key

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        return await self.transport.handle_async_request(
            _with_key(request, self.key))

    async def aclose(self) -> None:
        await self.transport.aclose()


# Seconds in a day, for cache_days.
_DAY = 24 * 60 * 60

# The environment variable naming the default cache file, or, when set
# but empty, turning the default cache off (as the tests do, so fake
# responses never reach a real cache).
CACHE_ENVIRONMENT_VARIABLE = 'USCENSUS_CACHE'

# The default cache file, when that variable is not set: in the home
# directory, so every session and notebook shares one.
DEFAULT_CACHE_PATH = '~/.uscensus-cache.db'


class _DefaultCache:
    """The type of `DEFAULT_CACHE`."""

    def __repr__(self) -> str:
        return 'DEFAULT_CACHE'


# `make_client`'s default `cache`: `default_cache_path()`, found when
# the client is made.
DEFAULT_CACHE = _DefaultCache()


def default_cache_path() -> str | None:
    """Return the cache file `make_client` uses by default.

    Returns:
        The path in the `USCENSUS_CACHE` environment variable (with `~`
        expanded), None if it is set but empty (no cache), or
        `~/.uscensus-cache.db` (expanded) if it is not set.
    """
    path = os.environ.get(CACHE_ENVIRONMENT_VARIABLE, DEFAULT_CACHE_PATH)
    return os.path.expanduser(path) if path else None


@overload
def make_client(
        *,
        cache: str | os.PathLike[str] | Cache | _DefaultCache | None = DEFAULT_CACHE,
        key: str | None = None,
        cache_days: float = 30,
        max_connections: int = 10,
        sync: Literal[True] = True,
        transport: httpx.BaseTransport | None = None,
) -> httpx.Client: ...


@overload
def make_client(
        *,
        cache: str | os.PathLike[str] | Cache | _DefaultCache | None = DEFAULT_CACHE,
        key: str | None = None,
        cache_days: float = 30,
        max_connections: int = 10,
        sync: Literal[False],
        transport: httpx.AsyncBaseTransport | None = None,
) -> httpx.AsyncClient: ...


def make_client(
        *,
        cache: str | os.PathLike[str] | Cache | _DefaultCache | None = DEFAULT_CACHE,
        key: str | None = None,
        cache_days: float = 30,
        max_connections: int = 10,
        sync: bool = True,
        transport: httpx.BaseTransport | httpx.AsyncBaseTransport | None = None,
) -> httpx.Client | httpx.AsyncClient:
    """Create an httpx client for Census services, which caches responses.

    Census metadata and data change rarely, so caching avoids
    refetching them: successful responses are kept for `cache_days`
    days (see `uscensus.util.cache` for exactly what's kept).  By
    default they are kept in `~/.uscensus-cache.db`, shared by every
    session, so repeating work (e.g. rerunning a notebook) sends few
    requests to the Census Bureau's shared services.

    Args:
        cache: Where to cache responses: by default, the file
            `default_cache_path()` gives (`~/.uscensus-cache.db`,
            unless the `USCENSUS_CACHE` environment variable names
            another file, or is empty for no cache); the path of
            another SQLite database file, e.g. `'census-cache.db'`;
            `':memory:'` to keep responses only as long as the client;
            a `Cache`, e.g. a `SqliteCache` to share between clients;
            or None not to cache.  For results newer than `cache_days`
            (e.g. soon after the Census Bureau corrects a release),
            pass a smaller `cache_days` or None.
        key: A Census Data API key
            (https://api.census.gov/data/key_signup.html).  It's added
            to https requests to api.census.gov as they're sent, and
            never sent to other hosts (TIGERweb, www2.census.gov, ...),
            logged or stored in the cache.  Data queries need one; the metadata documents (the
            catalog, variables, ...) don't.
        cache_days: How many days to keep responses.
        max_connections: The most connections open at once.
        sync: Whether to create an `httpx.Client` (True) or an
            `httpx.AsyncClient` (False).
        transport: An httpx transport to send requests through, e.g. an
            `httpx.MockTransport` in tests: an `httpx.BaseTransport`
            for an `httpx.Client`, otherwise an
            `httpx.AsyncBaseTransport`.  `max_connections` doesn't
            apply to it.

    Returns:
        An `httpx.Client` if `sync`, otherwise an `httpx.AsyncClient`.
        Closing it closes a cache it created from a path.

    Raises:
        TypeError: `transport` doesn't match `sync`.
        ValueError: `cache_days` isn't positive.

    Example:
        ```python
        from uscensus.util import make_client

        client = make_client(key=api_key)  # cached in ~/.uscensus-cache.db
        ```
    """
    if not cache_days > 0:
        raise ValueError(f'cache_days must be positive, not {cache_days}')
    if isinstance(cache, _DefaultCache):
        cache = default_cache_path()
    limits = httpx.Limits(max_connections=max_connections)
    policy = None
    if isinstance(cache, Cache):
        policy = _Policy(cache, cache_days * _DAY, owned=False)
    elif cache is not None:
        policy = _Policy(SqliteCache(cache), cache_days * _DAY, owned=True)
    if sync:
        if transport is None:
            transport = httpx.HTTPTransport(limits=limits)
        elif not isinstance(transport, httpx.BaseTransport):
            raise TypeError('transport is not an httpx.BaseTransport')
        if key:
            transport = _KeyTransport(transport, key)
        if policy:
            transport = _CachingTransport(transport, policy)
        return httpx.Client(follow_redirects=True, transport=transport)
    if transport is None:
        transport = httpx.AsyncHTTPTransport(limits=limits)
    elif not isinstance(transport, httpx.AsyncBaseTransport):
        raise TypeError('transport is not an httpx.AsyncBaseTransport')
    if key:
        transport = _AsyncKeyTransport(transport, key)
    if policy:
        transport = _AsyncCachingTransport(transport, policy)
    return httpx.AsyncClient(follow_redirects=True, transport=transport)


def _prepare(client: httpx.Client | httpx.AsyncClient, url: str,
             expected: type, mismatch: str, method: str,
             **kwargs) -> httpx.Request:
    """Check that `client` is an `expected` client, raising
    CensusError(mismatch) otherwise, and build the request.
    """
    _logger.debug(f'Fetching: {url}')
    if not isinstance(client, expected):
        raise CensusError(mismatch)
    return _build_request(client, url, method, **kwargs)


def _attempts(retries: int) -> range:
    """The attempt numbers for a request, from 0."""
    if retries < 1:
        raise ValueError(f'Invalid retries value {retries}')
    return range(retries)


def _outcome(result: httpx.Response | httpx.RequestError,
             attempt: int, retries: int) -> httpx.Response | None:
    """Decide what to do with the result of attempt `attempt` (from 0)
    of `retries`: return the response to give the caller, raise its
    error, or return None to retry after a delay of 3**attempt seconds.

    Requests fail transiently sometimes, so connection errors, server
    errors and rate limiting are retried; other client errors are not.
    """
    last = attempt == retries - 1
    if isinstance(result, httpx.RequestError):
        if last:
            # httpx gives the errors from sending their request.
            raise _connection_error(
                result, _redacted_url(result.request.url), retries) from result
        # Log and drop the exception if we will retry the request.  Not
        # _logger.exception: this isn't in an except block, so there's no
        # traceback to log.
        _logger.warning('%s for %s; retrying: %s', type(result).__name__,
                        _redacted_url(result.request.url), result)
        return None
    if last or not _is_retryable(result):
        return _check_response(result)
    if _is_notice(result):
        _logger.warning('A web page instead of data for %s; retrying',
                        _redacted_url(_original_url(result)))
    else:
        _logger.warning('HTTP request failed with status code %d; retrying',
                        result.status_code)
    return None


def _log_attempt(req: httpx.Request, attempt: int, retries: int) -> None:
    _logger.debug(f'Trying: attempt {attempt + 1}/{retries}: '
                  f'{_redacted_url(req.url)}')


async def afetch(
        client: httpx.AsyncClient,
        url: str,
        *,
        method: str = 'GET',
        retries: int = 3,
        **kwargs) -> httpx.Response:
    """Request a URL, retrying failures.

    The response to a GET comes from the client's cache when it has one;
    other requests (e.g. POST) are never cached.
    Connection errors, server errors (5xx), rate limiting (429) and web
    pages that a Census service sends in place of data are retried,
    waiting 1, 3, 9, ... seconds between attempts; other error
    responses, such as a request for an unknown variable, are raised at
    once.

    Args:
        client: An `httpx.AsyncClient`, usually from `make_client`,
            which adds the API key and caches responses.
        url: The URL to request.
        method: The HTTP method, e.g. `'GET'` or `'POST'`.
        retries: How many attempts to make in all.
        **kwargs: More arguments for `httpx.AsyncClient.build_request`,
            e.g. `params`, `json` or `headers`.

    Returns:
        The successful response.

    Raises:
        uscensus.util.CensusHTTPError: An error response (after the last
            retry, if it's retried).  The message includes the server's
            explanation from the response body, without the API key.
        uscensus.util.CensusConnectionError: A connection failure,
            timeout or unreadable response, after the last retry.
        uscensus.util.CensusResponseError: A Census service answered with
            a web page instead of data, after the last retry.
        uscensus.util.CensusKeyError: The Census Data API turned the
            request away for a missing or invalid key.
    """
    req = _prepare(client, url, httpx.AsyncClient,
                   'afetch needs an httpx.AsyncClient', method, **kwargs)
    for attempt in _attempts(retries):
        _log_attempt(req, attempt, retries)
        result: httpx.Response | httpx.RequestError
        try:
            result = await client.send(req)
        except httpx.RequestError as e:
            result = e
        if (response := _outcome(result, attempt, retries)) is not None:
            return response
        await asyncio.sleep(3**attempt)
    raise AssertionError('unreachable: the last attempt returns or raises')


def fetch(
        client: httpx.Client,
        url: str,
        *,
        method: str = 'GET',
        retries: int = 3,
        **kwargs) -> httpx.Response:
    """Request a URL, retrying failures.

    The blocking version of `afetch`, which describes the arguments;
    `client` is an `httpx.Client`.
    """
    req = _prepare(client, url, httpx.Client,
                   'fetch needs an httpx.Client', method, **kwargs)
    for attempt in _attempts(retries):
        _log_attempt(req, attempt, retries)
        result: httpx.Response | httpx.RequestError
        try:
            result = client.send(req)
        except httpx.RequestError as e:
            result = e
        if (response := _outcome(result, attempt, retries)) is not None:
            return response
        time.sleep(3**attempt)
    raise AssertionError('unreachable: the last attempt returns or raises')
