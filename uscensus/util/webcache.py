"""HTTP clients for Census services (`make_client`), and requests that
retry failures (`fetch`, `afetch`).

Every request the package makes goes through `fetch` or `afetch`, with
a client from `make_client`, which caches responses (see
`uscensus.util.cache`).
"""
import asyncio
import logging
import os
import time
from typing import Literal, overload

import httpx

from uscensus.util.cache import (
    Cache,
    SqliteCache,
    _AsyncCachingTransport,
    _CachingTransport,
    _Policy,
)
from uscensus.util.errors import (
    CensusError,
    CensusHTTPError,
    CensusKeyError,
    _connection_error,
)

_logger = logging.getLogger(__name__)


def _redacted_url(url: httpx.URL) -> httpx.URL:
    """Return `url` without the API key, for logging."""
    return url.copy_remove_param('key') if 'key' in url.params else url


# The host the API key (a client default param) is meant for.
API_HOST = 'api.census.gov'

# The pages the Census Data API redirects a request to when its key is
# missing or invalid, and what each means.
_KEY_ERROR_PAGES = {
    'missing_key.html': 'needs an API key',
    'invalid_key.html': 'rejected the API key',
}


def _build_request(client: httpx.Client | httpx.AsyncClient, url: str,
                   **kwargs) -> httpx.Request:
    """Build a GET request.  build_request (unlike constructing
    httpx.Request directly) merges in the client's default params,
    such as the Census Data API key; drop the key for other hosts
    (e.g. TIGERweb or www2.census.gov), which don't need it.
    """
    req = client.build_request('GET', url, **kwargs)
    if req.url.host != API_HOST and 'key' in req.url.params:
        req.url = req.url.copy_remove_param('key')
    return req


def _is_retryable(r: httpx.Response) -> bool:
    """Server errors and rate limiting may be transient; other client
    errors (bad variables, geographies, etc.) will not succeed on retry.
    """
    return r.status_code >= 500 or r.status_code == 429


def _check_response(r: httpx.Response) -> httpx.Response:
    """Log cache status and raise `CensusHTTPError` for an error
    response.  The message includes the server's error text (the
    Census API explains bad requests in the body) and omits the API key.
    Raise `CensusKeyError` when the Census Data API redirected the
    request to its page about a missing or invalid key.
    """
    url = _redacted_url(r.request.url)
    if r.extensions.get('from_cache'):
        _logger.debug(f'Cache hit for {url}')
    else:
        _logger.debug(f'Cache miss for {url}')
    page = r.url.path.rsplit('/', 1)[-1]
    if r.url.host == API_HOST and page in _KEY_ERROR_PAGES:
        original = _redacted_url(r.history[0].request.url) if r.history else url
        raise CensusKeyError(
            f'The Census Data API {_KEY_ERROR_PAGES[page]} (for url '
            f'{original}): sign up for one at '
            'https://api.census.gov/data/key_signup.html and pass it to '
            'make_client(key=...)')
    if r.is_error:
        raise CensusHTTPError(
            f'{r.status_code} {r.reason_phrase} for url {url}: '
            f'{r.text.strip()[:500]}',
            url=str(url), response=r)
    return r


# Seconds in a day, for cache_days.
_DAY = 24 * 60 * 60


@overload
def make_client(
        *,
        cache: str | os.PathLike[str] | Cache | None = None,
        key: str | None = None,
        cache_days: float = 30,
        max_connections: int = 10,
        sync: Literal[True] = True,
        transport: httpx.BaseTransport | None = None,
) -> httpx.Client: ...


@overload
def make_client(
        *,
        cache: str | os.PathLike[str] | Cache | None = None,
        key: str | None = None,
        cache_days: float = 30,
        max_connections: int = 10,
        sync: Literal[False],
        transport: httpx.AsyncBaseTransport | None = None,
) -> httpx.AsyncClient: ...


def make_client(
        *,
        cache: str | os.PathLike[str] | Cache | None = None,
        key: str | None = None,
        cache_days: float = 30,
        max_connections: int = 10,
        sync: bool = True,
        transport: httpx.BaseTransport | httpx.AsyncBaseTransport | None = None,
) -> httpx.Client | httpx.AsyncClient:
    """Create an httpx client for Census services, which caches responses.

    Census metadata and data change rarely, so caching avoids
    refetching them: successful responses are kept for `cache_days`
    days (see `uscensus.util.cache` for exactly what's kept).

    Args:
        cache: Where to cache responses: the path of an SQLite database
            file, e.g. `'census-cache.db'`, to keep the cache between
            sessions; `':memory:'` to keep it only as long as the
            client; a `Cache`, e.g. a `SqliteCache` to share between
            clients; or None not to cache.
        key: A Census Data API key
            (https://api.census.gov/data/key_signup.html).  It's added
            to requests to api.census.gov, and never sent to other
            hosts (TIGERweb, www2.census.gov, ...) or stored in the
            cache.  Data queries need one; the metadata documents (the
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

        client = make_client(cache='census-cache.db', key=api_key)
        ```
    """
    if not cache_days > 0:
        raise ValueError(f'cache_days must be positive, not {cache_days}')
    limits = httpx.Limits(max_connections=max_connections)
    policy = None
    if isinstance(cache, Cache):
        policy = _Policy(cache, cache_days * _DAY, owned=False)
    elif cache is not None:
        policy = _Policy(SqliteCache(cache), cache_days * _DAY, owned=True)
    params = {'key': key} if key else None
    if sync:
        if transport is None:
            transport = httpx.HTTPTransport(limits=limits)
        elif not isinstance(transport, httpx.BaseTransport):
            raise TypeError('transport is not an httpx.BaseTransport')
        if policy:
            transport = _CachingTransport(transport, policy)
        return httpx.Client(follow_redirects=True, params=params,
                            transport=transport)
    if transport is None:
        transport = httpx.AsyncHTTPTransport(limits=limits)
    elif not isinstance(transport, httpx.AsyncBaseTransport):
        raise TypeError('transport is not an httpx.AsyncBaseTransport')
    if policy:
        transport = _AsyncCachingTransport(transport, policy)
    return httpx.AsyncClient(follow_redirects=True, params=params,
                             transport=transport)


def _prepare(client: httpx.Client | httpx.AsyncClient, url: str,
             expected: type, mismatch: str, **kwargs) -> httpx.Request:
    """Check that `client` is an `expected` client, raising
    CensusError(mismatch) otherwise, and build the request.
    """
    _logger.debug(f'Fetching: {url}')
    if not isinstance(client, expected):
        raise CensusError(mismatch)
    return _build_request(client, url, **kwargs)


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
        retries: int = 3,
        **kwargs) -> httpx.Response:
    """Get a URL, retrying failures.

    The response comes from the client's cache when it has one.
    Connection errors, server errors (5xx) and rate limiting (429) are
    retried, waiting 1, 3, 9, ... seconds between attempts; other error
    responses, such as a request for an unknown variable, are raised at
    once.

    Args:
        client: An `httpx.AsyncClient`, usually from `make_client`,
            which adds the API key and caches responses.
        url: The URL to get.
        retries: How many attempts to make in all.
        **kwargs: More arguments for `httpx.AsyncClient.build_request`,
            e.g. `params`.

    Returns:
        The successful response.

    Raises:
        uscensus.util.CensusHTTPError: An error response (after the last
            retry, if it's retried).  The message includes the server's
            explanation from the response body, without the API key.
        uscensus.util.CensusConnectionError: A connection failure,
            timeout or unreadable response, after the last retry.
        uscensus.util.CensusKeyError: The Census Data API turned the
            request away for a missing or invalid key.
    """
    req = _prepare(client, url, httpx.AsyncClient,
                   'afetch needs an httpx.AsyncClient', **kwargs)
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
        retries: int = 3,
        **kwargs) -> httpx.Response:
    """Get a URL, retrying failures.

    The blocking version of `afetch`, which describes the arguments;
    `client` is an `httpx.Client`.
    """
    req = _prepare(client, url, httpx.Client,
                   'fetch needs an httpx.Client', **kwargs)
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
