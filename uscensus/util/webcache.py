"""HTTP clients that cache responses, and requests that retry failures.

Every request the package makes goes through `fetch` or `afetch`, with
a client from `make_client`.
"""
import asyncio
import logging
import time
from collections.abc import Sequence
from typing import Any, TypedDict, cast

import httpx
from httpx_caching import AsyncCachingTransport, CachingClient, SyncCachingTransport
from httpx_caching._heuristics import BaseHeuristic, ExpiresAfterHeuristic

from uscensus.util.datastores.datastore import AsyncDataStore, SyncDataStore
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


def _build_request(session: httpx.Client | httpx.AsyncClient, url: str,
                   **kwargs) -> httpx.Request:
    """Build a GET request.  build_request (unlike constructing
    httpx.Request directly) merges in the client's default params,
    such as the Census Data API key; drop the key for other hosts
    (e.g. TIGERweb or www2.census.gov), which don't need it.
    """
    req = session.build_request('GET', url, **kwargs)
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


def make_client(*,
                cache,
                key=None,
                heuristic=ExpiresAfterHeuristic(days=30),
                max_connections=10,
                sync=False,
                transport: httpx.AsyncBaseTransport | httpx.BaseTransport | None = None,
                ) -> httpx.AsyncClient | httpx.Client:
    """Create an httpx client that caches responses in a datastore.

    Census metadata and data change rarely, so caching avoids
    refetching them; responses are kept for `heuristic`'s lifetime
    unless the server says otherwise.

    Args:
        cache: Where to cache responses: a `SyncDataStore` with
            `sync=True`, otherwise an `AsyncDataStore`.  For example,
            `SyncSqlAlchemyDataStore('sqlite:///census-cache.db')`
            keeps the cache between sessions, and
            `SyncSqlAlchemyDataStore('sqlite://')` keeps it in memory.
        key: A Census Data API key
            (https://api.census.gov/data/key_signup.html).  It's added
            to requests to api.census.gov, and never sent to other
            hosts (TIGERweb, www2.census.gov, ...).  Data queries need
            one; the metadata documents (the catalog, variables, ...)
            don't.
        heuristic: An httpx-caching heuristic deciding how long to keep
            responses that don't say; by default 30 days.
        max_connections: The most connections open at once.
        sync: Whether to create an `httpx.Client`, rather than an
            `httpx.AsyncClient`.
        transport: An httpx transport to send requests through, e.g. an
            `httpx.MockTransport` in tests: an `httpx.BaseTransport`
            with `sync=True`, otherwise an `httpx.AsyncBaseTransport`.

    Returns:
        An `httpx.Client` if `sync`, otherwise an `httpx.AsyncClient`.

    Raises:
        TypeError: `cache` or `transport` doesn't match `sync`.
    """
    params = None
    if key:
        params = {'key': key}
    class HttpxClientArgs(TypedDict):
        follow_redirects: bool
        params: dict[str, Any] | None
        limits: httpx.Limits

    class CachingClientArgs(TypedDict):
        cacheable_status_codes: Sequence[int]
        heuristic: BaseHeuristic
        cache: SyncDataStore | AsyncDataStore

    client_args: HttpxClientArgs = {
        'follow_redirects': True,
        'params': params,
        'limits': httpx.Limits(max_connections=max_connections),
    }
    caching_client_args: CachingClientArgs = {
        'cacheable_status_codes': (200, 203, 300, 301, 302, 308),
        'heuristic': heuristic,
        'cache': cache,
    }
    if sync:
        if not isinstance(cache, SyncDataStore):
            raise TypeError('cache is not a SyncDataStore')
        if transport:
            if not isinstance(transport, httpx.BaseTransport):
                raise TypeError('transport is not a BaseTransport')
        return CachingClient(
            httpx.Client(**client_args, transport=cast(httpx.BaseTransport, transport)),
            **caching_client_args)
    if not isinstance(cache, AsyncDataStore):
        raise TypeError('cache is not an AsyncDataStore')
    if transport:
        if not isinstance(transport, httpx.AsyncBaseTransport):
            raise TypeError('transport is not an AsyncBaseTransport')
    return CachingClient(
        httpx.AsyncClient(**client_args, transport=cast(httpx.AsyncBaseTransport, transport)),
        **caching_client_args)


def _prepare(url: str, session: httpx.Client | httpx.AsyncClient,
             expected: type, other: type, mismatch: str,
             **kwargs) -> httpx.Request:
    """Check that `session` is a caching client with an `expected`
    transport, raising CensusError(mismatch) for an `other` one, and
    build the request.
    """
    _logger.debug(f'Fetching: {url}')
    transport = session._transport  # noqa: SLF001
    if isinstance(transport, other):
        raise CensusError(mismatch)
    if not isinstance(transport, expected):
        raise CensusError('Caching not enabled in httpx client')
    return _build_request(session, url, **kwargs)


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
        # Log and drop the exception if we will retry the request.
        _logger.exception(result)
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
        url: str,
        session: httpx.AsyncClient,
        *,
        retries: int = 3,
        **kwargs) -> httpx.Response:
    """Get a URL with a client from `make_client`, retrying failures.

    The response comes from the client's cache when it has one.
    Connection errors, server errors (5xx) and rate limiting (429) are
    retried, waiting 1, 3, 9, ... seconds between attempts; other error
    responses, such as a request for an unknown variable, are raised at
    once.

    Args:
        url: The URL to get.
        session: An `httpx.AsyncClient` from `make_client`.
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
    req = _prepare(url, session, AsyncCachingTransport, SyncCachingTransport,
                   'Async fetch with sync httpx client', **kwargs)
    for attempt in _attempts(retries):
        _log_attempt(req, attempt, retries)
        result: httpx.Response | httpx.RequestError
        try:
            result = await session.send(req)
        except httpx.RequestError as e:
            result = e
        if (response := _outcome(result, attempt, retries)) is not None:
            return response
        await asyncio.sleep(3**attempt)
    raise AssertionError('unreachable: the last attempt returns or raises')


def fetch(
        url: str,
        session: httpx.Client,
        *,
        retries: int = 3,
        **kwargs) -> httpx.Response:
    """Get a URL with a client from `make_client`, retrying failures.

    The blocking version of `afetch`, which describes the arguments;
    `session` is an `httpx.Client`.
    """
    req = _prepare(url, session, SyncCachingTransport, AsyncCachingTransport,
                   'Sync fetch with async httpx client', **kwargs)
    for attempt in _attempts(retries):
        _log_attempt(req, attempt, retries)
        result: httpx.Response | httpx.RequestError
        try:
            result = session.send(req)
        except httpx.RequestError as e:
            result = e
        if (response := _outcome(result, attempt, retries)) is not None:
            return response
        time.sleep(3**attempt)
    raise AssertionError('unreachable: the last attempt returns or raises')
