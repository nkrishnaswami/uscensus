import asyncio
import logging
import time
from collections.abc import Sequence
from typing import Any, TypedDict, cast

import httpx
from httpx_caching import AsyncCachingTransport, CachingClient, SyncCachingTransport
from httpx_caching._heuristics import BaseHeuristic, ExpiresAfterHeuristic

from uscensus.util.datastores.datastore import AsyncDataStore, SyncDataStore
from uscensus.util.errors import CensusError

_logger = logging.getLogger(__name__)


def _redacted_url(url: httpx.URL) -> httpx.URL:
    """Return `url` without the API key, for logging."""
    return url.copy_remove_param('key') if 'key' in url.params else url


# The host the API key (a client default param) is meant for.
API_HOST = 'api.census.gov'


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
    """Log cache status and raise `httpx.HTTPStatusError` for an error
    response.  The message includes the server's error text (the
    Census API explains bad requests in the body) and omits the API key.
    """
    url = _redacted_url(r.request.url)
    if r.extensions.get('from_cache'):
        _logger.debug(f'Cache hit for {url}')
    else:
        _logger.debug(f'Cache miss for {url}')
    if r.is_error:
        raise httpx.HTTPStatusError(
            f'{r.status_code} {r.reason_phrase} for url {url}: '
            f'{r.text.strip()[:500]}',
            request=r.request, response=r)
    return r


def make_client(*,
                cache,
                key=None,
                heuristic=ExpiresAfterHeuristic(days=30),
                max_connections=10,
                sync=False,
                transport: httpx.AsyncBaseTransport | httpx.BaseTransport | None = None,
                ) -> httpx.AsyncClient | httpx.Client:
    """Create a caching httpx AsyncClient with the caller-specified
    datastore and optionally caching heuristic.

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
            raise TypeError('cache is not not a SyncDataStore')
        if transport:
            if not isinstance(transport, httpx.BaseTransport):
                raise TypeError('transport is not not a BaseTransport')
        return CachingClient(
            httpx.Client(**client_args, transport=cast(httpx.BaseTransport, transport)),
            **caching_client_args)
    if not isinstance(cache, AsyncDataStore):
        raise TypeError('cache is not not an AsyncDataStore')
    if transport:
        if not isinstance(transport, httpx.AsyncBaseTransport):
            raise TypeError('transport is not not an AsyncBaseTransport')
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


def _outcome(result: httpx.Response | httpx.HTTPError,
             attempt: int, retries: int) -> httpx.Response | None:
    """Decide what to do with the result of attempt `attempt` (from 0)
    of `retries`: return the response to give the caller, raise its
    error, or return None to retry after a delay of 3**attempt seconds.

    Requests fail transiently sometimes, so connection errors, server
    errors and rate limiting are retried; other client errors are not.
    """
    last = attempt == retries - 1
    if isinstance(result, httpx.HTTPError):
        if last:
            raise result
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
    """Caching wrapper around httpx to get a URL, check for
    errors, and return the response.

    The response is retrieved from and stored in the cache using the
    DataStore given to the caching client.  Connection errors, server
    errors and rate limiting are retried with exponential backoff.

    Arguments:
    ---------
      * url: URL to fetch.
      * session: caching httpx.AsyncClient for making API calls.
      * retries: number of attempts to make.
      * kwargs: additional arguments to `httpx.Client.build_request`

    Exceptions:
      * httpx.HTTPError on HTTP failure.

    """
    req = _prepare(url, session, AsyncCachingTransport, SyncCachingTransport,
                   'Async fetch with sync httpx client', **kwargs)
    for attempt in _attempts(retries):
        _log_attempt(req, attempt, retries)
        result: httpx.Response | httpx.HTTPError
        try:
            result = await session.send(req)
        except httpx.HTTPError as e:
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
    """See `afetch` for description of arguments and behavior."""
    req = _prepare(url, session, SyncCachingTransport, AsyncCachingTransport,
                   'Sync fetch with async httpx client', **kwargs)
    for attempt in _attempts(retries):
        _log_attempt(req, attempt, retries)
        result: httpx.Response | httpx.HTTPError
        try:
            result = session.send(req)
        except httpx.HTTPError as e:
            result = e
        if (response := _outcome(result, attempt, retries)) is not None:
            return response
        time.sleep(3**attempt)
    raise AssertionError('unreachable: the last attempt returns or raises')
