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


async def afetch(
        url: str,
        session: httpx.AsyncClient,
        *,
        retries: int = 3,
        **kwargs) -> httpx.Response:
    """Caching wrapper around httpx to get a URL, check for
    errors, and return the pickled reponse.

    The document will be retrieved and stored in the cached using the
    DataStore/Cache specified for the httpx CachingClient
    AsyncSession.

    Arguments:
    ---------
      * url: URL from which to fetch JSON resonse.
      * session: caching httpx.AsyncClient for making API calls.
      * retries: number of times to retry failed GETs.
      * kwargs: additional arguments to `httpx.get`

    Exceptions:
      * httpx.HTTPError on HTTP failure.
      * ValueError on JSON parse failure.

    """
    _logger.debug(f'Fetching: {url}')
    if isinstance(session._transport, SyncCachingTransport):  # noqa: SLF001
        raise CensusError('Async fetch with sync httpx client')
    if not isinstance(session._transport, AsyncCachingTransport):  # noqa: SLF001
        raise CensusError('Caching not enabled in httpx client')

    req = _build_request(session, url, **kwargs)
    # Requests fail transiently sometimes. We retry with backoff to
    # handle this.
    for retry in range(retries):
        last = retry == retries - 1
        _logger.debug(f'Trying: attempt {retry + 1}/{retries}: {_redacted_url(req.url)}')
        try:
            r = await session.send(req)
        except httpx.HTTPError as e:
            if last:
                raise
            # Log and drop the exception if we will retry the request.
            _logger.exception(e)
        else:
            if last or not _is_retryable(r):
                return _check_response(r)
            _logger.warning('HTTP request failed with status code %d; retrying',
                            r.status_code)
        await asyncio.sleep(3**retry)
    raise ValueError(f'Invalid retries value {retries}')


def fetch(
        url: str,
        session: httpx.Client,
        *,
        retries: int = 3,
        **kwargs) -> httpx.Response:
    """See `afetch` for description of arguments and behavior."""
    _logger.debug(f'Fetching: {url}')
    if isinstance(session._transport, AsyncCachingTransport):  # noqa: SLF001
        raise CensusError('Sync fetch with async httpx client')
    if not isinstance(session._transport, SyncCachingTransport):  # noqa: SLF001
        raise CensusError('Caching not enabled in httpx client')

    req = _build_request(session, url, **kwargs)
    # Requests fail transiently sometimes. We retry with backoff to
    # handle this.
    for retry in range(retries):
        last = retry == retries - 1
        _logger.debug(f'Trying: attempt {retry + 1}/{retries}: {_redacted_url(req.url)}')
        try:
            r = session.send(req)
        except httpx.HTTPError as e:
            if last:
                raise
            # Log and drop the exception if we will retry the request.
            _logger.exception(e)
        else:
            if last or not _is_retryable(r):
                return _check_response(r)
            _logger.warning('HTTP request failed with status code %d; retrying',
                            r.status_code)
        time.sleep(3**retry)
    raise ValueError(f'Invalid retries value {retries}')
