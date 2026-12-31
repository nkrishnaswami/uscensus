"""The package's errors.

Every error the package raises about a Census service, or about how it
was set up, is a `CensusError`, so one `except CensusError` catches
them; mistakes in the arguments to a function are `ValueError` or
`TypeError`, as usual.

 * `CensusHTTPError`: a service answered with an error status, after
   any retries.
 * `CensusConnectionError`: a request got no usable answer (it couldn't
   connect, timed out, or the response couldn't be read), after any
   retries.
 * `CensusResponseError`: a service answered with a web page instead of
   data, e.g. because it is down for maintenance, after any retries.
 * `CensusKeyError`: the Census Data API turned a request away for a
   missing or invalid key.
 * `uscensus.geo.TigerWebError`: TIGERweb reported an error, or
   returned an unusable response.
 * `uscensus.data.query.NoMatchingGeoLevelError` (also a `ValueError`):
   no geography level matches a query's geographies.
 * `uscensus.data.BLSError`: the Bureau of Labor Statistics, the source
   of the price indexes in `uscensus.data.inflation`, refused a request
   or returned unreadable data.

The package makes its requests with httpx, but doesn't raise httpx's
errors: where one caused the error, it's the `__cause__`.
"""
import httpx


class CensusError(Exception):
    """The base class of the package's errors."""


class CensusHTTPError(CensusError):
    """A Census service answered with an error status, after any
    retries.

    The message has the service's explanation from the response body,
    without the API key.

    Args:
        message: The message.
        url: The URL requested, without the API key.
        response: The response.

    Attributes:
        url: The URL requested, without the API key.
        status_code: The response's status code, e.g. 400.
        response: The raw `httpx.Response`, for the details (headers,
            body).
    """

    # The keywords have defaults so the error pickles: pickling rebuilds
    # it from the message, then restores the attributes.
    def __init__(self, message: str, *, url: str = '',
                 response: httpx.Response | None = None) -> None:
        super().__init__(message)
        self.url = url
        self.status_code = (None if response is None
                            else response.status_code)
        self.response = response


class CensusConnectionError(CensusError):
    """A request to a Census service got no usable answer: it couldn't
    connect, timed out, or the response couldn't be read, after any
    retries.  The httpx error (e.g. `httpx.ReadTimeout`) is the
    `__cause__`.

    Args:
        message: The message.
        url: The URL requested, without the API key.

    Attributes:
        url: The URL requested, without the API key.
    """

    def __init__(self, message: str, *, url: str = '') -> None:
        super().__init__(message)
        self.url = url


class CensusResponseError(CensusError):
    """A Census service answered with a web page instead of data, though
    with a status that reports success, after any retries.  Services
    may do so while they are down for maintenance.

    Args:
        message: The message.
        url: The URL requested, without the API key.
        response: The response.

    Attributes:
        url: The URL requested, without the API key.
        response: The raw `httpx.Response`.
    """

    def __init__(self, message: str, *, url: str = '',
                 response: httpx.Response | None = None) -> None:
        super().__init__(message)
        self.url = url
        self.response = response


class CensusKeyError(CensusError):
    """The Census Data API turned a request away for a missing or
    invalid API key.
    """


def _connection_error(error: Exception, url: object,
                      attempts: int) -> CensusConnectionError:
    """The `CensusConnectionError` for an httpx error, to raise from it.

    Args:
        error: The httpx error.
        url: The URL requested, without the API key.
        attempts: How many attempts were made.
    """
    tries = '' if attempts == 1 else f' after {attempts} attempts'
    detail = str(error) or 'no details'
    return CensusConnectionError(
        f'{type(error).__name__} for url {url}{tries}: {detail}', url=str(url))
