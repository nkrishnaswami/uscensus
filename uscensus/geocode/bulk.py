"""Geocode many addresses with the Census Geocoder's batch service.

`CensusBulkGeocoder` sends addresses to the
[batch geocoder](https://geocoding.geo.census.gov/geocoder/Geocoding_Services_API.html)
in chunks, concurrently, and saves each chunk's results with a
`Persister` as they arrive: `FilePersister` writes CSV files, and
`SqlAlchemyPersister` writes a database table.  `to_geodataframe`
turns the results into a GeoDataFrame of points.

Attributes:
    CENSUS_GEO_COLNAMES: The columns of the geocoder's results, in
        order.
    DEFAULT_TIMEOUT: The timeouts of the client `CensusBulkGeocoder`
        creates.
"""
import asyncio
import csv
import glob
import logging
import os
import os.path
import time
from abc import ABC, abstractmethod
from collections.abc import Iterable, Mapping
from concurrent.futures import ThreadPoolExecutor, as_completed
from io import BytesIO, StringIO
from itertools import islice
from typing import Any

import geopandas as gpd
import httpx
import pandas as pd
import shapely
import sqlalchemy

from uscensus.util.errors import CensusHTTPError, _connection_error
from uscensus.util.webcache import (
    _asks_too_long,
    _requested_wait_note,
    _user_agent,
    _wait,
)

_logger = logging.getLogger(__name__)

# The results' columns.  The service answers with a CSV file without a
# header; the names follow the single-request geocoder's
# (`uscensus.geocode.single`).  KEY and INPUT_ADDRESS echo the request;
# MATCH_STATUS is Match, No_Match or Tie; MATCH_TYPE is Exact or
# Non_Exact; LON_LAT is "lon,lat" (see `parse_lonlat`); TIGER_LINE_ID and
# SIDE locate the address on its street segment; STATE, COUNTY, TRACT
# and BLOCK are the codes of the census block it's in.
CENSUS_GEO_COLNAMES = [
    'KEY',
    'INPUT_ADDRESS',
    'MATCH_STATUS',
    'MATCH_TYPE',
    'MATCHED_ADDRESS',
    'LON_LAT',
    'TIGER_LINE_ID',
    'SIDE',
    'STATE',
    'COUNTY',
    'TRACT',
    'BLOCK',
]

# Timeouts for the client the geocoder creates.  The service answers a
# whole batch at once, at roughly 10ms per address (about 10s for the
# default 1000-address chunk, and more when it is busy), so allow a
# long read; httpx's 5s default fails every full-size chunk.
DEFAULT_TIMEOUT = httpx.Timeout(30.0, read=600.0)

CENSUS_GEO_DTYPES = {
    'KEY': str,
    'TIGER_LINE_ID': str,
    'STATE': str,
    'COUNTY': str,
    'TRACT': str,
    'BLOCK': str,
}


def chunker(n, iterable: Iterable) -> Iterable[list]:
    iterable = iter(iterable)
    return iter(lambda: list(islice(iterable, n)), [])


Row4 = tuple[str, str, str, str]
Row5 = tuple[str, str, str, str, str]


def _select_columns(df: pd.DataFrame, columns: Row4 | Row5) -> Iterable[Any]:
    """Extract key, street, city, state and ZIP columns from a DataFrame
    as row tuples.  See `CensusBulkGeocoder.ageocode_df`.
    """
    if len(columns) == 4:
        return df.loc[:, list(columns)].itertuples()
    elif len(columns) == 5:
        return df.loc[:, list(columns)].itertuples(index=False)
    raise ValueError('len(columns) is neither 4 or 5')


class Persister(ABC):
    """Where `CensusBulkGeocoder` saves results as chunks finish, so a
    long run's progress isn't only in memory.

    A persister is a context manager; leaving the `with` block calls
    `close`.
    """

    @abstractmethod
    def prepare(self, cols: list[str], dtypes: Mapping[str, type[str]]) -> None:
        """Get ready to save rows with these columns.

        Args:
            cols: The column names, in order.
            dtypes: The pandas dtype of each column read back as other
                than the default.
        """

    @abstractmethod
    def save_chunk(self, rows: Iterable[Mapping[str, Any]]) -> None:
        """Save one chunk's rows.

        Args:
            rows: The rows, as mappings from column name to value.
        """

    @abstractmethod
    def finish(self) -> pd.DataFrame:
        """Combine the saved chunks.

        Returns:
            The rows saved since `begin_run`, or since `prepare` if it
            has not been called.
        """

    def begin_run(self) -> None:
        """Leave the rows saved so far out of what `finish` returns.

        `CensusBulkGeocoder` calls this when it is used again, so that
        each call returns only its own results; the earlier ones stay
        saved.  By default it does nothing, so a persister that does not
        implement it returns the earlier results too.
        """

    def close(self) -> None:
        """Release any resources the persister holds."""

    def __enter__(self):
        return self

    def __exit__(self, *exc_info) -> None:
        self.close()


class FilePersister(Persister):
    """Saves each chunk to its own CSV file, then combines them into one
    final CSV file.

    Args:
        chunk_template: A filename template with one `{}` field for
            the chunk number, e.g. `'parts/part-{}.csv'`.  `prepare`
            deletes files matching the template, so an earlier run's
            chunks aren't merged into this run's output.
        path: The filename of the combined CSV file, which has the
            results of every run since `prepare`.

    Missing directories in either path are created.
    """

    temp: str
    final: str
    cols: list[str]
    dtypes: Mapping[str, type[str]]
    idx: int
    start: int

    def __init__(self, chunk_template: str, path: str) -> None:
        self.temp = chunk_template
        self.final = path
        self.idx = 0
        self.start = 0
        for filename in (self.temp, self.final):
            if directory := os.path.dirname(filename):
                os.makedirs(directory, exist_ok=True)

    def _parts(self) -> list[str]:
        """The files matching the template, whose own characters are
        literal (a directory named "run[1]" isn't a pattern).
        """
        return glob.glob(glob.escape(self.temp).format('*'))

    def prepare(self, cols: list[str], dtypes: Mapping[str, type[str]]) -> None:
        self.cols = cols
        self.dtypes = dtypes
        # Remove chunks left by an earlier run, which finish
        # would otherwise merge into this run's output.
        for stale in self._parts():
            os.remove(stale)
        self.idx = 0
        self.start = 0

    def begin_run(self) -> None:
        self.start = self.idx

    def save_chunk(self, rows: Iterable[Mapping[str, Any]]) -> None:
        with open(self.temp.format(f'{self.idx:04}'), 'w') as f:
            wr = csv.DictWriter(f, fieldnames=self.cols)
            wr.writerows(rows)
        self.idx += 1

    def finish(self) -> pd.DataFrame:
        header = ','.join(self.cols) + '\n'
        with open(self.final, 'w') as f:
            f.write(header)
            for fn in sorted(self._parts()):
                # csv.DictWriter ends every row, so the parts join
                # cleanly.
                with open(fn) as part:
                    f.write(part.read())
        if not self.start:
            return pd.read_csv(self.final, dtype=self.dtypes)
        run = StringIO()
        run.write(header)
        for idx in range(self.start, self.idx):
            with open(self.temp.format(f'{idx:04}')) as part:
                run.write(part.read())
        run.seek(0)
        return pd.read_csv(run, dtype=self.dtypes)


class SqlAlchemyPersister(Persister):
    """Saves results to a database table, with every column stored as a
    string.

    Args:
        connstr: A SQLAlchemy database URL, e.g.
            `'sqlite:///geocoded.db'`, or `'sqlite://'` for an
            in-memory database.
        table: The table name.  The table is created if it doesn't
            exist, and rows are added to any already in it.
        extend_existing: Passed to `sqlalchemy.Table`: whether to
            redefine a table already in the reflected metadata.
    """

    connstr: str
    engine: sqlalchemy.engine.Engine
    tablename: str
    extend_existing: bool
    table: sqlalchemy.Table | None
    cols: list[str] | None
    dtypes: Mapping[str, type[str]] | None
    run: list[dict[str, Any]] | None

    def __init__(self,
                 connstr: str,
                 table: str,
                 extend_existing: bool = False,
                 ) -> None:
        self.connstr = connstr
        self.engine = sqlalchemy.create_engine(self.connstr)
        self.tablename = table
        self.extend_existing = extend_existing
        self.table = None
        self.cols = None
        self.dtypes = None
        # The rows saved since begin_run: a table does not record which
        # run its rows are from.
        self.run = None

    def prepare(self, cols: list[str], dtypes: Mapping[str, type[str]]) -> None:
        self.cols = cols
        self.dtypes = dtypes
        self.run = None
        with self.engine.begin() as conn:
            md = sqlalchemy.MetaData()
            md.reflect(bind=conn)
            self.table = sqlalchemy.Table(
                self.tablename,
                md,
                *(
                    sqlalchemy.Column(
                        col, sqlalchemy.String,
                    )
                    for col in self.cols
                ),
                extend_existing=self.extend_existing,
            )
            md.create_all(bind=conn)

    def save_chunk(self, rows: Iterable[Mapping[str, Any]]) -> None:
        if self.table is None or self.cols is None:
            raise ValueError('prepare() has not been called')
        # Keep only the table's columns (csv.DictReader puts any extra
        # fields under a None key).
        cols = self.cols
        values = [{col: row.get(col) for col in cols} for row in rows]
        if not values:
            return
        with self.engine.begin() as conn:
            # SQLAlchemy 2 takes the rows as a single list ("executemany").
            conn.execute(self.table.insert(), values)
        if self.run is not None:
            self.run += values

    def begin_run(self) -> None:
        self.run = []

    def finish(self) -> pd.DataFrame:
        """Return the rows saved, as strings.

        Returns:
            The rows saved since `begin_run`; or if it has not been
            called, every row in the table, including any it held before
            `prepare`.
        """
        if self.table is None:
            raise ValueError('prepare() has not been called')
        if self.run is not None:
            return pd.DataFrame(self.run, columns=self.cols, dtype=object)
        return pd.read_sql(
            self.table.select(),
            self.engine,
        )

    def close(self) -> None:
        """Dispose of the database engine and its connections.  An
        in-memory database (e.g. "sqlite://") is discarded.
        """
        self.engine.dispose()


class CensusBulkGeocoder:
    """Geocode many addresses with the Census Geocoder's batch service.

    Addresses are sent in chunks of `chunksize`, up to `concurrency` at
    a time.  The service matches each address to a street segment and
    returns its standardized form, longitude and latitude, and Census
    state, county, tract and block.  Its documentation allows up to
    10,000 addresses per batch.

    Each chunk's results are saved with `persister` as it finishes; the
    `geocode_*` methods return them all once every chunk is done.  A
    geocoder can be used again: each call returns only its own results,
    and the persister's file or table collects those of every call.

    Args:
        persister: Where to save results as chunks finish.
        endpoint: The batch service's URL.
        benchmark: The address data to match against; see the service's
            documentation for others.
        vintage: The vintage of the Census geographies returned.
        chunksize: Addresses per request.
        concurrency: The most requests in flight at once.
        timeout: Timeouts for the HTTP client the geocoder creates:
            seconds, an `httpx.Timeout`, or None for no limit.  The
            service takes about 10-20 seconds per 1,000 addresses.

    Example:
        ```python
        with SqlAlchemyPersister('sqlite://', 'geocoded') as persister:
            geocoder = CensusBulkGeocoder(persister)
            results = geocoder.geocode_df(
                addresses, ['id', 'street', 'city', 'state', 'zip'])
        ```
    """

    BATCH_ENDPOINT = ('https://geocoding.geo.census.gov/geocoder/' +
                       'geographies/addressbatch')

    def __init__(
        self,
        persister: Persister,
        endpoint: str = BATCH_ENDPOINT,
        benchmark: str = 'Public_AR_Current',
        vintage: str = 'Current_Current',
        chunksize: int = 1000,
        concurrency: int = 10,
        timeout: httpx.Timeout | float | None = DEFAULT_TIMEOUT,
    ) -> None:
        self.persister = persister
        self.endpoint = endpoint
        self.benchmark = benchmark
        self.vintage = vintage
        self.chunksize = chunksize
        self.concurrency = concurrency
        self.timeout = timeout
        self._used = False
        # set headers
        self.persister.prepare(
            CENSUS_GEO_COLNAMES,
            CENSUS_GEO_DTYPES,
        )

    def _requests(
        self,
        rows: Iterable[Iterable[Any]],
        client: httpx.Client | httpx.AsyncClient,
    ) -> list[httpx.Request]:
        """A batch request for each chunk of `rows`."""
        requests = []
        for idx, chunk in enumerate(chunker(self.chunksize, rows)):
            _logger.debug('Chunk %d: geocoding %d addresses', idx, len(chunk))
            sio = StringIO()
            csv.writer(sio).writerows(chunk)
            body = sio.getvalue().rstrip().encode('utf-8')
            requests.append(client.build_request(
                'POST',
                self.endpoint,
                params={'benchmark': self.benchmark, 'vintage': self.vintage},
                files={'addressFile': ('Addresses.csv', BytesIO(body),
                                       'text/csv')}))
        return requests

    def _begin_run(self) -> None:
        """Leave earlier calls' rows out of the results of this one."""
        if self._used:
            self.persister.begin_run()
        self._used = True

    def _client_settings(self) -> dict[str, Any]:
        """The settings of a client the geocoder creates."""
        return {'limits': httpx.Limits(max_connections=self.concurrency),
                'timeout': self.timeout,
                'headers': {'User-Agent': _user_agent()}}

    def geocode_rows(
            self,
            rows: Iterable[Iterable[Any]],
            *,
            retries: int = 3,
            client: httpx.Client | None = None,
    ) -> pd.DataFrame:
        """Geocode addresses given as rows.

        Up to `concurrency` chunks are sent at once, from a pool of
        threads; each chunk's results are saved (on the calling thread)
        as it finishes.  Failed chunks, whether from an error response
        or a transport error such as a timeout, are retried up to
        `retries` times, waiting about 5, 20, 60, 60, ... seconds between
        tries, or longer if the service asks for it (but not for more
        than 60 seconds: its error is raised instead).

        Args:
            rows: Each address as (key, street, city, state, ZIP), where
                the key is a unique identifier and the ZIP code a string
                (it may be empty).
            retries: How many times to retry a failed chunk.
            client: An `httpx.Client` to use, which keeps its own
                timeouts and stays open.  By default the geocoder
                creates one with the constructor's `timeout` and closes
                it when done.  Make one from `uscensus.util.make_client`
                with `timeout=600`, since a chunk can take minutes when
                the service is busy.

        Returns:
            The results, one row per address, with the columns in
            `CENSUS_GEO_COLNAMES`.  The first call with a
            `SqlAlchemyPersister` whose table already had rows returns
            those too.

        Raises:
            uscensus.util.CensusHTTPError: A chunk still got an error
                response after `retries` retries.
            uscensus.util.CensusConnectionError: A chunk still got no
                usable answer (it failed to connect or timed out) after
                `retries` retries.
            ValueError: `retries` is negative.
            TypeError: `client` isn't an `httpx.Client`.
        """
        _check_arguments(retries, client, httpx.Client, 'geocode_rows')
        if client is not None:
            return self._geocode_rows(rows, retries, client)
        # Close the client we create; a caller's client is theirs to close.
        with httpx.Client(**self._client_settings()) as owned:
            return self._geocode_rows(rows, retries, owned)

    def _geocode_rows(self, rows: Iterable[Iterable[Any]], retries: int,
                      client: httpx.Client) -> pd.DataFrame:
        requests = self._requests(rows, client)
        self._begin_run()
        with ThreadPoolExecutor(max_workers=self.concurrency) as pool:
            futures = [pool.submit(_send_chunk, client, chunkno, request,
                                   retries)
                       for chunkno, request in enumerate(requests)]
            try:
                for done in as_completed(futures):
                    self.persister.save_chunk(done.result())
            except BaseException:
                # Don't send the chunks still waiting for a thread.
                pool.shutdown(cancel_futures=True)
                raise
        return self.persister.finish()

    async def ageocode_rows(
            self,
            rows: Iterable[Iterable[Any]],
            *,
            retries: int = 3,
            client: httpx.AsyncClient | None = None,
    ) -> pd.DataFrame:
        """Geocode addresses given as rows asynchronously.

        See `geocode_rows`; `client` is an `httpx.AsyncClient`, and the
        chunks are sent concurrently on the event loop.
        """
        _check_arguments(retries, client, httpx.AsyncClient, 'ageocode_rows')
        if client is not None:
            return await self._ageocode_rows(rows, retries, client)
        async with httpx.AsyncClient(**self._client_settings()) as owned:
            return await self._ageocode_rows(rows, retries, owned)

    async def _ageocode_rows(self, rows: Iterable[Iterable[Any]],
                             retries: int,
                             client: httpx.AsyncClient) -> pd.DataFrame:
        requests = self._requests(rows, client)
        self._begin_run()
        for done in asyncio.as_completed(
                [_asend_chunk(client, chunkno, request, retries)
                 for chunkno, request in enumerate(requests)]):
            self.persister.save_chunk(await done)
        return self.persister.finish()

    def geocode_cols(
            self,
            key: Iterable[str] | Iterable[int],
            street: Iterable[str],
            city: Iterable[str],
            state: Iterable[str],
            zip_code: Iterable[str],
            *,
            retries: int = 3,
            client: httpx.Client | None = None,
    ) -> pd.DataFrame:
        """Geocode addresses given as separate columns.

        Args:
            key: Unique identifiers.
            street: Street addresses.
            city: City names.
            state: State abbreviations.
            zip_code: ZIP codes, as strings.
            retries: As for `geocode_rows`.
            client: As for `geocode_rows`.

        Returns:
            The results, as for `geocode_rows`.
        """
        return self.geocode_rows(
            zip(key, street, city, state, zip_code, strict=False),
            retries=retries, client=client)

    async def ageocode_cols(
            self,
            key: Iterable[str] | Iterable[int],
            street: Iterable[str],
            city: Iterable[str],
            state: Iterable[str],
            zip_code: Iterable[str],
            *,
            retries: int = 3,
            client: httpx.AsyncClient | None = None,
    ) -> pd.DataFrame:
        """See `geocode_cols`."""
        return await self.ageocode_rows(
            zip(key, street, city, state, zip_code, strict=False),
            retries=retries, client=client)

    def geocode_df(
            self,
            df: pd.DataFrame,
            columns: Row4 | Row5,
            *,
            retries: int = 3,
            client: httpx.Client | None = None,
    ) -> pd.DataFrame:
        """Geocode the addresses in a DataFrame.

        Args:
            df: The addresses.
            columns: The names of 5 columns: unique key, street, city,
                state and ZIP code (as strings); or of 4, without the
                key, to use the index as the key.
            retries: As for `geocode_rows`.
            client: As for `geocode_rows`.

        Returns:
            The results, as for `geocode_rows`.

        Raises:
            ValueError: `columns` doesn't name 4 or 5 columns.
        """
        return self.geocode_rows(_select_columns(df, columns),
                                 retries=retries, client=client)

    async def ageocode_df(
            self,
            df: pd.DataFrame,
            columns: Row4 | Row5,
            *,
            retries: int = 3,
            client: httpx.AsyncClient | None = None,
    ) -> pd.DataFrame:
        """See `geocode_df`."""
        return await self.ageocode_rows(_select_columns(df, columns),
                                        retries=retries, client=client)


# Sending a chunk, shared by the blocking and async methods.

def _check_arguments(retries: int, client: object, client_type: type,
                     method: str) -> None:
    if retries < 0:
        raise ValueError(f'Invalid retries value {retries}')
    if client is not None and not isinstance(client, client_type):
        raise TypeError(f'{method} needs an {client_type.__module__}.'
                        f'{client_type.__name__}')


def _log_attempt(chunkno: int, attempt: int, retries: int) -> None:
    if attempt:
        _logger.info('Retrying chunk %d... %d of %d', chunkno, attempt,
                     retries)


def _outcome(result: httpx.Response | httpx.RequestError,
             request: httpx.Request, chunkno: int, attempt: int,
             retries: int) -> list[dict[str, Any]] | None:
    """Decide what to do with attempt `attempt` (from 0) to send chunk
    `chunkno`: return its rows to save, raise its error after the last
    retry (or if the service asks for a long wait), or return None to
    retry after the delay that `_wait` gives.
    """
    if isinstance(result, httpx.RequestError):
        _logger.warning('Failed request for chunk %d: %s: %s', chunkno,
                        type(result).__name__, result)
        if attempt >= retries:
            raise _connection_error(result, request.url,
                                    retries + 1) from result
        return None
    _logger.debug('Finished request for chunk %d: status %d', chunkno,
                  result.status_code)
    if result.is_success:
        return list(csv.DictReader(StringIO(result.text),
                                   fieldnames=CENSUS_GEO_COLNAMES))
    _logger.warning('Failed request for chunk %d: status_code=%d', chunkno,
                    result.status_code)
    if attempt >= retries or _asks_too_long(result):
        # Don't silently return results missing this chunk.
        raise CensusHTTPError(
            f'{result.status_code} {result.reason_phrase} for chunk '
            f'{chunkno} after {attempt + 1} '
            f'{"attempts" if attempt else "attempt"}'
            f'{_requested_wait_note(result)}: '
            f'{result.text.strip()[:500]}',
            url=str(result.request.url), response=result)
    return None


def _send_chunk(client: httpx.Client, chunkno: int, request: httpx.Request,
                retries: int) -> list[dict[str, Any]]:
    for attempt in range(retries + 1):
        _log_attempt(chunkno, attempt, retries)
        result: httpx.Response | httpx.RequestError
        try:
            result = client.send(request)
        except httpx.RequestError as exc:
            result = exc
        if (rows := _outcome(result, request, chunkno, attempt,
                             retries)) is not None:
            return rows
        time.sleep(_wait(result, attempt))
    raise AssertionError('unreachable: the last attempt returns or raises')


async def _asend_chunk(client: httpx.AsyncClient, chunkno: int,
                       request: httpx.Request,
                       retries: int) -> list[dict[str, Any]]:
    for attempt in range(retries + 1):
        _log_attempt(chunkno, attempt, retries)
        result: httpx.Response | httpx.RequestError
        try:
            result = await client.send(request)
        except httpx.RequestError as exc:
            result = exc
        if (rows := _outcome(result, request, chunkno, attempt,
                             retries)) is not None:
            return rows
        await asyncio.sleep(_wait(result, attempt))
    raise AssertionError('unreachable: the last attempt returns or raises')


def _to_point(x: Any) -> Any:
    # pandas-stubs' `Series.apply` overloads don't cover custom return
    # types like `shapely.Point`, so this is annotated `Any` rather
    # than the more precise `list[str] | float`/`Point` it actually is.
    # An unmatched address has NaN (truthy) or '' rather than a pair.
    if isinstance(x, list) and len(x) == 2 and all(x):
        return shapely.geometry.Point(float(x[0]), float(x[1]))
    return None


def parse_lonlat(series: pd.Series) -> pd.Series:
    """Turn the geocoder's "lon,lat" strings into points.

    Args:
        series: A `LON_LAT` column.

    Returns:
        A shapely `Point` for each matched address, and None for each
        unmatched one.
    """
    return series.str.split(',').apply(_to_point)


def to_geodataframe(df: pd.DataFrame) -> gpd.GeoDataFrame:
    """Turn geocoder results into a GeoDataFrame of points.

    Args:
        df: Results from `CensusBulkGeocoder`.

    Returns:
        The results, with each address's location as its geometry
        (empty for unmatched addresses).  The coordinates are longitude
        and latitude in NAD83, but no CRS is set.

    Raises:
        ValueError: `df` has no `LON_LAT` column.
    """
    if 'LON_LAT' not in df.columns:
        raise ValueError('DataFrame has no LON_LAT column.')
    return gpd.GeoDataFrame(df, geometry=parse_lonlat(df['LON_LAT']))
