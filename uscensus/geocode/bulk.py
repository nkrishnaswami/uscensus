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
import functools
import glob
import inspect
import logging
import os
import os.path
from abc import ABC, abstractmethod
from collections.abc import Callable, Coroutine, Iterable, Mapping
from io import BytesIO, StringIO
from itertools import islice
from typing import Any, Concatenate, ParamSpec, TypeVar

import geopandas as gpd
import httpx
import pandas as pd
import shapely
import sqlalchemy

from uscensus.util.errors import CensusHTTPError, _connection_error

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


P = ParamSpec('P')
R = TypeVar('R')


def _sync_variant(
    async_method: Callable[Concatenate[Any, P], Coroutine[Any, Any, R]],
) -> Callable[Concatenate[Any, P], R]:
    """Derive a blocking counterpart from an async instance method,
    named without its `async_` prefix, with its docstring and a note
    on running it.

    Runs the coroutine to completion via `asyncio.run`, so the
    resulting method cannot be called from a thread that already has a
    running event loop.
    """
    @functools.wraps(async_method)
    def wrapper(self, *args: P.args, **kwargs: P.kwargs) -> R:
        return asyncio.run(async_method(self, *args, **kwargs))

    async_name = async_method.__name__
    name = async_name.removeprefix('a')
    wrapper.__name__ = name
    wrapper.__qualname__ = async_method.__qualname__.replace(async_name, name)
    if async_method.__doc__:
        summary, _, rest = inspect.cleandoc(async_method.__doc__).partition('\n')
        wrapper.__doc__ = (
            f'{summary.replace(" asynchronously", "")}\n{rest}\n\n'
            f'This method runs `{async_name}` with `asyncio.run`, so it can\'t\n'
            'be called where an event loop is already running, such as in a\n'
            f'Jupyter notebook: `await` `{async_name}` there instead.\n')
    return wrapper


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
            All the rows saved since `prepare`.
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
        path: The filename of the combined CSV file.

    Missing directories in either path are created.
    """

    temp: str
    final: str
    cols: list[str]
    dtypes: Mapping[str, type[str]]
    idx: int

    def __init__(self, chunk_template: str, path: str) -> None:
        self.temp = chunk_template
        self.final = path
        self.idx = 0
        for filename in (self.temp, self.final):
            if directory := os.path.dirname(filename):
                os.makedirs(directory, exist_ok=True)

    def prepare(self, cols: list[str], dtypes: Mapping[str, type[str]]) -> None:
        self.cols = cols
        self.dtypes = dtypes
        # Remove chunks left by an earlier run, which finish
        # would otherwise merge into this run's output.
        for stale in glob.glob(self.temp.format('*')):
            os.remove(stale)
        self.idx = 0

    def save_chunk(self, rows: Iterable[Mapping[str, Any]]) -> None:
        with open(self.temp.format(f'{self.idx:04}'), 'w') as f:
            wr = csv.DictWriter(f, fieldnames=self.cols)
            wr.writerows(rows)
        self.idx += 1

    def finish(self) -> pd.DataFrame:
        with open(self.final, 'w') as f:
            f.write(','.join(self.cols))
            f.write('\n')
            for fn in sorted(glob.glob(self.temp.format('*'))):
                # csv.DictWriter ends every row, so the parts join
                # cleanly.
                with open(fn) as part:
                    f.write(part.read())
        return pd.read_csv(
            self.final,
            dtype=self.dtypes,
        )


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

    def prepare(self, cols: list[str], dtypes: Mapping[str, type[str]]) -> None:
        self.cols = cols
        self.dtypes = dtypes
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

    def finish(self) -> pd.DataFrame:
        """Return every row in the table, as strings.

        Returns:
            The table's rows, including any it held before this run.
        """
        if self.table is None:
            raise ValueError('prepare() has not been called')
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
    `geocode_*` methods return them all once every chunk is done.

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
        # set headers
        self.persister.prepare(
            CENSUS_GEO_COLNAMES,
            CENSUS_GEO_DTYPES,
        )

    def _generate_requests(
        self,
        rows: Iterable[Iterable[Any]],
        client: httpx.AsyncClient,
    ):
        for idx, chunk in enumerate(chunker(self.chunksize, rows)):
            _logger.debug(f'Processing chunk #{idx}: geocoding {len(chunk)} ' +
                          'addresses')
            sio = StringIO()
            csv.writer(sio).writerows(chunk)
            req = sio.getvalue().rstrip().encode('utf-8')
            params = {
                'benchmark': self.benchmark,
                'vintage': self.vintage,
            }
            files = {
                'addressFile': ('Addresses.csv', BytesIO(req), 'text/csv'),
            }
            yield client.build_request(
                'POST',
                self.endpoint,
                params=params,
                files=files)

    async def ageocode_rows(self,
                                  rows: Iterable[Iterable[Any]],
                                  *,
                                  retries: int = 3,
                                  client: None | httpx.AsyncClient = None) -> pd.DataFrame:
        """Geocode addresses given as rows asynchronously.

        Failed chunks, whether from an error response or a transport
        error such as a timeout, are retried up to `retries` times,
        waiting 1, 3, 9, ... seconds between tries.

        Args:
            rows: Each address as (key, street, city, state, ZIP), where
                the key is a unique identifier and the ZIP code a string
                (it may be empty).
            retries: How many times to retry a failed chunk.
            client: An `httpx.AsyncClient` to use, which keeps its own
                timeouts and stays open.  By default the geocoder
                creates one with the constructor's `timeout` and closes
                it when done.

        Returns:
            The results, one row per address, with the columns in
            `CENSUS_GEO_COLNAMES`.

        Raises:
            uscensus.util.CensusHTTPError: A chunk still got an error
                response after `retries` retries.
            uscensus.util.CensusConnectionError: A chunk still got no
                usable answer (it failed to connect or timed out) after
                `retries` retries.
            ValueError: `retries` is negative.
        """
        if retries < 0:
            raise ValueError(f'Invalid retries value {retries}')
        if client is not None:
            return await self._geocode_rows(rows, retries=retries, client=client)
        # Close the client we create; a caller's client is theirs to close.
        async with httpx.AsyncClient(
                limits=httpx.Limits(max_connections=self.concurrency),
                timeout=self.timeout) as owned:
            return await self._geocode_rows(rows, retries=retries, client=owned)

    async def _geocode_rows(self,
                            rows: Iterable[Iterable[Any]],
                            *,
                            retries: int,
                            client: httpx.AsyncClient) -> pd.DataFrame:
        reqs = list(self._generate_requests(rows, client))

        async def send_chunk(chunkno: int, request: httpx.Request) -> None:
            for retry in range(retries + 1):
                if retry:
                    _logger.info(f'Retrying chunk {chunkno}... '
                                 f'{retry} of {retries}')
                    await asyncio.sleep(3**(retry - 1))
                try:
                    r = await client.send(request)
                except httpx.RequestError as exc:
                    _logger.warning(f'Failed req for chunk {chunkno}: '
                                    f'{type(exc).__name__}: {exc}')
                    if retry >= retries:
                        raise _connection_error(exc, request.url,
                                                retries + 1) from exc
                    continue
                _logger.debug(f'Finished req for chunk {chunkno}: '
                              f'status {r.status_code}')
                if r.is_success:
                    rdr = csv.DictReader(
                        StringIO(r.text),
                        fieldnames=CENSUS_GEO_COLNAMES)
                    self.persister.save_chunk(rdr)
                    return
                _logger.warning(f'Failed req for chunk {chunkno}: '
                                f'status_code={r.status_code}')
                if retry >= retries:
                    # Don't silently return results missing this chunk.
                    raise CensusHTTPError(
                        f'{r.status_code} {r.reason_phrase} for chunk '
                        f'{chunkno} after {retries + 1} attempts: '
                        f'{r.text.strip()[:500]}',
                        url=str(r.request.url), response=r)
            raise AssertionError('unreachable: the last attempt returns or raises')

        _logger.debug(f'Processing {len(reqs)} requests')
        for done in asyncio.as_completed(
                [send_chunk(chunkno, req) for chunkno, req in enumerate(reqs)]):
            await done
        _logger.debug(f'Processed {len(reqs)} responses')

        return self.persister.finish()

    async def ageocode_cols(
        self,
        key: Iterable[str] | Iterable[int],
        street: Iterable[str],
        city: Iterable[str],
        state: Iterable[str],
        zip_code: Iterable[str],
    ) -> pd.DataFrame:
        """Geocode addresses given as separate columns asynchronously.

        Args:
            key: Unique identifiers.
            street: Street addresses.
            city: City names.
            state: State abbreviations.
            zip_code: ZIP codes, as strings.

        Returns:
            The results, as for `ageocode_rows`.
        """
        return await self.ageocode_rows(
            zip(key, street, city, state, zip_code, strict=False))

    async def ageocode_df(self, df: pd.DataFrame, columns: Row4 | Row5) -> pd.DataFrame:
        """Geocode the addresses in a DataFrame asynchronously.

        Args:
            df: The addresses.
            columns: The names of 5 columns: unique key, street, city,
                state and ZIP code (as strings); or of 4, without the
                key, to use the index as the key.

        Returns:
            The results, as for `ageocode_rows`.

        Raises:
            ValueError: `columns` doesn't name 4 or 5 columns.
        """
        return await self.ageocode_rows(_select_columns(df, columns))

    # Blocking versions of the methods above, run with `asyncio.run`.
    geocode_rows = _sync_variant(ageocode_rows)
    geocode_cols = _sync_variant(ageocode_cols)
    geocode_df = _sync_variant(ageocode_df)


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
