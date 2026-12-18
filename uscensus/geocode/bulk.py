"""Bulk geocoding API wrapper.

Attributes
----------
CENSUS_GEO_COLNAMES: column names in output from geocoding API.

"""
import asyncio
import csv
import functools
import glob
import logging
import os
import os.path
from abc import ABC, abstractmethod
from collections.abc import Iterable, Mapping
from io import BytesIO, StringIO
from itertools import islice
from typing import Any, Callable, Concatenate, Coroutine, ParamSpec, TypeVar

import geopandas as gpd
import httpx
import pandas as pd
import shapely
import sqlalchemy

_logger = logging.getLogger(__name__)

CENSUS_GEO_COLNAMES = [
    'Key',
    'In.Address',
    'Match',
    'Exact',
    'Geo.Address',
    'Geo.Lon.Lat',
    'Geo.TIGER.LineID',
    'Geo.TIGER.Side',
    'Geo.FIPS.State',
    'Geo.FIPS.County',
    'Geo.Tract',
    'Geo.Block',
]

# Timeouts for the client the geocoder creates.  The service answers a
# whole batch at once, at roughly 10ms per address (about 10s for the
# default 1000-address chunk, and more when it is busy), so allow a
# long read; httpx's 5s default fails every full-size chunk.
DEFAULT_TIMEOUT = httpx.Timeout(30.0, read=600.0)

CENSUS_GEO_DTYPES = {
    'Key': str,
    'Geo.TIGER.LineID': str,
    'Geo.FIPS.State': str,
    'Geo.FIPS.County': str,
    'Geo.Tract': str,
    'Geo.Block': str,
}


def chunker(n, iterable: Iterable) -> Iterable[list]:
    iterable = iter(iterable)
    return iter(lambda: list(islice(iterable, n)), [])


Row4 = tuple[str, str, str, str]
Row5 = tuple[str, str, str, str, str]


def _select_columns(df: pd.DataFrame, columns: Row4 | Row5) -> Iterable[Any]:
    """Extract key/street/city/state/zip columns from a DataFrame as
    row tuples.

    Arguments
    ---------
      * df: the pandas DataFrame.
      * columns: a 4- or 5-tuple/list of columns to extract:
            0. unique key. If omitted, index will be used.
            1. street address.
            2. city name.
            3. state abbreviation.
            4. ZIP code as string.

    Raises
    ------
      ValueError: `columns` has the wrong number of elements.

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
    """Derive a blocking counterpart from an async instance method.

    Runs the coroutine to completion via `asyncio.run`, so -- exactly
    like the original hand-written `geocode_rows` -- the resulting
    method cannot be called from a thread that already has a running
    event loop.
    """
    @functools.wraps(async_method)
    def wrapper(self, *args: P.args, **kwargs: P.kwargs) -> R:
        return asyncio.run(async_method(self, *args, **kwargs))

    if async_method.__doc__:
        wrapper.__doc__ = (
            async_method.__doc__.replace(' asynchronously', '')
            + '\n        This function invokes `asyncio.run`, so it cannot be used\n'
              '        when an event loop is already running.\n'
        )
    return wrapper


class Persister(ABC):
    """ABC for data persistence across multiple Census geocoding API
    calls.
    """

    @abstractmethod
    def prepare(self, cols: list[str], dtypes: Mapping[str, type[str]]) -> None:
        """Prepare the Persister to persist rows."""

    @abstractmethod
    def persistTemp(self, rows: Iterable[Mapping[str, Any]]) -> None:
        """Persist data to staging area, if needed."""

    @abstractmethod
    def persistFinal(self) -> pd.DataFrame:
        """Finalize persisted data and return as a dataframe."""

    def close(self) -> None:
        """Release any resources held by the Persister."""

    def __enter__(self):
        return self

    def __exit__(self, *exc_info) -> None:
        self.close()


class FilePersister(Persister):
    """Saves progress to files."""

    temp: str
    final: str
    cols: list[str]
    dtypes: Mapping[str, type[str]]
    idx: int

    def __init__(self, tempOut: str, finalOut: str) -> None:
        """Arguments:
        ---------
          * tempOut: filename template with one positional parameter
                for temporary files.  `prepare` deletes existing files
                matching the template, so they are not merged into the
                final output.
          * finalOut: filename for final CSV output.
        """
        self.temp = tempOut
        self.final = finalOut
        self.idx = 0
        for path in (self.temp, self.final):
            if directory := os.path.dirname(path):
                os.makedirs(directory, exist_ok=True)

    def prepare(self, cols: list[str], dtypes: Mapping[str, type[str]]) -> None:
        self.cols = cols
        self.dtypes = dtypes
        # Remove chunks left by an earlier run, which persistFinal
        # would otherwise merge into this run's output.
        for stale in glob.glob(self.temp.format('*')):
            os.remove(stale)
        self.idx = 0

    def persistTemp(self, rows: Iterable[Mapping[str, Any]]) -> None:
        with open(self.temp.format(f'{self.idx:04}'), 'w') as f:
            wr = csv.DictWriter(f, fieldnames=self.cols)
            wr.writerows(rows)
        self.idx += 1

    def persistFinal(self) -> pd.DataFrame:
        with open(self.final, 'w') as f:
            f.write(','.join(self.cols))
            f.write('\n')
            for fn in sorted(glob.glob(self.temp.format('*'))):
                with open(fn) as part:
                    data = part.read()
                    f.write(data)
                    if not data.endswith('\n'):
                        f.write('\n')
        return pd.read_csv(
            self.final,
            dtype=self.dtypes,
        )


class SqlAlchemyPersister(Persister):
    connstr: str
    engine: sqlalchemy.engine.Engine
    tablename: str
    extend_existing: bool
    table: sqlalchemy.Table | None
    cols: list[str] | None
    dtypes: Mapping[str, type[str]] | None

    def __init__(self, connstr, table, extend_existing=False) -> None:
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

    def persistTemp(self, rows: Iterable[Mapping[str, Any]]) -> None:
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

    def persistFinal(self) -> pd.DataFrame:
        """Return the persisted rows.  Every column is stored as a
        string, matching the string `dtypes`.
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
    """Geocode many addresses."""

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

    async def async_geocode_rows(self,
                                  rows: Iterable[Iterable[Any]],
                                  *,
                                  retries: int = 3,
                                  client: None | httpx.AsyncClient = None) -> pd.DataFrame:
        """Geocode addresses stored as rows asynchronously.

        Arguments:
        ---------
          * row: iterator of iterables containing
                * key: unique identifier.
                * street: street address.
                * city: city name.
                * state: state abbreviation.
                * zip5: ZIP code as string.

        Returns: DataFrame with geocoding output with rows keyed by
        the input key.

        Failed chunks, whether from an error response or a transport
        error such as a timeout, are retried up to `retries` times.  A
        caller's `client` keeps its own timeouts; the geocoder's own
        client uses the `timeout` given to the constructor.

        Raises:
        ------
          httpx.HTTPStatusError: a chunk still got an error response
                after `retries` retries.
          httpx.TransportError: a chunk still failed to connect or
                timed out after `retries` retries.

        """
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
                except httpx.TransportError as exc:
                    _logger.warning(f'Failed req for chunk {chunkno}: '
                                    f'{type(exc).__name__}: {exc}')
                    if retry >= retries:
                        raise
                    continue
                _logger.debug(f'Finished req for chunk {chunkno}: '
                              f'status {r.status_code}')
                if r.is_success:
                    rdr = csv.DictReader(
                        StringIO(r.text),
                        fieldnames=CENSUS_GEO_COLNAMES)
                    self.persister.persistTemp(rdr)
                    return
                _logger.warning(f'Failed req for chunk {chunkno}: '
                                f'status_code={r.status_code}')
                if retry >= retries:
                    # Don't silently return results missing this chunk.
                    r.raise_for_status()
                    raise httpx.HTTPStatusError(
                        f'Unexpected status {r.status_code} for chunk {chunkno}',
                        request=r.request, response=r)

        _logger.debug(f'Processing {len(reqs)} requests')
        for done in asyncio.as_completed(
                [send_chunk(chunkno, req) for chunkno, req in enumerate(reqs)]):
            await done
        _logger.debug(f'Processed {len(reqs)} responses')

        return self.persister.persistFinal()

    async def async_geocode_cols(
        self,
        key: Iterable[str] | Iterable[int],
        street: Iterable[str],
        city: Iterable[str],
        state: Iterable[str],
        zip5: Iterable[str],
    ) -> pd.DataFrame:
        """Geocode addresses stored as separate columns.

        Arguments:
        ---------
          * key: unique identifiers.
          * street: street addresses.
          * city: city names.
          * state: state abbreviations.
          * zip5: ZIP codes as strings.

        Returns: DataFrame with geocoding output with rows keyed by
        the input key.

        """
        return await self.async_geocode_rows(
            zip(key, street, city, state, zip5, strict=False))

    async def async_geocode_df(self, df: pd.DataFrame, columns: Row4 | Row5) -> pd.DataFrame:
        """Geocode from a dataframe.

        Arguments:
        ---------
          * df: the pandas DataFrame
          * columns: a 4- or 5-tuple/list of columns to extract:
                0. unique key. If omitted, index will be used.
                1. street address.
                2. city name.
                3. state abbreviation.
                4. ZIP code as string.

        Returns: DataFrame with geocoding output with rows keyed by
        the input key.

        Raises:
        ------
          ValueError: `columns` has the wrong number of elements.

        """
        return await self.async_geocode_rows(_select_columns(df, columns))

    # The three methods below are mechanically derived from their
    # `async_`-prefixed counterparts above: same behavior, same
    # docstring (minus the "asynchronously" wording), driven to
    # completion via `asyncio.run`. This replaces what used to be
    # three fully duplicated method bodies (~90 lines) -- including a
    # duplicate of the `_select_columns` branching logic inside
    # `geocode_df` -- and also fixes a real bug: the previous sync
    # `geocode_rows` used `asyncio.get_event_loop().run_until_complete(...)`,
    # which is deprecated for auto-creating a loop and, unlike
    # `asyncio.run`, never closes the loop it creates, so repeated
    # calls could leak resources across invocations.
    geocode_rows = _sync_variant(async_geocode_rows)
    geocode_cols = _sync_variant(async_geocode_cols)
    geocode_df = _sync_variant(async_geocode_df)


def _to_point(x: Any) -> Any:
    # pandas-stubs' `Series.apply` overloads don't cover custom return
    # types like `shapely.Point`, so this is annotated `Any` rather
    # than the more precise `list[str] | float`/`Point` it actually is.
    return x and shapely.geometry.Point(float(x[0]), float(x[1]))


def parse_lonlat(series: pd.Series) -> pd.Series:
    """Turn a Geo.Lon.Lat series into a shapely Geometry series."""
    return series.str.split(',').apply(_to_point)


def to_geodataframe(df: pd.DataFrame) -> gpd.GeoDataFrame:
    if 'Geo.Lon.Lat' not in df.columns:
        raise ValueError('DataFrame has no Geo.Lon.Lat column.')
    return gpd.GeoDataFrame(df, geometry=parse_lonlat(df['Geo.Lon.Lat']))
