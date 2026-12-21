import csv
import glob
import logging
import os
import os.path

import httpx
import pandas as pd
import pytest

from uscensus.geocode import bulk
from uscensus.geocode.bulk import (
    CENSUS_GEO_COLNAMES,
    CensusBulkGeocoder,
    FilePersister,
    SqlAlchemyPersister,
    parse_lonlat,
    to_geodataframe,
)
from uscensus.util.errors import CensusConnectionError, CensusHTTPError

_logger = logging.getLogger(__name__)


@pytest.fixture
def sqla_persister():
    with SqlAlchemyPersister('sqlite://', 'test') as pers:
        yield pers


def test_FilePersister(tmp_path):
    pers = FilePersister(str(tmp_path / 'tmp' / 'tmp-{}.csv'),
                         str(tmp_path / 'final.csv'))
    cols = ['col1', 'col2']
    rows1 = [{'col1': 11, 'col2': 12}]
    rows2 = [{'col1': 21, 'col2': 22}]
    pers.prepare(cols, {'col1': str, 'col2': str})
    assert cols == pers.cols
    pers.save_chunk(rows1)
    pers.save_chunk(rows2)
    files = sorted(glob.glob(pers.temp.format('*')))
    assert len(files) == 2
    assert os.path.split(pers.temp.format('0000')) == os.path.split(files[0])
    assert os.path.split(pers.temp.format('0001')) == os.path.split(files[1])
    with open(files[0]) as f:
        rdr = csv.reader(f)
        assert next(rdr) == ['11', '12']
    with open(files[1]) as f:
        rdr = csv.reader(f)
        assert next(rdr) == ['21', '22']
    df = pers.finish()
    assert df.shape[0] == 2
    assert df.iloc[0].to_numpy().tolist() == ['11', '12']
    assert df.iloc[1].to_numpy().tolist() == ['21', '22']


def test_SqlAlchemyPersister(sqla_persister):
    pers = sqla_persister
    cols = ['col1', 'col2']
    rows1 = [{'col1': 11, 'col2': 12}]
    rows2 = [{'col1': 21, 'col2': 22}]
    pers.prepare(cols, {'col1': str, 'col2': str})
    assert cols == pers.cols
    pers.save_chunk(rows1)
    pers.save_chunk(rows2)
    df = pers.finish()
    assert df.shape[0] == 2
    assert df.iloc[0].to_numpy().tolist() == ['11', '12']
    assert df.iloc[1].to_numpy().tolist() == ['21', '22']


@pytest.mark.network
def test_CensusBulkGeocoder_df(sqla_persister):
    pers = sqla_persister
    cgc = CensusBulkGeocoder(pers)
    df = pd.DataFrame(
        [['WH000', '1600 Pennsylvania Ave NW',
          'Washington', 'DC', '20500']],
    )
    out = cgc.geocode_df(df, range(5))
    out = out.set_index('KEY')
    row = out.loc['WH000']
    assert row['MATCH_STATUS'] == 'Match'
    assert row['MATCH_TYPE'] == 'Exact'
    assert row['MATCHED_ADDRESS'] \
        == '1600 PENNSYLVANIA AVE NW, WASHINGTON, DC, 20500'
    lon, lat = map(float, row['LON_LAT'].split(','))
    assert pytest.approx(-77.035, 0.0005) == lon
    assert pytest.approx(38.899, 0.0005) == lat
    assert row['TIGER_LINE_ID'] == '76225813'
    assert row['SIDE'] == 'L'
    assert row['STATE'] == '11'
    assert row['COUNTY'] == '001'
    assert row['TRACT'] == '980000'
    assert row['BLOCK'] == '1034'


@pytest.mark.network
def test_CensusBulkGeocoder_rows(sqla_persister):
    pers = sqla_persister
    cgc = CensusBulkGeocoder(pers)
    out = cgc.geocode_rows([
        ['WH000', '1600 Pennsylvania Ave NW',
         'Washington', 'DC', '20500']])
    out = out.set_index('KEY')
    row = out.loc['WH000']
    assert row['MATCH_STATUS'] == 'Match'
    assert row['MATCH_TYPE'] == 'Exact'
    assert row['MATCHED_ADDRESS'] \
        == '1600 PENNSYLVANIA AVE NW, WASHINGTON, DC, 20500'
    lon, lat = map(float, row['LON_LAT'].split(','))
    assert pytest.approx(-77.035, 0.0005) == lon
    assert pytest.approx(38.899, 0.0005) == lat
    assert row['TIGER_LINE_ID'] == '76225813'
    assert row['SIDE'] == 'L'
    assert row['STATE'] == '11'
    assert row['COUNTY'] == '001'
    assert row['TRACT'] == '980000'
    assert row['BLOCK'] == '1034'


@pytest.mark.network
def test_CensusBulkGeocoder_cols(sqla_persister):
    pers = sqla_persister
    cgc = CensusBulkGeocoder(pers)
    out = cgc.geocode_cols(['WH000'], ['1600 Pennsylvania Ave NW'],
                           ['Washington'], ['DC'], ['20500'])
    out = out.set_index('KEY')
    row = out.loc['WH000']
    assert row['MATCH_STATUS'] == 'Match'
    assert row['MATCH_TYPE'] == 'Exact'
    assert row['MATCHED_ADDRESS'] \
        == '1600 PENNSYLVANIA AVE NW, WASHINGTON, DC, 20500'
    lon, lat = map(float, row['LON_LAT'].split(','))
    assert pytest.approx(-77.035, 0.0005) == lon
    assert pytest.approx(38.899, 0.0005) == lat
    assert row['TIGER_LINE_ID'] == '76225813'
    assert row['SIDE'] == 'L'
    assert row['STATE'] == '11'
    assert row['COUNTY'] == '001'
    assert row['TRACT'] == '980000'
    assert row['BLOCK'] == '1034'
    gout = to_geodataframe(out)
    pt = gout.loc['WH000'].geometry
    assert pytest.approx(-77.035, 0.0005) == pt.x
    assert pytest.approx(38.899, 0.0005) == pt.y


# ---------------------------------------------------------------------------
# Offline tests against a mock geocoding service
# ---------------------------------------------------------------------------

ADDRESSES = [
    [f'K{i}', f'{i} Main St', 'Springfield', 'IL', '62701'] for i in range(5)
]


def _uploaded_rows(request: httpx.Request) -> list[list[str]]:
    """The address rows in a batch request's multipart upload."""
    body = request.read().decode()
    part = body.split('filename="Addresses.csv"', 1)[1]
    content = part.split('\r\n\r\n', 1)[1].rsplit('\r\n--', 1)[0]
    return list(csv.reader(content.splitlines()))


def _geocoded(rows: list[list[str]]) -> str:
    """A geocoder response: matches, except keys ending in 4."""
    out = []
    for key, street, city, state, zip5 in rows:
        address = f'{street}, {city}, {state}, {zip5}'
        if key.endswith('4'):
            out.append([key, address, 'No_Match'])
        else:
            out.append([key, address, 'Match', 'Exact', address.upper(),
                        '-89.65,39.78', '12345', 'L', '17', '167',
                        '000100', '1001'])
    buf = csv.StringIO()
    csv.writer(buf, quoting=csv.QUOTE_ALL).writerows(out)
    return buf.getvalue()


class MockGeocoder:
    """Mock batch geocoder; the first `failures` requests get a 503, or
    raise `error` if given.
    """

    def __init__(self, failures: int = 0,
                 error: type[httpx.TransportError] | None = None) -> None:
        self.failures = failures
        self.error = error
        self.requests: list[list[list[str]]] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        if self.failures:
            self.failures -= 1
            if self.error:
                raise self.error('mock failure', request=request)
            return httpx.Response(503, text='busy')
        rows = _uploaded_rows(request)
        self.requests.append(rows)
        return httpx.Response(200, text=_geocoded(rows))


@pytest.fixture(params=['sqlalchemy', 'file'])
def persister(request, tmp_path):
    if request.param == 'sqlalchemy':
        pers = SqlAlchemyPersister('sqlite://', 'geocoded')
    else:
        pers = FilePersister(str(tmp_path / 'parts' / 'part-{}.csv'),
                             str(tmp_path / 'final.csv'))
    with pers:
        yield pers


@pytest.fixture
def no_sleep(monkeypatch):
    async def sleep(seconds):
        pass
    monkeypatch.setattr(bulk.asyncio, 'sleep', sleep)


def _check_results(out: pd.DataFrame) -> None:
    out = out.set_index('KEY').sort_index()
    assert list(out.index) == [row[0] for row in ADDRESSES]
    assert list(out['MATCH_STATUS']) == ['Match'] * 4 + ['No_Match']
    assert out.loc['K0', 'TRACT'] == '000100'
    assert out.loc['K1', 'COUNTY'] == '167'
    assert pd.isna(out.loc['K4', 'TRACT'])


@pytest.mark.asyncio
async def test_geocode_multiple_chunks(persister):
    service = MockGeocoder()
    async with httpx.AsyncClient(transport=httpx.MockTransport(service)) as client:
        out = await CensusBulkGeocoder(persister, chunksize=2).ageocode_rows(
            ADDRESSES, client=client)
    assert sorted(len(rows) for rows in service.requests) == [1, 2, 2]
    _check_results(out)


def test_geocode_multiple_chunks_sync(persister, monkeypatch):
    service = MockGeocoder()
    clients = []

    class Client(httpx.AsyncClient):
        def __init__(self, **kwargs):
            super().__init__(transport=httpx.MockTransport(service), **kwargs)
            clients.append(self)

    monkeypatch.setattr(bulk.httpx, 'AsyncClient', Client)
    out = CensusBulkGeocoder(persister, chunksize=2).geocode_rows(ADDRESSES)
    _check_results(out)
    # The geocoder closes the client it created.
    assert len(clients) == 1
    assert clients[0].is_closed


@pytest.mark.asyncio
async def test_geocode_leaves_caller_client_open():
    async with httpx.AsyncClient(
            transport=httpx.MockTransport(MockGeocoder())) as client:
        with SqlAlchemyPersister('sqlite://', 'geocoded') as pers:
            await CensusBulkGeocoder(pers).ageocode_rows(
                ADDRESSES[:1], client=client)
        assert not client.is_closed


@pytest.mark.asyncio
async def test_geocode_empty_input(persister):
    async with httpx.AsyncClient(
            transport=httpx.MockTransport(MockGeocoder())) as client:
        out = await CensusBulkGeocoder(persister).ageocode_rows(
            [], client=client)
    assert out.empty
    assert list(out.columns) == CENSUS_GEO_COLNAMES


@pytest.mark.asyncio
async def test_geocode_retries_failed_chunk(no_sleep):
    service = MockGeocoder(failures=2)
    async with httpx.AsyncClient(transport=httpx.MockTransport(service)) as client:
        with SqlAlchemyPersister('sqlite://', 'geocoded') as pers:
            out = await CensusBulkGeocoder(pers).ageocode_rows(
                ADDRESSES, client=client)
    # The retried request still carries its upload.
    assert [len(rows) for rows in service.requests] == [5]
    _check_results(out)


@pytest.mark.asyncio
async def test_geocode_raises_after_retries(no_sleep):
    service = MockGeocoder(failures=10)
    async with httpx.AsyncClient(transport=httpx.MockTransport(service)) as client:
        with (SqlAlchemyPersister('sqlite://', 'geocoded') as pers,
              pytest.raises(CensusHTTPError) as exc_info):
            await CensusBulkGeocoder(pers).ageocode_rows(
                ADDRESSES, client=client, retries=2)
    assert service.failures == 7  # the first try plus two retries
    assert exc_info.value.status_code >= 500
    assert 'after 3 attempts' in str(exc_info.value)


@pytest.mark.asyncio
@pytest.mark.parametrize('error', [httpx.ConnectTimeout, httpx.ReadTimeout,
                                   httpx.ConnectError])
async def test_geocode_retries_transport_errors(no_sleep, error):
    service = MockGeocoder(failures=2, error=error)
    async with httpx.AsyncClient(transport=httpx.MockTransport(service)) as client:
        with SqlAlchemyPersister('sqlite://', 'geocoded') as pers:
            out = await CensusBulkGeocoder(pers).ageocode_rows(
                ADDRESSES, client=client)
    assert [len(rows) for rows in service.requests] == [5]
    _check_results(out)


@pytest.mark.asyncio
async def test_geocode_raises_transport_error_after_retries(no_sleep):
    service = MockGeocoder(failures=10, error=httpx.ConnectTimeout)
    async with httpx.AsyncClient(transport=httpx.MockTransport(service)) as client:
        with (SqlAlchemyPersister('sqlite://', 'geocoded') as pers,
              pytest.raises(CensusConnectionError) as exc_info):
            await CensusBulkGeocoder(pers).ageocode_rows(
                ADDRESSES, client=client, retries=2)
    assert service.failures == 7
    assert type(exc_info.value.__cause__) is httpx.ConnectTimeout


@pytest.mark.parametrize('timeout', [bulk.DEFAULT_TIMEOUT, 12.5])
def test_geocode_client_timeout(persister, monkeypatch, timeout):
    clients = []

    class Client(httpx.AsyncClient):
        def __init__(self, **kwargs):
            super().__init__(transport=httpx.MockTransport(MockGeocoder()),
                             **kwargs)
            clients.append(self)

    monkeypatch.setattr(bulk.httpx, 'AsyncClient', Client)
    CensusBulkGeocoder(persister, timeout=timeout).geocode_rows(ADDRESSES)
    assert clients[0].timeout == httpx.Timeout(timeout)
    # Long enough for a full-size chunk, unlike httpx's 5s default.
    assert bulk.DEFAULT_TIMEOUT.read >= 60


def test_SqlAlchemyPersister_rows_and_extra_fields():
    with SqlAlchemyPersister('sqlite://', 'test') as pers:
        pers.prepare(['a', 'b'], {'a': str, 'b': str})
        pers.save_chunk([])
        pers.save_chunk([{'a': '1', 'b': '2'}, {'a': '3', 'b': '4'},
                          {'a': '5', 'b': '6', None: ['extra']}])
        pers.save_chunk([{'a': '7'}])
        df = pers.finish()
    assert df['a'].tolist() == ['1', '3', '5', '7']
    assert df['b'].iloc[:3].tolist() == ['2', '4', '6']
    assert pd.isna(df['b'].iloc[3])


def test_FilePersister_ignores_stale_parts(tmp_path):
    template = str(tmp_path / 'parts' / 'part-{}.csv')
    first = FilePersister(template, str(tmp_path / 'first.csv'))
    first.prepare(['a'], {'a': str})
    for value in ('old1', 'old2', 'old3'):
        first.save_chunk([{'a': value}])
    first.finish()

    second = FilePersister(template, str(tmp_path / 'second.csv'))
    second.prepare(['a'], {'a': str})
    second.save_chunk([{'a': 'new'}])
    assert second.finish()['a'].tolist() == ['new']


def test_FilePersister_paths_without_directory(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    pers = FilePersister('part-{}.csv', 'final.csv')
    pers.prepare(['a'], {'a': str})
    pers.save_chunk([{'a': 'x'}])
    assert pers.finish()['a'].tolist() == ['x']


def test_parse_lonlat_skips_unmatched_addresses():
    """Unmatched addresses have NaN or '' for their coordinates."""
    points = parse_lonlat(pd.Series(['-77.035,38.899', float('nan'), '']))
    assert (points[0].x, points[0].y) == (-77.035, 38.899)
    assert points[1] is None and points[2] is None


def test_to_geodataframe_needs_lon_lat():
    with pytest.raises(ValueError, match='no LON_LAT column'):
        to_geodataframe(pd.DataFrame({'KEY': ['K0']}))


def test_to_geodataframe_with_unmatched_addresses():
    results = pd.DataFrame({'KEY': ['a', 'b'], 'MATCH_STATUS': ['Match', 'No_Match'],
                            'LON_LAT': ['-77.035,38.899', float('nan')]})
    gdf = to_geodataframe(results)
    assert gdf.geometry[0].x == -77.035
    assert gdf.geometry.isna()[1]


@pytest.fixture
def mock_service(monkeypatch):
    """Make the geocoder's own clients use a `MockGeocoder`."""
    service = MockGeocoder()

    class Client(httpx.AsyncClient):
        def __init__(self, **kwargs):
            super().__init__(transport=httpx.MockTransport(service), **kwargs)

    monkeypatch.setattr(bulk.httpx, 'AsyncClient', Client)
    return service


@pytest.mark.asyncio
async def test_geocode_cols(mock_service):
    with SqlAlchemyPersister('sqlite://', 'geocoded') as pers:
        out = await CensusBulkGeocoder(pers).ageocode_cols(*zip(*ADDRESSES))
    _check_results(out)


@pytest.mark.asyncio
@pytest.mark.parametrize('columns,index', [
    (('k', 'st', 'c', 's', 'z'), None),
    # With four columns, the index is the key.
    (('st', 'c', 's', 'z'), 'k'),
])
async def test_geocode_df(mock_service, columns, index):
    df = pd.DataFrame(ADDRESSES, columns=['k', 'st', 'c', 's', 'z'])
    if index:
        df = df.set_index(index)
    with SqlAlchemyPersister('sqlite://', 'geocoded') as pers:
        out = await CensusBulkGeocoder(pers).ageocode_df(df, columns)
    _check_results(out)


@pytest.mark.asyncio
async def test_geocode_df_needs_four_or_five_columns():
    df = pd.DataFrame(ADDRESSES, columns=['k', 'st', 'c', 's', 'z'])
    with (SqlAlchemyPersister('sqlite://', 'geocoded') as pers,
          pytest.raises(ValueError, match='neither 4 or 5')):
        await CensusBulkGeocoder(pers).ageocode_df(df, ('st', 'c', 's'))


@pytest.mark.asyncio
async def test_geocode_negative_retries():
    with (SqlAlchemyPersister('sqlite://', 'geocoded') as pers,
          pytest.raises(ValueError, match='Invalid retries')):
        await CensusBulkGeocoder(pers).ageocode_rows(ADDRESSES, retries=-1)


def test_persisters_need_prepare():
    with SqlAlchemyPersister('sqlite://', 'test') as pers:
        with pytest.raises(ValueError, match='prepare'):
            pers.save_chunk([{'a': '1'}])
        with pytest.raises(ValueError, match='prepare'):
            pers.finish()


def test_sync_variant_without_docstring():
    async def ageocode_nothing(self):
        return 42

    method = bulk._sync_variant(ageocode_nothing)
    assert method.__name__ == 'geocode_nothing'
    assert method.__doc__ is None
    assert method(None) == 42
