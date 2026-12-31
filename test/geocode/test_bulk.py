import asyncio
import csv
import glob
import logging
import os
import os.path
import threading
from concurrent.futures import ThreadPoolExecutor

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
from uscensus.util.webcache import make_client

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
    monkeypatch.setattr(bulk.time, 'sleep', lambda seconds: None)


def _check_results(out: pd.DataFrame) -> None:
    out = out.set_index('KEY').sort_index()
    assert list(out.index) == [row[0] for row in ADDRESSES]
    assert list(out['MATCH_STATUS']) == ['Match'] * 4 + ['No_Match']
    assert out.loc['K0', 'TRACT'] == '000100'
    assert out.loc['K1', 'COUNTY'] == '167'
    assert pd.isna(out.loc['K4', 'TRACT'])


@pytest.fixture(params=['sync', 'async'])
def geocode(request):
    """Run a geocoder method, blocking or async, against a service:
    `geocode(geocoder, 'rows', *args, service=..., **kwargs)` calls
    `geocode_rows` or `ageocode_rows` with a client for `service`.
    """
    def run(geocoder, method, *args, service, **kwargs):
        transport = httpx.MockTransport(service)
        if request.param == 'sync':
            with httpx.Client(transport=transport) as client:
                return getattr(geocoder, f'geocode_{method}')(
                    *args, client=client, **kwargs)

        async def arun():
            async with httpx.AsyncClient(transport=transport) as client:
                return await getattr(geocoder, f'ageocode_{method}')(
                    *args, client=client, **kwargs)
        return asyncio.run(arun())
    return run


def test_geocode_multiple_chunks(persister, geocode):
    service = MockGeocoder()
    out = geocode(CensusBulkGeocoder(persister, chunksize=2), 'rows',
                  ADDRESSES, service=service)
    assert sorted(len(rows) for rows in service.requests) == [1, 2, 2]
    _check_results(out)


@pytest.mark.parametrize('sync', [True, False])
def test_geocode_creates_and_closes_client(persister, monkeypatch, sync):
    clients = []
    base = httpx.Client if sync else httpx.AsyncClient

    class Client(base):
        def __init__(self, **kwargs):
            super().__init__(transport=httpx.MockTransport(MockGeocoder()),
                             **kwargs)
            clients.append(self)

    monkeypatch.setattr(bulk.httpx, base.__name__, Client)
    geocoder = CensusBulkGeocoder(persister, chunksize=2, concurrency=3,
                                  timeout=12.5)
    if sync:
        out = geocoder.geocode_rows(ADDRESSES)
    else:
        out = asyncio.run(geocoder.ageocode_rows(ADDRESSES))
    _check_results(out)
    [client] = clients
    assert client.is_closed
    assert client.timeout == httpx.Timeout(12.5)
    assert client.headers['User-Agent'].startswith('uscensus/')
    # Long enough for a full-size chunk, unlike httpx's 5s default.
    assert bulk.DEFAULT_TIMEOUT.read >= 60


def test_geocode_sync_doesnt_use_asyncio(persister, monkeypatch):
    def fail(*args, **kwargs):
        raise AssertionError('asyncio used')

    monkeypatch.setattr(bulk.asyncio, 'run', fail)
    monkeypatch.setattr(bulk.asyncio, 'as_completed', fail)
    service = MockGeocoder()
    with httpx.Client(transport=httpx.MockTransport(service)) as client:
        out = CensusBulkGeocoder(persister, chunksize=1).geocode_rows(
            ADDRESSES, client=client)
    _check_results(out)
    assert len(service.requests) == 5


def _keys(out: pd.DataFrame) -> list[str]:
    return sorted(out['KEY'])


def test_geocoder_used_again(persister, geocode):
    geocoder = CensusBulkGeocoder(persister, chunksize=2)
    first = geocode(geocoder, 'rows', ADDRESSES[:3], service=MockGeocoder())
    assert _keys(first) == ['K0', 'K1', 'K2']
    second = geocode(geocoder, 'rows', ADDRESSES[3:], service=MockGeocoder())
    assert _keys(second) == ['K3', 'K4']
    assert list(second.columns) == list(first.columns)
    assert second.set_index('KEY').loc['K3', 'TRACT'] == '000100'
    assert pd.isna(second.set_index('KEY').loc['K4', 'TRACT'])
    assert geocode(geocoder, 'rows', [], service=MockGeocoder()).empty
    # The persister still has every call's results.
    if isinstance(persister, FilePersister):
        saved = pd.read_csv(persister.final, dtype=str)
    else:
        saved = pd.read_sql(persister.table.select(), persister.engine)
    assert _keys(saved) == ['K0', 'K1', 'K2', 'K3', 'K4']


def test_begin_run_is_optional(geocode):
    class ListPersister(bulk.Persister):
        def prepare(self, cols, dtypes):
            self.rows = []

        def save_chunk(self, rows):
            self.rows += rows

        def finish(self):
            return pd.DataFrame(self.rows)

    geocoder = CensusBulkGeocoder(ListPersister())
    geocode(geocoder, 'rows', ADDRESSES[:1], service=MockGeocoder())
    out = geocode(geocoder, 'rows', ADDRESSES[1:2], service=MockGeocoder())
    assert _keys(out) == ['K0', 'K1']


def test_geocode_leaves_caller_client_open():
    transport = httpx.MockTransport(MockGeocoder())
    with (SqlAlchemyPersister('sqlite://', 'geocoded') as pers,
          httpx.Client(transport=transport) as client):
        CensusBulkGeocoder(pers).geocode_rows(ADDRESSES[:1], client=client)
        assert not client.is_closed

    async def arun():
        async with httpx.AsyncClient(transport=transport) as client:
            with SqlAlchemyPersister('sqlite://', 'geocoded') as pers:
                await CensusBulkGeocoder(pers).ageocode_rows(
                    ADDRESSES[:1], client=client)
            assert not client.is_closed
    asyncio.run(arun())


def test_geocode_empty_input(persister, geocode):
    out = geocode(CensusBulkGeocoder(persister), 'rows', [],
                  service=MockGeocoder())
    assert out.empty
    assert list(out.columns) == CENSUS_GEO_COLNAMES


def test_geocode_retries_failed_chunk(no_sleep, geocode):
    service = MockGeocoder(failures=2)
    with SqlAlchemyPersister('sqlite://', 'geocoded') as pers:
        out = geocode(CensusBulkGeocoder(pers), 'rows', ADDRESSES,
                      service=service)
    # The retried request still carries its upload.
    assert [len(rows) for rows in service.requests] == [5]
    _check_results(out)


def test_geocode_raises_after_retries(no_sleep, geocode):
    service = MockGeocoder(failures=10)
    with (SqlAlchemyPersister('sqlite://', 'geocoded') as pers,
          pytest.raises(CensusHTTPError) as exc_info):
        geocode(CensusBulkGeocoder(pers), 'rows', ADDRESSES,
                service=service, retries=2)
    assert service.failures == 7  # the first try plus two retries
    assert exc_info.value.status_code >= 500
    assert 'after 3 attempts' in str(exc_info.value)


def test_geocode_gives_up_when_asked_for_a_long_wait():
    def service(request):
        return httpx.Response(503, text='busy', headers={'retry-after': '3600'})

    with (SqlAlchemyPersister('sqlite://', 'geocoded') as pers,
          httpx.Client(transport=httpx.MockTransport(service)) as client,
          pytest.raises(CensusHTTPError, match=(
              r'after 1 attempt \(the service asks to wait 3600 seconds'))):
        CensusBulkGeocoder(pers).geocode_rows(ADDRESSES, client=client)


def test_geocode_failure_cancels_waiting_chunks(monkeypatch):
    # The thread may start the next chunk before the failure is seen, so
    # hold that request until the chunks still waiting are cancelled.
    shut_down = threading.Event()
    requests = []

    class Pool(ThreadPoolExecutor):
        def shutdown(self, wait=True, *, cancel_futures=False):
            super().shutdown(wait=False, cancel_futures=cancel_futures)
            shut_down.set()
            super().shutdown(wait=wait)

    def service(request):
        requests.append(request)
        if len(requests) > 1:
            assert shut_down.wait(timeout=30)
        return httpx.Response(503, text='busy')

    monkeypatch.setattr(bulk, 'ThreadPoolExecutor', Pool)
    with (SqlAlchemyPersister('sqlite://', 'geocoded') as pers,
          httpx.Client(transport=httpx.MockTransport(service)) as client,
          pytest.raises(CensusHTTPError)):
        CensusBulkGeocoder(pers, chunksize=1, concurrency=1).geocode_rows(
            ADDRESSES, client=client, retries=0)
    assert len(requests) <= 2


@pytest.mark.parametrize('error', [httpx.ConnectTimeout, httpx.ReadTimeout,
                                   httpx.ConnectError])
def test_geocode_retries_transport_errors(no_sleep, geocode, error):
    service = MockGeocoder(failures=2, error=error)
    with SqlAlchemyPersister('sqlite://', 'geocoded') as pers:
        out = geocode(CensusBulkGeocoder(pers), 'rows', ADDRESSES,
                      service=service)
    assert [len(rows) for rows in service.requests] == [5]
    _check_results(out)


def test_geocode_raises_transport_error_after_retries(no_sleep, geocode):
    service = MockGeocoder(failures=10, error=httpx.ConnectTimeout)
    with (SqlAlchemyPersister('sqlite://', 'geocoded') as pers,
          pytest.raises(CensusConnectionError) as exc_info):
        geocode(CensusBulkGeocoder(pers), 'rows', ADDRESSES,
                service=service, retries=2)
    assert service.failures == 7
    assert type(exc_info.value.__cause__) is httpx.ConnectTimeout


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


def test_FilePersister_paths_are_literal(tmp_path):
    other = tmp_path / 'run1' / 'part-0000.csv'
    other.parent.mkdir()
    other.write_text('theirs\n')
    # As a pattern, "run[1]" would match run1 and not itself.
    pers = FilePersister(str(tmp_path / 'run[1]' / 'part-{}.csv'),
                         str(tmp_path / 'final.csv'))
    pers.prepare(['a'], {'a': str})
    pers.save_chunk([{'a': 'x'}])
    assert pers.finish()['a'].tolist() == ['x']
    assert other.read_text() == 'theirs\n'


@pytest.mark.parametrize('sync', [True, False])
def test_geocode_doesnt_send_the_census_api_key(sync):
    urls = []

    def service(request):
        urls.append(request.url)
        return MockGeocoder()(request)

    client = make_client(key='SECRETKEY', sync=sync,
                         transport=httpx.MockTransport(service))
    with SqlAlchemyPersister('sqlite://', 'geocoded') as pers:
        geocoder = CensusBulkGeocoder(pers)
        if sync:
            geocoder.geocode_rows(ADDRESSES, client=client)
        else:
            asyncio.run(geocoder.ageocode_rows(ADDRESSES, client=client))
    assert len(urls) == 1
    assert 'SECRETKEY' not in str(urls)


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


def test_geocode_cols(geocode):
    with SqlAlchemyPersister('sqlite://', 'geocoded') as pers:
        out = geocode(CensusBulkGeocoder(pers), 'cols', *zip(*ADDRESSES),
                      service=MockGeocoder())
    _check_results(out)


@pytest.mark.parametrize('columns,index', [
    (('k', 'st', 'c', 's', 'z'), None),
    # With four columns, the index is the key.
    (('st', 'c', 's', 'z'), 'k'),
])
def test_geocode_df(geocode, columns, index):
    df = pd.DataFrame(ADDRESSES, columns=['k', 'st', 'c', 's', 'z'])
    if index:
        df = df.set_index(index)
    with SqlAlchemyPersister('sqlite://', 'geocoded') as pers:
        out = geocode(CensusBulkGeocoder(pers), 'df', df, columns,
                      service=MockGeocoder())
    _check_results(out)


def test_geocode_df_needs_four_or_five_columns(geocode):
    df = pd.DataFrame(ADDRESSES, columns=['k', 'st', 'c', 's', 'z'])
    with (SqlAlchemyPersister('sqlite://', 'geocoded') as pers,
          pytest.raises(ValueError, match='neither 4 or 5')):
        geocode(CensusBulkGeocoder(pers), 'df', df, ('st', 'c', 's'),
                service=MockGeocoder())


def test_geocode_invalid_arguments(geocode):
    with (SqlAlchemyPersister('sqlite://', 'geocoded') as pers,
          pytest.raises(ValueError, match='Invalid retries')):
        geocode(CensusBulkGeocoder(pers), 'rows', ADDRESSES,
                service=MockGeocoder(), retries=-1)


@pytest.mark.asyncio
async def test_geocode_needs_the_right_client():
    with SqlAlchemyPersister('sqlite://', 'geocoded') as pers:
        geocoder = CensusBulkGeocoder(pers)
        async with httpx.AsyncClient() as aclient:
            with pytest.raises(TypeError, match='needs an httpx.Client'):
                geocoder.geocode_rows(ADDRESSES, client=aclient)
        with (httpx.Client() as client,
              pytest.raises(TypeError, match='needs an httpx.AsyncClient')):
            await geocoder.ageocode_rows(ADDRESSES, client=client)


def test_persisters_need_prepare():
    with SqlAlchemyPersister('sqlite://', 'test') as pers:
        with pytest.raises(ValueError, match='prepare'):
            pers.save_chunk([{'a': '1'}])
        with pytest.raises(ValueError, match='prepare'):
            pers.finish()
