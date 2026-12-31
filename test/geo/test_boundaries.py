import io
import zipfile

import geopandas as gpd
import httpx
import pytest
from shapely.geometry import box

from uscensus.geo import boundaries
from uscensus.geo.boundaries import DEFAULT_VINTAGE as DEFAULT
from uscensus.geo.boundaries import (
    aget_county_boundaries,
    aget_county_codes,
    aget_state_boundaries,
    aget_state_codes,
    get_county_boundaries,
    get_county_codes,
    get_state_boundaries,
    get_state_codes,
)
from uscensus.util.cache import SqliteCache
from uscensus.util.errors import CensusHTTPError
from uscensus.util.webcache import make_client

# ---------------------------------------------------------------------------
# A fake boundary file server
# ---------------------------------------------------------------------------

# A few states and counties, with the boundary files' columns and
# rectangles for shapes.
STATES = [
    # STATEFP, STATENS, STUSPS, NAME
    ('01', '01779775', 'AL', 'Alabama'),
    ('44', '01219835', 'RI', 'Rhode Island'),
]
COUNTIES = [
    # STATEFP, COUNTYFP, COUNTYNS, NAME
    ('01', '001', '00161526', 'Autauga'),
    ('01', '003', '00161527', 'Baldwin'),
    ('01', '005', '00161528', 'Barbour'),
    ('44', '005', '01219781', 'Newport'),
    ('44', '007', '01219782', 'Providence'),
]


def _boundary_layers() -> dict[str, gpd.GeoDataFrame]:
    state_info = {fp: (usps, name) for fp, _, usps, name in STATES}
    state_layer = gpd.GeoDataFrame(
        [{'STATEFP': fp, 'STATENS': ns, 'GEOID': fp, 'STUSPS': usps,
          'NAME': name, 'geometry': box(i, 0, i + 1, 1)}
         for i, (fp, ns, usps, name) in enumerate(STATES)],
        crs='EPSG:4269')
    county_layer = gpd.GeoDataFrame(
        [{'STATEFP': fp, 'COUNTYFP': cfp, 'COUNTYNS': ns, 'GEOID': fp + cfp,
          'NAME': name, 'NAMELSAD': f'{name} County',
          'STUSPS': state_info[fp][0],
          'STATE_NAME': state_info[fp][1],
          'geometry': box(i, 0, i + 0.5, 0.5)}
         for i, (fp, cfp, ns, name) in enumerate(COUNTIES)],
        crs='EPSG:4269')
    return {'state': state_layer, 'county': county_layer}


def _boundary_zip(tmp_path, resolution: str, vintage: str | int) -> bytes:
    """A zipped geodatabase laid out like a cartographic boundary file,
    with state and county layers.
    """
    gdb = tmp_path / f'cb_{vintage}_us_all_{resolution}.gdb'
    for kind, layer in _boundary_layers().items():
        layer.to_file(gdb, layer=boundaries._layer_name(kind, resolution, vintage),
                      driver='OpenFileGDB')
    path = tmp_path / f'{gdb.name}.zip'
    with zipfile.ZipFile(path, 'w') as zf:
        zf.write(gdb, f'{gdb.name}/')
        for file in sorted(gdb.iterdir()):
            zf.write(file, f'{gdb.name}/{file.name}')
    return path.read_bytes()


class FakeBoundaryServer:
    """Serves boundary file zips for the vintages and resolutions it was
    given, counting the requests for each.
    """

    def __init__(self, files: dict[str, bytes]) -> None:
        self.files = files
        self.requests: dict[str, int] = {}

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        self.requests[url] = self.requests.get(url, 0) + 1
        if url in self.files:
            return httpx.Response(200, content=self.files[url])
        return httpx.Response(404, text='Not Found')

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        return self.handle_request(request)


class FakeBoundaryServerSync(FakeBoundaryServer, httpx.BaseTransport):
    pass


class FakeBoundaryServerAsync(FakeBoundaryServer, httpx.AsyncBaseTransport):
    pass


@pytest.fixture(scope='module')
def boundary_files(tmp_path_factory) -> dict[str, bytes]:
    files = {}
    for resolution, vintage in (('20m', DEFAULT), ('20m', 2023), ('5m', DEFAULT)):
        tmp_path = tmp_path_factory.mktemp(f'gdb{vintage}{resolution}')
        files[boundaries._boundaries_url(resolution, vintage)] = _boundary_zip(
            tmp_path, resolution, vintage)
    return files


@pytest.fixture
def server(boundary_files) -> FakeBoundaryServerSync:
    return FakeBoundaryServerSync(boundary_files)


@pytest.fixture
def client(server) -> httpx.Client:
    return make_client(transport=server, sync=True)


@pytest.fixture
def aserver(boundary_files) -> FakeBoundaryServerAsync:
    return FakeBoundaryServerAsync(boundary_files)


@pytest.fixture
def aclient(aserver) -> httpx.AsyncClient:
    return make_client(transport=aserver, sync=False)


# ---------------------------------------------------------------------------
# Offline tests
# ---------------------------------------------------------------------------

def test_get_county_boundaries_no_state_bad_res(client):
    with pytest.raises(ValueError):
        get_county_boundaries(client, resolution='20k')


def test_get_county_boundaries_no_state(client):
    df = get_county_boundaries(client)
    df = df.set_index('GEOID').sort_index()
    assert len(df) == len(COUNTIES)
    assert '01001' in df.index
    autauga = df.loc['01001']
    assert autauga.STATE_NAME == 'Alabama'
    assert autauga.STATEFP == '01'
    assert autauga.STUSPS == 'AL'
    assert autauga.NAME == 'Autauga'
    assert autauga.COUNTYFP == '001'


def test_get_county_boundaries_usps_state(client):
    df = get_county_boundaries(client, state='AL')
    df = df.set_index('GEOID').sort_index()
    assert len(df) == 3
    assert '01001' in df.index
    autauga = df.loc['01001']
    assert autauga.STATE_NAME == 'Alabama'
    assert autauga.STATEFP == '01'
    assert autauga.STUSPS == 'AL'
    assert autauga.NAME == 'Autauga'
    assert autauga.COUNTYFP == '001'


def test_get_county_boundaries_fips_state(client):
    df = get_county_boundaries(client, state='01')
    df = df.set_index('GEOID').sort_index()
    assert len(df) == 3
    assert '01001' in df.index
    autauga = df.loc['01001']
    assert autauga.STATE_NAME == 'Alabama'
    assert autauga.STATEFP == '01'
    assert autauga.STUSPS == 'AL'
    assert autauga.NAME == 'Autauga'
    assert autauga.COUNTYFP == '001'


def test_get_county_boundaries_bad_fips_state(client):
    with pytest.raises(ValueError, match=r"No state '99' .* one of AL, RI$"):
        get_county_boundaries(client, state='99')


def test_get_county_boundaries_bad_usps_state(client):
    with pytest.raises(ValueError, match=r"No state 'ZZ' .* one of AL, RI$"):
        get_county_boundaries(client, state='ZZ')


def test_get_state_boundaries_no_state_bad_res(client):
    with pytest.raises(ValueError):
        get_state_boundaries(client, resolution='20k')


def test_get_state_boundaries_no_state(client):
    df = get_state_boundaries(client)
    df = df.set_index('GEOID').sort_index()
    assert '01' in df.index
    alabama = df.loc['01']
    assert alabama.NAME == 'Alabama'
    assert alabama.STATEFP == '01'
    assert alabama.STUSPS == 'AL'


def test_get_state_boundaries_bad_fips_state(client):
    with pytest.raises(ValueError, match=r"No state '99' .* one of AL, RI$"):
        get_state_boundaries(client, state='99')


def test_get_state_boundaries_bad_usps_state(client):
    with pytest.raises(ValueError, match=r"No state 'ZZ' .* one of AL, RI$"):
        get_state_boundaries(client, state='ZZ')


def test_get_county_codes_no_state(client):
    df = get_county_codes(client)
    df = df.set_index(['STATEFP', 'COUNTYFP']).sort_index()
    assert len(df) == len(COUNTIES)
    assert ('01', '001') in df.index
    autauga = df.loc[('01', '001')]
    assert autauga.STATE_NAME == 'Alabama'
    assert autauga.STUSPS == 'AL'
    assert autauga.NAME == 'Autauga'
    assert autauga.NAMELSAD == 'Autauga County'


def test_get_county_codes_usps_state(client):
    df = get_county_codes(client, state='AL')
    df = df.set_index(['STATEFP', 'COUNTYFP']).sort_index()
    assert len(df) == 3
    assert ('01', '001') in df.index
    autauga = df.loc[('01', '001')]
    assert autauga.STATE_NAME == 'Alabama'
    assert autauga.STUSPS == 'AL'
    assert autauga.NAME == 'Autauga'


def test_get_county_codes_fips_state(client):
    df = get_county_codes(client, state='01')
    df = df.set_index(['STATEFP', 'COUNTYFP']).sort_index()
    assert len(df) == 3
    assert ('01', '001') in df.index
    autauga = df.loc[('01', '001')]
    assert autauga.STATE_NAME == 'Alabama'
    assert autauga.STUSPS == 'AL'
    assert autauga.NAME == 'Autauga'


def test_get_county_codes_bad_fips_state(client):
    with pytest.raises(ValueError, match=r"No state '99' .* one of AL, RI$"):
        get_county_codes(client, state='99')


def test_get_county_codes_bad_usps_state(client):
    with pytest.raises(ValueError, match=r"No state 'ZZ' .* one of AL, RI$"):
        get_county_codes(client, state='ZZ')


def test_get_state_codes(client):
    df = get_state_codes(client)
    df = df.set_index('STATEFP').sort_index()
    assert '01' in df.index
    alabama = df.loc['01']
    assert alabama.NAME == 'Alabama'
    assert alabama.STUSPS == 'AL'


def test_get_state_boundaries_other_vintage(client):
    # The download URL follows the vintage (it was fixed at 2021).
    df = get_state_boundaries(client, state='RI', vintage=2023)
    assert df.NAME.tolist() == ['Rhode Island']


def test_get_county_boundaries_state_name(client):
    # This filtered on a nonexistent STATENAME column, raising KeyError.
    df = get_county_boundaries(client, state='Alabama')
    assert set(df.STUSPS) == {'AL'}
    assert len(df) == 3


def test_get_state_boundaries_by_name_and_gnis(client):
    assert get_state_boundaries(client, state='Rhode Island').STUSPS.tolist() == ['RI']
    gnis = get_state_boundaries(client, state='RI').STATENS.iloc[0]
    assert get_state_boundaries(client, state=gnis).NAME.tolist() == ['Rhode Island']


def test_boundary_url_and_layer():
    assert boundaries._boundaries_url('5m', 2023) == (
        'https://www2.census.gov/geo/tiger/GENZ2023/gdb/cb_2023_us_all_5m.zip')
    assert boundaries._layer_name('county', '5m', 2023) == 'cb_2023_us_county_5m'
    with pytest.raises(ValueError, match='Invalid resolution'):
        boundaries._boundaries_url('1m', 2023)


@pytest.mark.asyncio
async def test_async_twins_match_sync(client, aclient):
    pairs = [
        (get_county_boundaries(client, state='Alabama'),
         await aget_county_boundaries(aclient, state='Alabama')),
        (get_state_boundaries(client, state='01'),
         await aget_state_boundaries(aclient, state='01')),
        (get_state_codes(client), await aget_state_codes(aclient)),
        (get_county_codes(client, state='AL'),
         await aget_county_codes(aclient, state='AL')),
    ]
    for sync_df, async_df in pairs:
        assert sync_df.drop(columns='geometry', errors='ignore').equals(
            async_df.drop(columns='geometry', errors='ignore'))


def test_state_case_ignored(client):
    for state in ('ri', 'RI', '44', 'rhode island', ' Rhode Island '):
        assert set(get_county_boundaries(client, state=state).STUSPS) == {'RI'}
        assert get_state_boundaries(client, state=state).STATEFP.tolist() == ['44']


def test_downloads_follow_the_clients_cache(client, server):
    url = boundaries._boundaries_url('20m', DEFAULT)
    # This client has no cache, and nothing else keeps the files.
    states = get_state_boundaries(client)
    states['EXTRA'] = 1
    assert 'EXTRA' not in get_state_boundaries(client)
    assert server.requests == {url: 2}
    cache = SqliteCache()
    cached = make_client(transport=server, cache=cache)
    get_state_boundaries(cached)
    get_county_boundaries(cached, state='RI')
    assert server.requests == {url: 3}
    cache.clear()
    get_county_codes(cached)
    assert server.requests == {url: 4}


@pytest.mark.asyncio
async def test_async_downloads_follow_the_clients_cache(aclient, aserver):
    url = boundaries._boundaries_url('20m', DEFAULT)
    await aget_state_boundaries(aclient)
    await aget_state_boundaries(aclient, state='RI')
    assert aserver.requests == {url: 2}
    async with make_client(transport=aserver, cache=':memory:',
                           sync=False) as cached:
        await aget_state_boundaries(cached)
        await aget_state_boundaries(cached)
    assert aserver.requests == {url: 3}


def test_missing_vintage_raises(client):
    with pytest.raises(CensusHTTPError, match='404'):
        get_state_boundaries(client, vintage=1999)


def test_zip_without_geodatabase():
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, 'w') as zf:
        zf.writestr('README.txt', 'no geodatabase here')
    with pytest.raises(ValueError, match='Geodatabase not found'):
        boundaries._read_layer(buf.getvalue(), 'cb_2021_us_state_20m')


def test_shapes_are_read(client):
    df = get_state_boundaries(client, state='RI')
    assert df.crs.to_epsg() == 4269
    assert df.geometry.iloc[0].bounds == (1.0, 0.0, 2.0, 1.0)


# ---------------------------------------------------------------------------
# Live tests: the real files, from www2.census.gov
# ---------------------------------------------------------------------------

@pytest.fixture
def live_client():
    return make_client(cache='testing.db')


@pytest.mark.network
def test_live_county_boundaries(live_client):
    df = get_county_boundaries(live_client).set_index('GEOID')
    assert len(df) > 3000
    autauga = df.loc['01001']
    assert (autauga.STATE_NAME, autauga.STUSPS, autauga.NAME) == (
        'Alabama', 'AL', 'Autauga')
    assert len(get_county_boundaries(live_client, state='Alabama')) == 67
    assert set(get_state_codes(live_client).columns) == set(
        boundaries._STATE_CODE_COLUMNS)


@pytest.mark.network
def test_live_other_vintage(live_client):
    # The download URL and layer names follow the vintage.
    df = get_state_boundaries(live_client, state='RI', vintage=2023)
    assert df.NAME.tolist() == ['Rhode Island']


@pytest.mark.network
@pytest.mark.asyncio
async def test_live_async(live_client):
    async with make_client(cache='testing.db', sync=False) as aclient:
        df = await aget_county_codes(aclient, state='RI')
    assert df.equals(get_county_codes(live_client, state='RI'))
