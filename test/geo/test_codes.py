import io
import zipfile

import httpx
import pandas as pd
import pytest

from uscensus.geo import codes
from uscensus.geo.codes import (
    aget_county_subdivision_codes,
    aget_gnis_codes,
    aget_place_codes,
    get_county_subdivision_codes,
    get_gnis_codes,
    get_place_codes,
)
from uscensus.util.datastores import AsyncNopDataStore, SyncNopDataStore
from uscensus.util.errors import CensusHTTPError
from uscensus.util.webcache import make_client

# ---------------------------------------------------------------------------
# A fake reference file server
# ---------------------------------------------------------------------------

# Excerpts of the real files, laid out the same way. The county
# subdivision file is UTF-8 with accents; GNIS's has a byte order mark
# and CRLF line ends, and comes zipped.
COUSUBS = '''\
STATE|STATEFP|COUNTYFP|COUNTYNAME|COUSUBFP|COUSUBNS|COUSUBNAME|CLASSFP|FUNCSTAT
MI|26|021|Berrien County|17320|01625988|Coloma city|C5|A
MI|26|021|Berrien County|17340|01626124|Coloma charter township|T1|A
MI|26|157|Tuscola County|13420|01625064|Caro city|C5|A
NM|35|013|Doña Ana County|91740|00936889|Las Cruces CCD|Z5|S
'''
PLACES = '''\
STATE|STATEFP|COUNTYFP|COUNTYNAME|PLACEFP|PLACENS|PLACENAME|TYPE|CLASSFP|FUNCSTAT
MI|26|157|Tuscola County|13420|02394278|Caro city|INCORPORATED PLACE|C1|A
NY|36|005|Bronx County|51000|02395220|New York city|INCORPORATED PLACE|C1|A
NY|36|047|Kings County|51000|02395220|New York city|INCORPORATED PLACE|C1|A
'''
GNIS_HEADER = ('feature_id|feature_name|feature_class|census_code|'
               'census_class_code|gsa_code|opm_code|state_name|state_numeric|'
               'county_sequence|county_name|county_numeric|date_created|'
               'date_edited|bgn_type|bgn_authority|bgn_date|prim_lat_dms|'
               'prim_long_dms|prim_lat_dec|prim_long_dec')
GNIS_MI = [
    ('622746|Caro|Populated Place|13420|P1|||Michigan|26|1|Tuscola|157|'
     '|||||432928N|0832348W|43.4911|-83.3966'),
    ('1626124|Charter Township of Coloma|Civil|17340|T1|||Michigan|26|1|'
     'Berrien|021||||||||'),
]
GNIS_RI = [
    ('1217464|Galilee|Populated Place|28540|U6|||Rhode Island|44|1|'
     'Washington|009||||||412238N|0713037W|41.377195|-71.5102673'),
]


def _gnis_zip(rows: list[str], name: str) -> bytes:
    text = '\ufeff' + '\r\n'.join([GNIS_HEADER, *rows]) + '\r\n'
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, 'w') as zf:
        zf.writestr(f'Text/{name}.txt', text.encode('utf-8'))
        zf.writestr(f'{name}_Text.xml', '<metadata/>')
    return buffer.getvalue()


FILES = {
    f'{codes.REFERENCE_URL}national_cousub2020.txt': COUSUBS.encode('utf-8'),
    f'{codes.REFERENCE_URL}national_place_by_county2020.txt':
        PLACES.encode('utf-8'),
    f'{codes.GNIS_URL}FedCodes_National_Text.zip':
        _gnis_zip(GNIS_MI + GNIS_RI, 'FederalCodes_National'),
    f'{codes.GNIS_URL}FedCodes_MI_Text.zip':
        _gnis_zip(GNIS_MI, 'FederalCodes_MI'),
    f'{codes.GNIS_URL}FedCodes_RI_Text.zip':
        _gnis_zip(GNIS_RI, 'FederalCodes_RI'),
}


class FakeReferenceServer:
    """Serves the files above, counting the requests for each."""

    def __init__(self) -> None:
        self.requests: dict[str, int] = {}

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        self.requests[url] = self.requests.get(url, 0) + 1
        if url in FILES:
            return httpx.Response(200, content=FILES[url])
        return httpx.Response(404, text='Not Found')

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        return self.handle_request(request)


class FakeReferenceServerSync(FakeReferenceServer, httpx.BaseTransport):
    pass


class FakeReferenceServerAsync(FakeReferenceServer, httpx.AsyncBaseTransport):
    pass


@pytest.fixture
def server() -> FakeReferenceServerSync:
    return FakeReferenceServerSync()


@pytest.fixture
def client(server) -> httpx.Client:
    return make_client(cache=SyncNopDataStore(), transport=server, sync=True)


@pytest.fixture
def aserver() -> FakeReferenceServerAsync:
    return FakeReferenceServerAsync()


@pytest.fixture
def aclient(aserver) -> httpx.AsyncClient:
    return make_client(cache=AsyncNopDataStore(), transport=aserver, sync=False)


# ---------------------------------------------------------------------------
# Offline tests
# ---------------------------------------------------------------------------

def test_county_subdivision_codes(client):
    df = get_county_subdivision_codes(client)
    assert list(df.columns) == [
        'GEOID', 'STATEFP', 'STUSPS', 'COUNTYFP', 'COUNTY_NAME', 'COUSUBFP',
        'COUSUBNS', 'NAME', 'CLASSFP', 'FUNCSTAT']
    caro = df.set_index('GEOID').loc['2615713420']
    assert caro.NAME == 'Caro city'
    assert caro.COUNTY_NAME == 'Tuscola County'
    assert caro.FUNCSTAT == 'A'
    assert df.loc[df.STATEFP == '35', 'COUNTY_NAME'].item() == 'Doña Ana County'


@pytest.mark.parametrize('state', ['MI', 'mi', '26'])
def test_county_subdivision_codes_by_state(client, state):
    df = get_county_subdivision_codes(client, state=state)
    assert set(df.STUSPS) == {'MI'}
    assert len(df) == 3


@pytest.mark.parametrize('county', ['021', 'Berrien', 'Berrien County',
                                    'berrien county'])
def test_county_subdivision_codes_by_county(client, county):
    df = get_county_subdivision_codes(client, state='MI', county=county)
    assert list(df.NAME) == ['Coloma city', 'Coloma charter township']


def test_county_by_name_ignores_accents(client):
    df = get_county_subdivision_codes(client, state='NM', county='Dona Ana')
    assert list(df.NAME) == ['Las Cruces CCD']


def test_county_requires_state(client):
    with pytest.raises(ValueError, match='county requires state'):
        get_county_subdivision_codes(client, county='021')


def test_invalid_state(client):
    with pytest.raises(ValueError, match='Invalid state'):
        get_place_codes(client, state='ZZ')


def test_place_codes_row_per_county(client):
    df = get_place_codes(client)
    nyc = df[df.GEOID == '3651000']
    assert list(nyc.COUNTYFP) == ['005', '047']
    assert set(nyc.NAME) == {'New York city'}
    assert list(df.columns)[:3] == ['GEOID', 'STATEFP', 'STUSPS']
    assert get_place_codes(client, state='NY', county='Kings').GEOID.item() \
        == '3651000'


def test_gnis_codes(client, server):
    df = get_gnis_codes(client)
    assert list(df.columns) == [
        'GNIS_ID', 'NAME', 'FEATURE_CLASS', 'CENSUS_CODE', 'CLASSFP',
        'STATEFP', 'STUSPS', 'COUNTYFP', 'COUNTY_NAME', 'LATITUDE',
        'LONGITUDE']
    caro = df.set_index('GNIS_ID').loc['00622746']
    assert caro.NAME == 'Caro'
    assert caro.CENSUS_CODE == '13420'
    assert caro.STUSPS == 'MI'
    assert caro.LATITUDE == pytest.approx(43.4911)
    # Missing coordinates are NaN, not strings.
    assert pd.isna(df.set_index('GNIS_ID').loc['01626124', 'LATITUDE'])
    assert server.requests == {f'{codes.GNIS_URL}FedCodes_National_Text.zip': 1}


def test_gnis_codes_state_file(client, server):
    df = get_gnis_codes(client, state='RI')
    assert list(df.NAME) == ['Galilee']
    assert list(server.requests) == [f'{codes.GNIS_URL}FedCodes_RI_Text.zip']


def test_gnis_codes_feature_class_and_county(client):
    civil = get_gnis_codes(client, feature_class='Civil')
    assert list(civil.NAME) == ['Charter Township of Coloma']
    tuscola = get_gnis_codes(client, state='MI', county='Tuscola',
                             feature_class='Populated Place')
    assert list(tuscola.NAME) == ['Caro']


def test_gnis_invalid_state_code(client):
    with pytest.raises(ValueError, match='Invalid state'):
        get_gnis_codes(client, state='99')


def test_download_cached_per_client(client, server):
    get_place_codes(client, state='MI')
    get_place_codes(client, state='NY')
    assert server.requests == {
        f'{codes.REFERENCE_URL}national_place_by_county2020.txt': 1}


def test_missing_file_raises(client):
    with pytest.raises(CensusHTTPError):
        codes._get_table(client, f'{codes.REFERENCE_URL}missing.txt')


@pytest.mark.asyncio
async def test_async_twins_match_sync(client, aclient, aserver):
    pd.testing.assert_frame_equal(
        await aget_county_subdivision_codes(aclient, state='MI'),
        get_county_subdivision_codes(client, state='MI'))
    pd.testing.assert_frame_equal(await aget_place_codes(aclient),
                                  get_place_codes(client))
    pd.testing.assert_frame_equal(
        await aget_gnis_codes(aclient, state='RI', feature_class='Populated Place'),
        get_gnis_codes(client, state='RI', feature_class='Populated Place'))
    await aget_place_codes(aclient, state='NY')
    assert aserver.requests[
        f'{codes.REFERENCE_URL}national_place_by_county2020.txt'] == 1


# ---------------------------------------------------------------------------
# Live tests
# ---------------------------------------------------------------------------

@pytest.mark.network
def test_live_codes():
    client = make_client(cache=SyncNopDataStore(), sync=True)
    caro = get_county_subdivision_codes(client, state='MI', county='Tuscola')
    assert 'Caro city' in set(caro.NAME)
    nyc = get_place_codes(client, state='NY')
    assert set(nyc.loc[nyc.GEOID == '3651000', 'COUNTYFP']) == {
        '005', '047', '061', '081', '085'}
    galilee = get_gnis_codes(client, state='RI', feature_class='Populated Place')
    assert 'Galilee' in set(galilee.NAME)
