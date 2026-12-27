import io
import zipfile

import httpx
import pandas as pd
import pytest

from uscensus.geo.gazetteer import (
    GAZETTEER_URL,
    aget_gazetteer,
    get_gazetteer,
)
from uscensus.geo.tigerweb import geoid
from uscensus.util.errors import CensusHTTPError
from uscensus.util.webcache import make_client

# ---------------------------------------------------------------------------
# A fake Gazetteer server
# ---------------------------------------------------------------------------

# Excerpts of the real files, laid out the same way: through 2024
# tab-delimited, with each line padded with spaces (and the numbers
# within their fields too, in 2010 and 2012); Latin-1 in 2010; pipes,
# and GEOIDFQ, from 2025.
COUNTIES_2010 = (
    'USPS\tGEOID\tANSICODE\tNAME\tPOP10\tHU10\tALAND\tAWATER\tALAND_SQMI\t'
    'AWATER_SQMI\tINTPTLAT\tINTPTLONG          \n'
    'NM\t35013\t00929112\tDoña Ana County\t209233\t81492\t9860565463\t'
    '16068186\t    3807.191\t       6.204\t 32.350526\t-106.832034     \n'
    'RI\t44001\t01219777\tBristol County\t49875\t20850\t62584939\t53316445\t'
    '      24.164\t      20.586\t 41.705271\t -71.285053     \n'
)
COUNTIES_2023 = (
    'USPS\tGEOID\tANSICODE\tNAME\tALAND\tAWATER\tALAND_SQMI\tAWATER_SQMI\t'
    'INTPTLAT\tINTPTLONG          \n'
    'RI\t44001\t01219777\tBristol County\t62500773\t53359134\t24.132\t'
    '20.602\t41.70684\t-71.286687     \n'
    'VT\t50007\t01461760\tChittenden County\t1388774556\t166461577\t536.209\t'
    '64.271\t44.460806\t-73.071976     \n'
)
TRACTS_2023_RI = (
    'USPS\tGEOID\tALAND\tAWATER\tALAND_SQMI\tAWATER_SQMI\tINTPTLAT\t'
    'INTPTLONG          \n'
    'RI\t44001030100\t4315236\t2694391\t1.666\t1.04\t41.7442752\t'
    '-71.3457473     \n'
)
CDS_2023 = (
    'USPS\tGEOID\tALAND\tAWATER\tALAND_SQMI\tAWATER_SQMI\tINTPTLAT\t'
    'INTPTLONG          \n'
    'RI\t4401\t693809099\t628713500\t267.881\t242.748\t41.630677\t'
    '-71.328672     \n'
    'VT\t5000\t23873457570\t1035052227\t9217.629\t399.637\t44.075207\t'
    '-72.662334     \n'
)
ZCTAS_2023 = (
    'GEOID\tALAND\tAWATER\tALAND_SQMI\tAWATER_SQMI\tINTPTLAT\tINTPTLONG     \n'
    '02861\t21927178\t1193306\t8.466\t0.461\t41.879397\t-71.353355     \n'
)
CBSAS_2023 = (
    'CSAFP\tGEOID\tNAME\tCBSA_TYPE\tALAND\tAWATER\tALAND_SQMI\tAWATER_SQMI\t'
    'INTPTLAT\tINTPTLONG     \n'
    '\t10100\tAberdeen, SD Micro Area\t2\t7211193071\t71713779\t2784.258\t'
    '27.689\t45.592047\t-98.34706     \n'
    '148\t39300\tProvidence-Warwick, RI-MA Metro Area\t1\t4116166389\t'
    '1350478808\t1589.264\t521.425\t41.723407\t-71.396879     \n'
)
COUNTIES_2025 = (
    'USPS|GEOID|GEOIDFQ|ANSICODE|NAME|ALAND|AWATER|ALAND_SQMI|AWATER_SQMI|'
    'INTPTLAT|INTPTLONG\n'
    'RI|44001|0500000US44001|01219777|Bristol County|62500773|53359134|'
    '24.132|20.602|41.70684|-71.286687\n'
)


def _zip(name: str, text: str, encoding: str = 'utf-8') -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, 'w') as zf:
        zf.writestr(f'{name}.txt', text.encode(encoding))
    return buffer.getvalue()


def _listing(*names: str) -> bytes:
    links = ''.join(f'<a href="{n}">{n}</a>\n' for n in names)
    return (f'<html><body><a href="?C=N;O=D">Name</a>\n<a href="/geo/">'
            f'Parent Directory</a>\n{links}</body></html>').encode()


Y2023 = f'{GAZETTEER_URL}2023_Gazetteer/'
Y2025 = f'{GAZETTEER_URL}2025_Gazetteer/'
FILES = {
    # 2010: at the top level, next to the 2000 files.
    GAZETTEER_URL: _listing('2012_Gazetteer/', 'counties.zip',
                            'Gaz_counties_national.zip',
                            'counties_list_44.txt'),
    f'{GAZETTEER_URL}Gaz_counties_national.zip':
        _zip('Gaz_counties_national', COUNTIES_2010, 'latin-1'),
    Y2023: _listing('2023_Gaz_118CDs_national.zip',
                    '2023_Gaz_cbsa_national.zip',
                    '2023_Gaz_counties_national.zip',
                    '2023_Gaz_zcta_national.zip',
                    '2023_gaz_counties_44.txt', '2023_gaz_tracts_44.txt'),
    f'{Y2023}2023_Gaz_counties_national.zip':
        _zip('2023_Gaz_counties_national', COUNTIES_2023),
    f'{Y2023}2023_gaz_counties_44.txt': COUNTIES_2023.encode(),
    f'{Y2023}2023_gaz_tracts_44.txt': TRACTS_2023_RI.encode(),
    f'{Y2023}2023_Gaz_118CDs_national.zip':
        _zip('2023_Gaz_118CDs_national', CDS_2023),
    f'{Y2023}2023_Gaz_zcta_national.zip':
        _zip('2023_Gaz_zcta_national', ZCTAS_2023),
    f'{Y2023}2023_Gaz_cbsa_national.zip':
        _zip('2023_Gaz_cbsa_national', CBSAS_2023),
    Y2025: _listing('2025_Gaz_counties_national.zip'),
    f'{Y2025}2025_Gaz_counties_national.zip':
        _zip('2025_Gaz_counties_national', COUNTIES_2025),
}


class FakeGazetteerServer:
    """Serves the files above, recording the URLs requested."""

    def __init__(self) -> None:
        self.requests: list[str] = []

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        self.requests.append(url)
        if url in FILES:
            return httpx.Response(200, content=FILES[url])
        return httpx.Response(404, text='Not Found')

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        return self.handle_request(request)


class FakeGazetteerServerSync(FakeGazetteerServer, httpx.BaseTransport):
    pass


class FakeGazetteerServerAsync(FakeGazetteerServer, httpx.AsyncBaseTransport):
    pass


@pytest.fixture
def server() -> FakeGazetteerServerSync:
    return FakeGazetteerServerSync()


@pytest.fixture
def client(server) -> httpx.Client:
    return make_client(transport=server, sync=True)


# ---------------------------------------------------------------------------
# Offline tests
# ---------------------------------------------------------------------------

def test_padded_tab_delimited(client):
    counties = get_gazetteer(client, 'county', 2023)
    assert list(counties.columns) == [
        'USPS', 'GEOID', 'ANSICODE', 'NAME', 'ALAND', 'AWATER', 'ALAND_SQMI',
        'AWATER_SQMI', 'INTPTLAT', 'INTPTLONG']
    bristol = counties.iloc[0]
    # Codes keep their leading zeros; the padding is gone.
    assert (bristol.GEOID, bristol.ANSICODE, bristol.NAME) == (
        '44001', '01219777', 'Bristol County')
    assert bristol.ALAND == 62500773 and bristol.ALAND_SQMI == 24.132
    assert bristol.INTPTLONG == -71.286687
    assert pd.api.types.is_integer_dtype(counties['AWATER'])


def test_census_year_latin1_with_population(client, server):
    counties = get_gazetteer(client, 'county', 2010)
    assert server.requests[-1] == f'{GAZETTEER_URL}Gaz_counties_national.zip'
    assert counties.NAME.tolist() == ['Doña Ana County', 'Bristol County']
    assert counties.POP10.tolist() == [209233, 49875]
    # Numbers padded within their fields.
    assert counties.ALAND_SQMI.tolist() == [3807.191, 24.164]
    # 2010 has no files per state: the national file, selected.
    assert get_gazetteer(client, 'county', 2010, state='RI').GEOID.tolist() == [
        '44001']


def test_pipe_delimited_from_2025(client):
    counties = get_gazetteer(client, 'county', 2025)
    assert counties.GEOIDFQ.tolist() == ['0500000US44001']
    assert counties.ALAND.tolist() == [62500773]


def test_state_file(client, server):
    tracts = get_gazetteer(client, 'tract', 2023, state='RI')
    assert server.requests[-1] == f'{Y2023}2023_gaz_tracts_44.txt'
    assert tracts.GEOID.tolist() == ['44001030100']
    counties = get_gazetteer(client, 'county', '2023', state='44')
    assert server.requests[-1] == f'{Y2023}2023_gaz_counties_44.txt'
    assert counties.GEOID.tolist() == ['44001']


def test_state_selects_from_the_national_file(client, server):
    # Vermont has no county file of its own here; districts never do.
    counties = get_gazetteer(client, 'county', 2023, state='vt')
    assert server.requests[-1] == f'{Y2023}2023_Gaz_counties_national.zip'
    assert counties.GEOID.tolist() == ['50007']
    districts = get_gazetteer(client, 'congressional district', 2023,
                              state='RI')
    assert server.requests[-1] == f'{Y2023}2023_Gaz_118CDs_national.zip'
    assert districts.GEOID.tolist() == ['4401']


def test_attrs(client):
    tracts = get_gazetteer(client, 'tract', 2023, state='RI')
    assert tracts.attrs == {'level': 'tract', 'vintage': 2023}
    # Without geography code columns, geoid uses the GEOID column.
    assert geoid(tracts).tolist() == ['44001030100']


def test_levels_not_in_states(client):
    zctas = get_gazetteer(client, 'zcta', 2023)
    assert zctas.GEOID.tolist() == ['02861']
    assert zctas.attrs['level'] == 'zip code tabulation area'
    cbsas = get_gazetteer(
        client, 'metropolitan statistical area/micropolitan statistical area',
        2023)
    # A CBSA outside every CSA has no CSA code.
    assert cbsas.CSAFP.isna().tolist() == [True, False]
    assert cbsas.CBSA_TYPE.tolist() == ['2', '1']


@pytest.mark.parametrize('level,year,state,match', [
    ('block', 2023, None, "No Gazetteer file for level 'block'"),
    ('county', 2011, None, 'No Gazetteer files for 2011'),
    ('county', 2005, None, 'No Gazetteer files for 2005'),
    ('zcta', 2023, 'RI', 'not within states'),
    ('county', 2023, 'ZZ', 'Invalid state'),
    ('place', 2023, None, "No Gazetteer file for 'place' in 2023"),
])
def test_invalid(client, level, year, state, match):
    with pytest.raises(ValueError, match=match):
        get_gazetteer(client, level, year, state=state)


def test_missing_year_directory():
    client = make_client(transport=FakeGazetteerServerSync(), sync=True)
    with pytest.raises(CensusHTTPError):
        get_gazetteer(client, 'county', 2030)


@pytest.mark.asyncio
async def test_async_matches_sync(client):
    aclient = make_client(transport=FakeGazetteerServerAsync(), sync=False)
    for args, kwargs in [(('county', 2010), {}),
                         (('tract', 2023), {'state': 'RI'})]:
        pd.testing.assert_frame_equal(
            await aget_gazetteer(aclient, *args, **kwargs),
            get_gazetteer(client, *args, **kwargs))


# ---------------------------------------------------------------------------
# Live test
# ---------------------------------------------------------------------------

@pytest.mark.network
def test_live_gazetteer():
    client = make_client(sync=True)
    counties = get_gazetteer(client, 'county', 2023, state='RI')
    assert counties.GEOID.tolist() == ['44001', '44003', '44005', '44007',
                                       '44009']
    assert counties.ALAND_SQMI.sum() == pytest.approx(1033.9, abs=1)
    districts = get_gazetteer(client, 'congressional district', 2025,
                              state='RI')
    assert districts.GEOID.tolist() == ['4401', '4402']
    assert 'GEOIDFQ' in districts.columns
