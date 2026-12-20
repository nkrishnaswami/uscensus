import httpx
import pandas as pd
import pytest

from uscensus.geo import zcta
from uscensus.geo.zcta import (
    aassign_zips,
    aget_zcta_relationships,
    assign_zips,
    get_zcta_relationships,
    normalize_zip,
)
from uscensus.util.datastores import AsyncNopDataStore, SyncNopDataStore
from uscensus.util.webcache import make_client

# ---------------------------------------------------------------------------
# A fake relationship file server
# ---------------------------------------------------------------------------

_HEADER = ('\ufeffOID_ZCTA5_20|GEOID_ZCTA5_20|NAMELSAD_ZCTA5_20|AREALAND_ZCTA5_20|'
           'AREAWATER_ZCTA5_20|MTFCC_ZCTA5_20|CLASSFP_ZCTA5_20|FUNCSTAT_ZCTA5_20|'
           'OID_{t}_20|GEOID_{t}_20|NAMELSAD_{t}_20|AREALAND_{t}_20|'
           'AREAWATER_{t}_20|MTFCC_{t}_20|CLASSFP_{t}_20|FUNCSTAT_{t}_20|'
           'AREALAND_PART|AREAWATER_PART')


def _row(zcta_: str, zcta_land: int, geoid: str, name: str, land: int,
         part: int) -> str:
    z = (f'1|{zcta_}|ZCTA5 {zcta_}|{zcta_land}|0|G6350|B5|S' if zcta_
         else '|||||||')
    g = f'2|{geoid}|{name}|{land}|0|G4020|H1|A' if geoid else '|||||||'
    return f'{z}|{g}|{part}|0'


# Shaped like the real files: 00601 is mostly in Adjuntas, partly in
# Utuado, and mostly outside every place; the first row of each is a
# county's part outside every ZCTA.
COUNTY_ROWS = [
    _row('', 0, '01003', 'Baldwin County', 4117656199, 339765765),
    _row('00601', 1000, '72001', 'Adjuntas Municipio', 4000, 988),
    _row('00601', 1000, '72141', 'Utuado Municipio', 9000, 12),
    _row('02134', 500, '25025', 'Suffolk County', 2000, 500),
    _row('99999', 0, '25025', 'Suffolk County', 2000, 0),
]
PLACE_ROWS = [
    _row('00601', 1000, '7200358', 'Adjuntas zona urbana', 20, 12),
    _row('00601', 1000, '', '', 0, 988),
    _row('02134', 500, '2507000', 'Boston city', 1000, 500),
]


def _file(t: str, rows: list[str]) -> bytes:
    return ('\r\n'.join([_HEADER.format(t=t), *rows]) + '\r\n').encode('utf-8')


FILES = {
    zcta._url('county'): _file('COUNTY', COUNTY_ROWS),
    zcta._url('place'): _file('PLACE', PLACE_ROWS),
}


class FakeRelationshipServer:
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


class FakeRelationshipServerSync(FakeRelationshipServer, httpx.BaseTransport):
    pass


class FakeRelationshipServerAsync(FakeRelationshipServer,
                                  httpx.AsyncBaseTransport):
    pass


@pytest.fixture
def server() -> FakeRelationshipServerSync:
    return FakeRelationshipServerSync()


@pytest.fixture
def client(server) -> httpx.Client:
    return make_client(cache=SyncNopDataStore(), transport=server, sync=True)


@pytest.fixture
def aclient() -> httpx.AsyncClient:
    return make_client(cache=AsyncNopDataStore(),
                       transport=FakeRelationshipServerAsync(), sync=False)


# ---------------------------------------------------------------------------
# Offline tests
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('value,expected', [
    ('10118', '10118'),
    (' 10118 ', '10118'),
    ('10118-0110', '10118'),
    ('101180110', '10118'),
    (2134, '02134'),
    (2134.0, '02134'),
    ('601', '00601'),
    ('PO Box 12', None),
    ('1234567', None),
    (2134.5, None),
    (float('nan'), None),
    (None, None),
    ('', None),
])
def test_normalize_zip(value, expected):
    assert normalize_zip(value) == expected


def test_relationships(client):
    df = get_zcta_relationships(client)
    assert list(df.columns) == [
        'ZCTA', 'GEOID', 'STATEFP', 'NAME', 'AREALAND_ZCTA', 'AREALAND',
        'AREALAND_PART', 'ZCTA_LAND_SHARE', 'LAND_SHARE']
    # Parts of counties outside every ZCTA are left out.
    assert '01003' not in set(df.GEOID)
    adjuntas = df[(df.ZCTA == '00601') & (df.GEOID == '72001')].iloc[0]
    assert adjuntas.STATEFP == '72'
    assert adjuntas.ZCTA_LAND_SHARE == pytest.approx(0.988)
    assert adjuntas.LAND_SHARE == pytest.approx(0.247)
    # An all-water ZCTA has no land to share.
    assert pd.isna(df.loc[df.ZCTA == '99999', 'ZCTA_LAND_SHARE'].item())


def test_relationships_by_state(client):
    assert set(get_zcta_relationships(client, state='MA').ZCTA) == {'02134', '99999'}
    assert set(get_zcta_relationships(client, state='72').GEOID) == {'72001', '72141'}


def test_place_relationships_outside_places(client):
    df = get_zcta_relationships(client, 'place')
    outside = df[df.GEOID.isna()]
    assert list(outside.ZCTA) == ['00601']
    assert outside.NAME.isna().all()
    assert outside.ZCTA_LAND_SHARE.item() == pytest.approx(0.988)


def test_invalid_geography(client):
    with pytest.raises(ValueError, match="Invalid geography 'tract'"):
        get_zcta_relationships(client, 'tract')


def test_assign_zips(client):
    zips = pd.Series(['00601', '02134-1234', 2134, '10118', 'PO Box', None],
                     index=list('abcdef'))
    result = assign_zips(client, zips)
    assert list(result.index) == list('abcdef')
    assert list(result.columns) == ['ZCTA', 'GEOID', 'STATEFP', 'NAME',
                                    'ZCTA_LAND_SHARE', 'OVERLAPS']
    assert list(result.GEOID[:3]) == ['72001', '25025', '25025']
    assert list(result.OVERLAPS[:3]) == [2, 1, 1]
    assert result.ZCTA['b'] == '02134'
    # 10118 has no ZCTA (it's one building's ZIP code), and the rest
    # aren't ZIP codes.
    assert result.iloc[3:].isna().all().all()


def test_assign_zips_min_share(client):
    result = assign_zips(client, ['00601', '02134'], min_share=0.99)
    assert result.GEOID.isna().tolist() == [True, False]
    assert result.ZCTA.isna().tolist() == [True, False]


def test_assign_zips_to_places_ignores_the_part_outside_places(client):
    result = assign_zips(client, ['00601', '02134'], 'place')
    assert list(result.NAME) == ['Adjuntas zona urbana', 'Boston city']
    assert result.ZCTA_LAND_SHARE[0] == pytest.approx(0.012)
    assert list(result.OVERLAPS) == [1, 1]


def test_download_cached_per_client(client, server):
    get_zcta_relationships(client, state='MA')
    assign_zips(client, ['02134'])
    assert server.requests == {zcta._url('county'): 1}


@pytest.mark.asyncio
async def test_async_twins_match_sync(client, aclient):
    pd.testing.assert_frame_equal(
        await aget_zcta_relationships(aclient, 'place', state='MA'),
        get_zcta_relationships(client, 'place', state='MA'))
    pd.testing.assert_frame_equal(
        await aassign_zips(aclient, ['00601', '02134'], min_share=0.5),
        assign_zips(client, ['00601', '02134'], min_share=0.5))


# ---------------------------------------------------------------------------
# Live tests
# ---------------------------------------------------------------------------

@pytest.mark.network
def test_live_assign_zips():
    client = make_client(cache=SyncNopDataStore(), sync=True)
    result = assign_zips(client, ['57770', '02138', '10118'])
    assert list(result.GEOID[:2]) == ['46102', '25017']
    assert pd.isna(result.GEOID[2])
