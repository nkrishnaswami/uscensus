import gzip

import httpx
import pandas as pd
import pytest

from uscensus import lodes
from uscensus.geo import geoid
from uscensus.lodes import (
    CROSSWALK_VINTAGE,
    LODES_URL,
    aget_lodes,
    aget_lodes_crosswalk,
    get_lodes,
    get_lodes_crosswalk,
)
from uscensus.util.errors import CensusHTTPError
from uscensus.util.webcache import fetch, make_client

# ---------------------------------------------------------------------------
# A fake LODES server
# ---------------------------------------------------------------------------

# Rhode Island blocks: two in tract 44007000100 (in place 4459000), one
# in 44007000200 (in no place) and one in Bristol County (44001).
B1, B2, B3, B4 = ('440070001001000', '440070001001001', '440070002001000',
                  '440010301001000')
# Massachusetts homes, and a home in a state without a crosswalk.
M1, M2, ABROAD = '250056322002033', '250056322002034', '990000000000000'

WAC = f'''\
w_geocode,C000,CA01,CNS01,createdate
{B1},10,4,1,20261014
{B2},5,1,0,20261014
{B3},7,2,3,20261014
{B4},3,3,0,20261014
'''
RAC = f'''\
h_geocode,C000,CA01,createdate
{B1},6,1,20261014
{B3},4,2,20261014
{B4},2,0,20261014
'''
OD_MAIN = f'''\
w_geocode,h_geocode,S000,SA01,createdate
{B1},{B3},4,1,20261014
{B1},{B4},2,0,20261014
{B2},{B3},1,1,20261014
{B4},{B1},3,2,20261014
'''
OD_AUX = f'''\
w_geocode,h_geocode,S000,SA01,createdate
{B1},{M1},5,1,20261014
{B3},{ABROAD},1,0,20261014
{B2},{M2},2,2,20261014
'''
# The same Massachusetts home twice.
OD_AUX_REPEATED = f'''\
w_geocode,h_geocode,S000,SA01,createdate
{B1},{M1},5,1,20261014
{B2},{M1},2,2,20261014
'''
RI_XWALK = f'''\
tabblk2020,st,cty,stplc,cbsa,stcd119,stsldu,blklatdd,blklondd,createdate
{B1},44,44007,4459000,39300,4401,44001,41.82,-71.41,20261014
{B2},44,44007,4459000,39300,4401,44001,41.83,-71.42,20261014
{B3},44,44007,9999999,39300,4402,44002,41.84,-71.43,20261014
{B4},44,44001,9999999,39300,4401,44003,41.70,-71.28,20261014
'''
# Massachusetts's has no upper chamber column, and names its districts
# after another Congress, to check the column is found by pattern.
MA_XWALK = f'''\
tabblk2020,st,cty,stplc,cbsa,stcd118,createdate
{M1},25,25005,2523000,39300,2504,20261014
{M2},25,25005,9999999,14460,2504,20261014
250056322002035,25,25005,9999999,14460,2504,20261014
'''


def _gz(text: str) -> bytes:
    return gzip.compress(text.encode())


RI = f'{LODES_URL}ri/'
FILES = {
    f'{RI}wac/ri_wac_S000_JT00_2023.csv.gz': _gz(WAC),
    f'{RI}rac/ri_rac_SE01_JT01_2023.csv.gz': _gz(RAC),
    f'{RI}od/ri_od_main_JT00_2023.csv.gz': _gz(OD_MAIN),
    f'{RI}od/ri_od_aux_JT00_2023.csv.gz': _gz(OD_AUX),
    f'{RI}od/ri_od_aux_JT01_2023.csv.gz': _gz(OD_AUX_REPEATED),
    f'{RI}ri_xwalk.csv.gz': _gz(RI_XWALK),
    f'{LODES_URL}ma/ma_xwalk.csv.gz': _gz(MA_XWALK),
}


class FakeLodesServer:
    """Serves the files above, recording the URLs requested; a 400 for
    the 2003 files.
    """

    def __init__(self) -> None:
        self.requests: list[str] = []

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        self.requests.append(url)
        if url in FILES:
            return httpx.Response(200, content=FILES[url])
        if '2003' in url:
            return httpx.Response(400, text='Bad Request')
        return httpx.Response(404, text='Not Found')

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        return self.handle_request(request)


class FakeLodesServerSync(FakeLodesServer, httpx.BaseTransport):
    pass


class FakeLodesServerAsync(FakeLodesServer, httpx.AsyncBaseTransport):
    pass


@pytest.fixture
def server() -> FakeLodesServerSync:
    return FakeLodesServerSync()


@pytest.fixture
def client(server) -> httpx.Client:
    return make_client(transport=server, sync=True)


@pytest.fixture
def aclient() -> httpx.AsyncClient:
    return make_client(transport=FakeLodesServerAsync(), sync=False)


# ---------------------------------------------------------------------------
# Offline tests
# ---------------------------------------------------------------------------

def test_blocks(client):
    df = get_lodes(client, 'wac', 'RI', 2023)
    assert list(df.columns) == ['GEOID', 'C000', 'CA01', 'CNS01']
    assert df.GEOID.tolist() == [B1, B2, B3, B4]
    assert df.C000.tolist() == [10, 5, 7, 3]
    assert df.attrs == {'level': 'block', 'dataset': 'lodes',
                        'source_vintage': 2023, 'vintage': 2020}
    # geoid uses the GEOID column.
    assert geoid(df).tolist() == [B1, B2, B3, B4]


@pytest.mark.parametrize('level,expected', [
    ('block group', {'440010301001': 3, '440070001001': 15,
                     '440070002001': 7}),
    ('tract', {'44001030100': 3, '44007000100': 15, '44007000200': 7}),
    ('county', {'44001': 3, '44007': 22}),
    ('state', {'44': 25}),
])
def test_prefix_levels(client, level, expected):
    df = get_lodes(client, 'wac', '44', 2023, level=level)
    assert dict(zip(df.GEOID, df.C000)) == expected
    assert df.attrs['vintage'] == 2020


def test_within(client):
    df = get_lodes(client, 'wac', 'RI', 2023, level='tract',
                   within=['44007000100', '44001'])
    assert dict(zip(df.GEOID, df.C000)) == {'44001030100': 3,
                                            '44007000100': 15}


def test_crosswalk_level_drops_blocks_in_none(client):
    # Segment and job type name the file.
    df = get_lodes(client, 'rac', 'RI', 2023, segment='SE01',
                   job_type='JT01', level='place')
    assert dict(zip(df.GEOID, df.C000)) == {'4459000': 6}
    # The places are more recent than the blocks.
    assert df.attrs == {'level': 'place', 'dataset': 'lodes',
                        'source_vintage': 2023, 'vintage': CROSSWALK_VINTAGE}


def test_od_pairs(client):
    df = get_lodes(client, 'od', 'RI', 2023, level='county')
    assert list(df.columns) == ['WORK_GEOID', 'HOME_GEOID', 'S000', 'SA01']
    assert df.set_index(['WORK_GEOID', 'HOME_GEOID']).S000.to_dict() == {
        ('44001', '44007'): 3, ('44007', '44001'): 2, ('44007', '44007'): 5}
    homes = get_lodes(client, 'od', 'RI', 2023, home_within='44007',
                      work_within=B1)
    assert homes[['WORK_GEOID', 'HOME_GEOID']].values.tolist() == [[B1, B3]]


def test_od_aux_reads_other_states_crosswalks(client, server):
    df = get_lodes(client, 'od', 'RI', 2023, part='aux',
                   level='congressional district')
    # The home abroad is dropped; Massachusetts's districts are found
    # in its stcd118 column.
    assert df.set_index(['WORK_GEOID', 'HOME_GEOID']).S000.to_dict() == {
        ('4401', '2504'): 7}
    assert f'{LODES_URL}ma/ma_xwalk.csv.gz' in server.requests


def test_chunks_reread_other_states(client, server, monkeypatch):
    # One row per chunk: the second Massachusetts home is not among the
    # blocks kept from its crosswalk, so it is read again.
    monkeypatch.setattr(lodes, 'CHUNK_ROWS', 1)
    df = get_lodes(client, 'od', 'RI', 2023, part='aux',
                   level='metropolitan statistical area/micropolitan '
                         'statistical area')
    assert df.set_index(['WORK_GEOID', 'HOME_GEOID']).S000.to_dict() == {
        ('39300', '14460'): 2, ('39300', '39300'): 5}
    assert server.requests.count(f'{LODES_URL}ma/ma_xwalk.csv.gz') == 2
    # Prefix levels add up parts across chunks too.
    df = get_lodes(client, 'wac', 'RI', 2023, level='county')
    assert dict(zip(df.GEOID, df.C000)) == {'44001': 3, '44007': 22}


def test_chunks_keep_blocks_already_read(client, server, monkeypatch):
    monkeypatch.setattr(lodes, 'CHUNK_ROWS', 1)
    df = get_lodes(client, 'od', 'RI', 2023, part='aux', job_type='JT01',
                   level='place')
    assert df.set_index(['WORK_GEOID', 'HOME_GEOID']).S000.to_dict() == {
        ('4459000', '2523000'): 7}
    assert server.requests.count(f'{LODES_URL}ma/ma_xwalk.csv.gz') == 1


def test_nothing_left_to_map(client):
    # No workplaces in Bristol County: no crosswalk is needed.
    df = get_lodes(client, 'od', 'RI', 2023, part='aux', level='place',
                   work_within='44001')
    assert df.empty
    assert list(df.columns) == ['WORK_GEOID', 'HOME_GEOID', 'S000', 'SA01']


def test_missing_crosswalk_column(client):
    with pytest.raises(ValueError, match="No 'state legislative district "
                                         r"\(upper chamber\)' column"):
        get_lodes(client, 'od', 'RI', 2023, part='aux',
                  level='state legislative district (upper chamber)')


@pytest.mark.parametrize('kwargs,match', [
    ({'kind': 'jobs'}, "Unknown kind 'jobs'"),
    ({'job_type': 'JT09'}, "Unknown job type 'JT09'"),
    ({'segment': 'S999'}, "Unknown segment 'S999'"),
    ({'kind': 'od', 'part': 'side'}, "Unknown part 'side'"),
    ({'level': 'block'*2}, 'Cannot add up LODES blocks'),
    ({'year': 2001}, 'LODES starts in 2002'),
    ({'kind': 'od', 'segment': 'SA01'}, 'a column for each segment'),
    ({'kind': 'od', 'within': '44'}, 'Use home_within or work_within'),
    ({'part': 'aux'}, 'part is for origin-destination files'),
    ({'home_within': '44'}, 'are for origin-destination files'),
    ({'within': 'Providence'}, 'must be GEOID prefixes'),
    ({'within': []}, 'must be GEOID prefixes'),
    ({'state': '03'}, "No LODES files for state '03'"),
    ({'state': 'ZZ'}, 'Invalid state'),
])
def test_invalid(client, kwargs, match):
    args = {'kind': 'wac', 'state': 'RI', 'year': 2023, **kwargs}
    with pytest.raises(ValueError, match=match):
        get_lodes(client, args.pop('kind'), args.pop('state'),
                  args.pop('year'), **args)


def test_missing_file(client):
    with pytest.raises(ValueError, match='No LODES file '
                                         'ri_wac_S000_JT04_2008.csv.gz'):
        get_lodes(client, 'wac', 'RI', 2008, job_type='JT04')
    # Other errors are the service's.
    with pytest.raises(CensusHTTPError):
        get_lodes(client, 'wac', 'RI', 2003)


@pytest.mark.parametrize('pyarrow', [True, False])
def test_crosswalk_readers_agree(client, monkeypatch, pyarrow):
    if not pyarrow:
        monkeypatch.setattr(lodes.importlib.util, 'find_spec',
                            lambda name: None)
    df = get_lodes_crosswalk(client, 'RI', columns=['stplc'])
    assert df.stplc.tolist() == ['4459000', '4459000', '9999999', '9999999']
    places = get_lodes(client, 'rac', 'RI', 2023, segment='SE01',
                       job_type='JT01', level='place')
    assert dict(zip(places.GEOID, places.C000)) == {'4459000': 6}


def test_crosswalk(client):
    df = get_lodes_crosswalk(client, 'RI')
    assert df.columns[0] == 'tabblk2020' and len(df) == 4
    assert df.blklatdd.tolist() == [41.82, 41.83, 41.84, 41.70]
    some = get_lodes_crosswalk(client, '44', columns=['stplc', 'tabblk2020'])
    assert list(some.columns) == ['tabblk2020', 'stplc']
    assert some.stplc.tolist()[2] == '9999999'
    with pytest.raises(ValueError, match=r"No such crosswalk columns: \['zz'\]"):
        get_lodes_crosswalk(client, 'RI', columns=['zz'])
    with pytest.raises(ValueError, match='No LODES files'):
        get_lodes_crosswalk(client, '03')


@pytest.mark.asyncio
async def test_async_matches_sync(client, aclient):
    for args, kwargs in [(('wac', 'RI', 2023), {'level': 'tract'}),
                         (('od', 'RI', 2023), {'part': 'aux',
                                               'level': 'place'})]:
        pd.testing.assert_frame_equal(
            await aget_lodes(aclient, *args, **kwargs),
            get_lodes(client, *args, **kwargs))
    pd.testing.assert_frame_equal(
        await aget_lodes_crosswalk(aclient, 'RI', columns=['cty']),
        get_lodes_crosswalk(client, 'RI', columns=['cty']))
    with pytest.raises(ValueError, match='No LODES file'):
        await aget_lodes(aclient, 'wac', 'RI', 2008)
    with pytest.raises(CensusHTTPError):
        await aget_lodes(aclient, 'wac', 'RI', 2003)


# ---------------------------------------------------------------------------
# Live test
# ---------------------------------------------------------------------------

@pytest.mark.network
def test_live_lodes():
    client = make_client(sync=True)
    blocks = get_lodes(client, 'wac', 'RI', 2023)
    counties = get_lodes(client, 'wac', 'RI', 2023, level='county')
    assert counties.C000.sum() == blocks.C000.sum() > 400_000
    assert set(counties.GEOID) == {'44001', '44003', '44005', '44007',
                                   '44009'}
    districts = get_lodes(client, 'od', 'RI', 2023,
                          level='congressional district')
    assert set(districts.WORK_GEOID) == {'4401', '4402'}
    # CROSSWALK_VINTAGE is for this release: update both together.
    version = fetch(client, f'{LODES_URL}ri/version.txt').text
    assert 'Version 8.5' in version
