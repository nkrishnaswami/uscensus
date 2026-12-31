import configparser
import io
import json
import zipfile
from pathlib import Path

import httpx
import numpy as np
import pandas as pd
import pytest

from uscensus.geo.crosswalk import (
    _Request,
    aget_crosswalk,
    apply_crosswalk,
    assignment_crosswalk,
    chain_crosswalks,
    get_crosswalk,
)
from uscensus.geo.tigerweb import _STATE_FIPS, geoid
from uscensus.util.webcache import make_client

REL = 'https://www2.census.gov/geo/docs/maps-data/data/rel2020/'

# ---------------------------------------------------------------------------
# A fake relationship file and Census Data API server
# ---------------------------------------------------------------------------


def _level_file(name: str, rows: list[dict], first: str = '20') -> bytes:
    """A relationship file with the 2020 (or 2010) columns first."""
    second = '10' if first == '20' else '20'
    header = [f'{c}_{name}_{y}' for y in (first, second)
              for c in ('OID', 'GEOID', 'NAMELSAD', 'AREALAND', 'AREAWATER',
                        'MTFCC', 'FUNCSTAT')] + ['AREALAND_PART',
                                                 'AREAWATER_PART']
    lines = ['|'.join(header)] + ['|'.join(str(r.get(c, '')) for c in header)
                                  for r in rows]
    return ('\ufeff' + '\r\n'.join(lines) + '\r\n').encode('utf-8')


def _piece(name, geoid10, land10, water10, geoid20, land, water=0):
    """A piece of a 2010 geography in a 2020 one; an empty GEOID is the
    part outside every geography of that year."""
    row = {'AREALAND_PART': land, 'AREAWATER_PART': water}
    if geoid10:
        row |= {f'GEOID_{name}_10': geoid10, f'AREALAND_{name}_10': land10,
                f'AREAWATER_{name}_10': water10}
    if geoid20:
        row |= {f'GEOID_{name}_20': geoid20, f'AREALAND_{name}_20': 1000,
                f'AREAWATER_{name}_20': 100}
    return row


# 44001000100 is split 60/40; 44001000300 is all water; 10% of
# 44001000400's land is in another state's file; the Massachusetts row
# is a 2010 piece now in Rhode Island; the empty piece carries nothing.
TRACT_ROWS = [
    _piece('TRACT', '44001000100', 1000, 0, '44001000100', 600),
    _piece('TRACT', '44001000100', 1000, 0, '44001000200', 400),
    _piece('TRACT', '44001000100', 1000, 0, '44001000300', 0),
    _piece('TRACT', '44001000300', 0, 50, '44001000300', 0, 50),
    _piece('TRACT', '44001000400', 100, 0, '44001000400', 90),
    _piece('TRACT', '25005000100', 500, 0, '44001000400', 5),
]
# 4403520 lost a sliver outside every 2020 place; 4476820 is new.
PLACE_ROWS = [
    _piece('PLACE', '4403520', 1000, 0, '4403520', 990),
    _piece('PLACE', '', 0, 0, '4476820', 300),
]
ZCTA_ROWS = [
    _piece('ZCTA5', '02134', 100, 0, '02134', 70),
    _piece('ZCTA5', '02134', 100, 0, '02135', 30),
]

_BLOCK_HEADER = ('STATE_2010|COUNTY_2010|TRACT_2010|BLK_2010|BLKSF_2010|'
                 'AREALAND_2010|AREAWATER_2010|BLOCK_PART_FLAG_O|STATE_2020|'
                 'COUNTY_2020|TRACT_2020|BLK_2020|BLKSF_2020|AREALAND_2020|'
                 'AREAWATER_2020|BLOCK_PART_FLAG_R|AREALAND_INT|AREAWATER_INT')


def _block(b10: str, land10: int, water10: int, b20: str, land: int,
           water: int = 0, land20: int | None = None) -> str:
    def parts(b):
        return f'{b[:2]}|{b[2:5]}|{b[5:11]}|{b[11:]}|'
    land20 = land if land20 is None else land20
    return (f'{parts(b10)}|{land10}|{water10}||{parts(b20)}|{land20}|'
            f'{water}||{land}|{water}')


# 2010 tract 44001000100 has blocks 1000 (half in each of two 2020
# tracts), 1001, and 1002, whose pieces are all in another state's file;
# block group 2 is block 2000, all water.  44001000300 has no people.
BLOCK_ROWS = [
    _block('440010001001000', 100, 0, '440010001001000', 50),
    _block('440010001001000', 100, 0, '440010002001000', 50),
    _block('440010001001001', 100, 0, '440010001001001', 100),
    _block('440010001002000', 0, 20, '440010002002000', 0, 20),
    _block('440010003001000', 10, 0, '440010003001000', 6),
    _block('440010003001000', 10, 0, '440010004001000', 4, land20=5),
    _block('440030005001000', 10, 0, '440030005001000', 10),
    _block('250050001001000', 10, 0, '440010004001000', 1, land20=5),
]


def _zip(name: str, text: str) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, 'w') as zf:
        zf.writestr(name, '\ufeff' + text)
    return buffer.getvalue()


FILES = {
    f'{REL}tract/tab20_tract20_tract10_st44.txt':
        _level_file('TRACT', TRACT_ROWS),
    f'{REL}tract/tab20_tract20_tract10_natl.txt':
        _level_file('TRACT', TRACT_ROWS),
    f'{REL}place/tab20_place20_place10_st44.txt':
        _level_file('PLACE', PLACE_ROWS),
    f'{REL}zcta520/tab20_zcta510_zcta520_natl.txt':
        _level_file('ZCTA5', ZCTA_ROWS, first='10'),
    f'{REL}t10t20/TAB2010_TAB2020_ST44.zip':
        _zip('tab2010_tab2020_st44_ri.txt',
             '\r\n'.join([_BLOCK_HEADER, *BLOCK_ROWS]) + '\r\n'),
}

# Block populations by (census, county); None is a 204 response.
POPULATION = {
    (2010, '001'): [('000100', '1000', 10), ('000100', '1001', 30),
                    ('000100', '1002', 10), ('000100', '2000', 0),
                    ('000300', '1000', 0)],
    (2010, '003'): [('000500', '1000', 5)],
    (2020, '001'): [('000100', '1000', 8), ('000200', '1000', 2),
                    ('000100', '1001', 40), ('000200', '2000', 0),
                    ('000300', '1000', 1), ('000400', '1000', 3)],
    (2020, '003'): None,
}
_VARIABLES = {2010: 'P001001', 2020: 'P1_001N'}


class FakeServer:
    def __init__(self) -> None:
        self.requests: list[str] = []

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        url = request.url
        self.requests.append(str(url))
        if url.host == 'api.census.gov':
            year = int(url.path.split('/')[2])
            params = url.params
            assert params['get'] == _VARIABLES[year]
            assert params['for'] == 'block:*'
            state, county = (p.split(':')[1]
                             for p in params['in'].split(' '))
            rows = POPULATION[year, county] if state == '44' else None
            if rows is None:
                return httpx.Response(204)
            return httpx.Response(200, content=json.dumps(
                [[_VARIABLES[year], 'state', 'county', 'tract', 'block']]
                + [[str(p), '44', county, t, b] for t, b, p in rows]))
        if str(url) in FILES:
            return httpx.Response(200, content=FILES[str(url)])
        if '/t10t20/' in str(url):
            # Other states' block files, with no blocks.
            return httpx.Response(200, content=_zip('blocks.txt',
                                                    _BLOCK_HEADER + '\r\n'))
        return httpx.Response(404, text='Not Found')

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        return self.handle_request(request)


class FakeServerSync(FakeServer, httpx.BaseTransport):
    pass


class FakeServerAsync(FakeServer, httpx.AsyncBaseTransport):
    pass


@pytest.fixture
def server() -> FakeServerSync:
    return FakeServerSync()


@pytest.fixture
def client(server) -> httpx.Client:
    return make_client(transport=server, sync=True)


@pytest.fixture
def aclient() -> httpx.AsyncClient:
    return make_client(transport=FakeServerAsync(),
                       sync=False)


def _weights(crosswalk: pd.DataFrame) -> dict:
    return {(f, None if pd.isna(t) else t): round(w, 6)
            for f, t, w in crosswalk[['FROM_GEOID', 'TO_GEOID',
                                      'WEIGHT']].itertuples(index=False)}


# ---------------------------------------------------------------------------
# Land weights
# ---------------------------------------------------------------------------

def test_land_weights(client):
    crosswalk = get_crosswalk(client, 'tract', state='RI')
    assert list(crosswalk.columns) == ['FROM_GEOID', 'TO_GEOID',
                                       'AREALAND_PART', 'WEIGHT']
    assert _weights(crosswalk) == {
        ('44001000100', '44001000100'): 0.6,
        ('44001000100', '44001000200'): 0.4,
        # All water: split by water.
        ('44001000300', '44001000300'): 1.0,
        # The part in another state's file has no target.
        ('44001000400', '44001000400'): 0.9,
        ('44001000400', None): 0.1,
    }
    assert crosswalk['AREALAND_PART'].iloc[0] == 600


def test_land_weights_national_keep_other_states(client):
    crosswalk = get_crosswalk(client, 'tract')
    assert _weights(crosswalk)['25005000100', None] == 0.99
    assert np.allclose(crosswalk.groupby('FROM_GEOID').WEIGHT.sum(), 1)


def test_land_weights_backward(client):
    crosswalk = get_crosswalk(client, 'place', 2020, 2010, state='44')
    assert _weights(crosswalk) == {('4403520', '4403520'): 0.99,
                                   ('4403520', None): 0.01,
                                   ('4476820', None): 1.0}
    assert _weights(get_crosswalk(client, 'place', state='44')) == {
        ('4403520', '4403520'): 0.99, ('4403520', None): 0.01}


def test_zcta_crosswalk(client):
    for level in ('zcta', 'zip code tabulation area'):
        assert _weights(get_crosswalk(client, level)) == {
            ('02134', '02134'): 0.7, ('02134', '02135'): 0.3}


# ---------------------------------------------------------------------------
# Population weights
# ---------------------------------------------------------------------------

def _census_api_requests(server):
    """The URLs of the requests to the Census Data API, by host."""
    return [u for u in server.requests
            if httpx.URL(u).host == 'api.census.gov']


def test_population_weights(client, server):
    crosswalk = get_crosswalk(client, 'tract', weight='population',
                              state='RI')
    assert list(crosswalk.columns) == ['FROM_GEOID', 'TO_GEOID',
                                       'AREALAND_PART', 'POPULATION',
                                       'WEIGHT']
    assert _weights(crosswalk) == {
        # 50 people: block 1000's 10 split by land, block 1001's 30, and
        # block 1002's 10 in another state's file.
        ('44001000100', '44001000100'): 0.7,
        ('44001000100', '44001000200'): 0.1,
        ('44001000100', None): 0.2,
        # No people: split by land.
        ('44001000300', '44001000300'): 0.6,
        ('44001000300', '44001000400'): 0.4,
        ('44003000500', '44003000500'): 1.0,
    }
    queried = _census_api_requests(server)
    assert len(queried) == 2
    assert all('2010/dec/pl' in u for u in queried)


def test_population_weights_block_groups(client):
    crosswalk = get_crosswalk(client, 'block group', weight='population',
                              state='44')
    weights = _weights(crosswalk)
    assert weights['440010001001', '440010001001'] == 0.7
    # All water and no people: split by water.
    assert weights['440010001002', '440010002002'] == 1.0


def test_population_weights_backward(client, server):
    crosswalk = get_crosswalk(client, 'tract', 2020, 2010,
                              weight='population', state='44')
    weights = _weights(crosswalk)
    assert weights['44001000200', '44001000100'] == 1.0
    # Its county's query had no content: split by land.
    assert weights['44003000500', '44003000500'] == 1.0
    assert all('2020/dec/pl' in u for u in _census_api_requests(server))
    assert np.allclose(crosswalk.groupby('FROM_GEOID').WEIGHT.sum(), 1)


def test_population_weights_national(server):
    client = make_client(transport=server, cache=':memory:')
    crosswalk = get_crosswalk(client, 'tract', weight='population')
    weights = _weights(crosswalk)
    state = _weights(get_crosswalk(client, 'tract', weight='population',
                                   state='44'))
    assert {k: v for k, v in weights.items() if k[0][:2] == '44'} == state
    # The Massachusetts block's county had no people: split by land.
    assert weights['25005000100', '44001000400'] == 1.0
    assert sum('/t10t20/' in u for u in server.requests) == len(
        set(_STATE_FIPS.values()))


def test_national_block_files():
    request = _Request('tract', 2010, 2020, 'population', None)
    urls = request.block_urls()
    assert len(urls) == len(set(_STATE_FIPS.values()))
    assert f'{REL}t10t20/TAB2010_TAB2020_ST44.zip' in urls


# ---------------------------------------------------------------------------
# Arguments
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('args,kwargs,match', [
    (('county',), {}, 'Invalid geography'),
    (('tract', 2000, 2010), {}, 'between 2010 and 2020'),
    (('tract', 2010, 2010), {}, 'between 2010 and 2020'),
    (('tract',), {'weight': 'area'}, 'Invalid weight'),
    (('place',), {'weight': 'population'}, 'only for tracts'),
    (('zcta',), {'state': 'RI'}, 'cross state lines'),
    (('tract',), {'state': 'XX'}, 'Invalid state'),
])
def test_invalid_arguments(client, server, args, kwargs, match):
    with pytest.raises(ValueError, match=match):
        get_crosswalk(client, *args, **kwargs)
    assert server.requests == []


def test_download_cached(server):
    client = make_client(transport=server, cache=':memory:')
    get_crosswalk(client, 'tract', state='RI')
    get_crosswalk(client, 'tract', 2020, 2010, state='RI')
    assert server.requests == [f'{REL}tract/tab20_tract20_tract10_st44.txt']


@pytest.mark.asyncio
async def test_async_twin_matches_sync(client, aclient):
    for kwargs in ({}, {'weight': 'population'}):
        pd.testing.assert_frame_equal(
            await aget_crosswalk(aclient, 'tract', state='RI', **kwargs),
            get_crosswalk(client, 'tract', state='RI', **kwargs))


# ---------------------------------------------------------------------------
# Applying a crosswalk
# ---------------------------------------------------------------------------

def test_apply_crosswalk():
    crosswalk = pd.DataFrame({
        'FROM_GEOID': ['A', 'A', 'A', 'B', 'C'],
        'TO_GEOID': ['X', 'Y', None, 'Y', 'Z'],
        'WEIGHT': [0.5, 0.3, 0.2, 1.0, 1.0],
    })
    df = pd.DataFrame({'geo': ['A', 'B', 'C', 'D'],
                       # As the Census Data API may give them.
                       'pop': ['100', '10', None, '7'],
                       'median': [1.0, 2.0, 3.0, 4.0]})
    moved = apply_crosswalk(df, crosswalk, geoid='geo',
                            counts=['pop']).set_index('geo')
    assert list(moved.columns) == ['pop', 'median']
    assert moved['pop'].fillna(-1).to_dict() == {
        'X': 50.0, 'Y': 40.0, 'Z': -1, 'D': 7.0}
    # Only a target that's one whole source keeps the other columns;
    # D isn't in the crosswalk, so it passes through.
    assert moved['median'].isna().to_dict() == {
        'X': True, 'Y': True, 'Z': False, 'D': False}


def test_apply_crosswalk_refuses_repeated_geographies():
    # E.g. rows for two variables, which must not be added together;
    # whether or not the geography is in the crosswalk.
    crosswalk = pd.DataFrame({'FROM_GEOID': ['A'], 'TO_GEOID': ['X'],
                              'WEIGHT': [1.0]})
    for repeated in 'AD':
        df = pd.DataFrame({'GEOID': [repeated, repeated, 'B'],
                           'VARIABLE': ['total', 'part', 'total'],
                           'pop': [10, 4, 5]})
        with pytest.raises(ValueError, match=rf"more than one row.*'{repeated}'"):
            apply_crosswalk(df, crosswalk, counts=['pop'])
        one = apply_crosswalk(df[df.VARIABLE == 'total'], crosswalk,
                              counts=['pop'])
        assert one['pop'].sum() == 15
    # Rows without a GEOID are left out, as before.
    df = pd.DataFrame({'GEOID': ['A', None, None], 'pop': [10, 4, 5]})
    assert apply_crosswalk(df, crosswalk, counts=['pop'])['pop'].tolist() == [10]


def test_apply_crosswalk_by():
    crosswalk = pd.DataFrame({'FROM_GEOID': ['A', 'A', 'B', 'C', 'C'],
                              'TO_GEOID': ['X', 'Y', 'Y', 'Z', None],
                              'WEIGHT': [0.5, 0.5, 1.0, 0.4, 0.6]})
    df = pd.DataFrame({
        'VARIABLE': ['all', 'part'] * 3 + ['all', None],
        'GEOID': ['A', 'A', 'B', 'B', 'C', 'C', 'D', 'D'],
        'pop': [10, 4, 7, 2, 5, 10, 1, 3], 'moe': [6, 8, 4, 3, 5, 10, 1, 2],
        'note': list('abcdefgh')})
    out = apply_crosswalk(df, crosswalk, counts=['pop'], moes=['moe'],
                          by='VARIABLE')
    assert list(out.columns) == list(df.columns)
    # The same as each variable by itself.
    for variable in ('all', 'part'):
        one = apply_crosswalk(df[df.VARIABLE == variable], crosswalk,
                              counts=['pop'], moes=['moe'])
        pd.testing.assert_frame_equal(
            out[out.VARIABLE == variable].reset_index(drop=True),
            one.assign(VARIABLE=variable), check_dtype=False)
    # A row with a missing value is moved too.
    assert out[out.VARIABLE.isna()][['GEOID', 'pop', 'note']].values.tolist(
        ) == [['D', 3, 'h']]
    assert len(out) == 8


@pytest.mark.parametrize('by,match', [
    ('nothing', 'missing from df'),
    (['VARIABLE', 'pop'], "counts or moes: .'pop'"),
    ('GEOID', 'Leave .* out of by'),
    ('ucgid', 'identify the geography'),
    ('YEAR', 'more than one row'),
])
def test_apply_crosswalk_invalid_by(by, match):
    crosswalk = pd.DataFrame({'FROM_GEOID': ['A'], 'TO_GEOID': ['X'],
                              'WEIGHT': [1.0]})
    df = pd.DataFrame({'GEOID': ['A', 'A'], 'VARIABLE': ['a', 'b'],
                       'YEAR': [1, 1], 'pop': [1, 2],
                       'ucgid': ['0500000USA', '0500000USB']})
    with pytest.raises(ValueError, match=match):
        apply_crosswalk(df, crosswalk, counts=['pop'], by=by)


def test_apply_crosswalk_margins_of_error():
    crosswalk = pd.DataFrame({
        'FROM_GEOID': ['A', 'A', 'A', 'B', 'C'],
        'TO_GEOID': ['X', 'Y', None, 'Y', 'Z'],
        'WEIGHT': [0.5, 0.3, 0.2, 1.0, 1.0],
    })
    df = pd.DataFrame({'geo': ['A', 'B', 'C', 'D'],
                       'pop': [100.0, 10.0, None, 7.0],
                       'pop_moe': ['10', '2', None, '3']})
    moved = apply_crosswalk(df, crosswalk, geoid='geo', counts=['pop'],
                            moes=['pop_moe']).set_index('geo')
    assert list(moved.columns) == ['pop', 'pop_moe']
    # Scaled by the weight; Y's two parts in quadrature.
    assert moved['pop_moe'].round(6).fillna(-1).to_dict() == {
        'X': 5.0, 'Y': round(13 ** 0.5, 6), 'Z': -1, 'D': 3.0}


def test_apply_crosswalk_column_in_counts_and_moes():
    crosswalk = pd.DataFrame({'FROM_GEOID': ['A'], 'TO_GEOID': ['X'],
                              'WEIGHT': [1.0]})
    df = pd.DataFrame({'GEOID': ['A'], 'pop': [1.0]})
    with pytest.raises(ValueError, match=r"both counts and moes: \['pop'\]"):
        apply_crosswalk(df, crosswalk, counts=['pop'], moes=['pop'])


def _renamed_and_split():
    """County data before Shannon became Oglala Lakota and Valdez-Cordova
    split, with a county that did not change.
    """
    crosswalk = pd.DataFrame({
        'FROM_GEOID': ['46113', '02261', '02261'],
        'TO_GEOID': ['46102', '02063', '02066'],
        'WEIGHT': [1.0, 0.75, 0.25],
    })
    df = pd.DataFrame({
        'NAME': ['Shannon', 'Valdez-Cordova', 'New York'],
        'pop': [100.0, 40.0, 7.0],
        'GEO_ID': ['0500000US46113', '0500000US02261', '0500000US36061'],
        'state': ['46', '02', '36'],
        'county': ['113', '261', '061'],
        'GEOID': ['46113', '02261', '36061'],
    })
    df.attrs = {'geography': ['state', 'county'], 'level': 'county',
                'dataset': 'acs/acs5', 'vintage': 2019,
                'labels': {'pop': 'Population'}}
    return df, crosswalk


def test_apply_crosswalk_without_a_level():
    df, crosswalk = _renamed_and_split()
    moved = apply_crosswalk(df, crosswalk, counts=['pop'])
    # The geographies may have changed, so their attrs are dropped; the
    # data's year moves to source_vintage.
    assert moved.attrs == {'dataset': 'acs/acs5', 'source_vintage': 2019,
                           'labels': {'pop': 'Population'}}
    by_geoid = moved.set_index('GEOID')
    # A renamed county keeps its name, but not its old codes.
    assert by_geoid.loc['46102', 'NAME'] == 'Shannon'
    assert by_geoid.loc['46102', ['GEO_ID', 'state', 'county']].isna().all()
    # A county that did not change keeps everything.
    assert by_geoid.loc['36061', ['GEO_ID', 'state', 'county']].tolist() == [
        '0500000US36061', '36', '061']
    # Without recorded geography columns, geoid uses the GEOID column.
    assert geoid(moved).tolist() == moved['GEOID'].tolist()


def test_apply_crosswalk_with_a_level_and_vintage():
    df, crosswalk = _renamed_and_split()
    moved = apply_crosswalk(df, crosswalk, counts=['pop'], level='county',
                            vintage=2023)
    assert list(moved.columns) == list(df.columns)
    assert moved.attrs == {'geography': ['state', 'county'],
                           'level': 'county', 'vintage': 2023,
                           'dataset': 'acs/acs5', 'source_vintage': 2019,
                           'labels': {'pop': 'Population'}}
    # The codes come from the new GEOIDs; GEO_ID stays only where the
    # GEOID did not change.
    assert geoid(moved.drop(columns='GEO_ID')).tolist() == (
        moved['GEOID'].tolist())
    assert moved.set_index('GEOID')['GEO_ID'].isna().to_dict() == {
        '46102': True, '02063': True, '02066': True, '36061': False}


def test_apply_crosswalk_keeps_the_first_source_vintage():
    df, crosswalk = _renamed_and_split()
    df.attrs['source_vintage'] = 2017
    moved = apply_crosswalk(df, crosswalk, counts=['pop'], vintage=2023)
    assert moved.attrs['source_vintage'] == 2017
    assert moved.attrs['vintage'] == 2023
    assert 'level' not in moved.attrs


def test_apply_crosswalk_unknown_level():
    df, crosswalk = _renamed_and_split()
    with pytest.raises(ValueError, match="Cannot split GEOIDs of level 'zone'"):
        apply_crosswalk(df, crosswalk, counts=['pop'], level='zone')


def test_chain_crosswalks():
    first = pd.DataFrame({'FROM_GEOID': ['A', 'A', 'A', 'B'],
                          'TO_GEOID': ['X', 'Y', None, 'W'],
                          'WEIGHT': [0.5, 0.3, 0.2, 1.0]})
    second = pd.DataFrame({'FROM_GEOID': ['X', 'Y', 'Y'],
                           'TO_GEOID': ['Z', 'Z', None],
                           'WEIGHT': [1.0, 0.5, 0.5]})
    chained = chain_crosswalks(first, second)
    weights = {(f, t): round(w, 9) for f, t, w in chained.itertuples(index=False)}
    # A's halves join again in Z; W isn't in the second, so passes
    # through; what goes nowhere stays nowhere.
    assert weights[('A', 'Z')] == 0.65
    assert weights[('B', 'W')] == 1.0
    nowhere = chained[chained['TO_GEOID'].isna()]
    assert nowhere.set_index('FROM_GEOID')['WEIGHT'].round(9).to_dict() == {
        'A': 0.35}
    # Moving a margin through the chain at once keeps the parts that
    # rejoin together: Z gets 0.65 of A's margin, not 0.5 and 0.15 of it
    # in quadrature.
    df = pd.DataFrame({'GEOID': ['A'], 'moe': [100.0]})
    moved = apply_crosswalk(df, chained, moes=['moe']).set_index('GEOID')
    assert moved.loc['Z', 'moe'] == pytest.approx(65.0)
    third = pd.DataFrame({'FROM_GEOID': ['Z', 'W'], 'TO_GEOID': 'V',
                          'WEIGHT': 1.0})
    whole = chain_crosswalks(first, second, third)
    assert whole.dropna().set_index('FROM_GEOID')['WEIGHT'].to_dict() == {
        'A': pytest.approx(0.65), 'B': 1.0}
    with pytest.raises(ValueError, match=r"crosswalk 2: \['WEIGHT'\]"):
        chain_crosswalks(first, second.drop(columns='WEIGHT'))


def test_apply_crosswalk_to_query_results():
    """Without a GEOID column or a level: the results' geography codes and
    the crosswalk's attrs say."""
    df = pd.DataFrame({'state': ['44', '44'], 'county': ['001', '001'],
                       'tract': ['000100', '000300'], 'pop': [50, 4]})
    df.attrs = {'geography': ['state', 'county', 'tract'], 'level': 'tract',
                'vintage': 2019, 'dataset': 'acs/acs5'}
    crosswalk = pd.DataFrame({'FROM_GEOID': ['44001000100', '44001000100',
                                             '44001000300'],
                              'TO_GEOID': ['44001000200', '44001000300',
                                           '44001000300'],
                              'WEIGHT': [0.5, 0.5, 1.0]})
    crosswalk.attrs = {'level': 'tract', 'vintage': 2020}
    moved = apply_crosswalk(df, crosswalk, counts=['pop'])
    assert moved.to_dict('list') == {
        'GEOID': ['44001000200', '44001000300'], 'state': ['44', '44'],
        'county': ['001', '001'], 'tract': ['000200', '000300'],
        'pop': [25.0, 29.0]}
    assert moved.attrs == {'geography': ['state', 'county', 'tract'],
                           'level': 'tract', 'vintage': 2020,
                           'source_vintage': 2019, 'dataset': 'acs/acs5'}
    assert 'GEOID' not in df.columns
    # Arguments win over the crosswalk's attrs.
    moved = apply_crosswalk(df, crosswalk, counts=['pop'], vintage=2023)
    assert moved.attrs['vintage'] == 2023
    # Blocks' GEOIDs are not split into codes.
    crosswalk.attrs = {'level': 'block'}
    moved = apply_crosswalk(df, crosswalk, counts=['pop'])
    assert moved.attrs['level'] == 'block'
    assert 'geography' not in moved.attrs


def test_apply_crosswalk_without_geoids():
    crosswalk = pd.DataFrame({'FROM_GEOID': ['A'], 'TO_GEOID': ['B'],
                              'WEIGHT': [1.0]})
    df = pd.DataFrame({'pop': [1]})
    with pytest.raises(ValueError, match='No GEO_ID, ucgid or GEOID column'):
        apply_crosswalk(df, crosswalk, counts=['pop'])
    with pytest.raises(ValueError, match="No column 'FIPS'"):
        apply_crosswalk(df, crosswalk, geoid='FIPS', counts=['pop'])


def test_crosswalks_record_their_targets(client):
    to_2020 = get_crosswalk(client, 'tract', state='RI')
    assert to_2020.attrs == {'level': 'tract', 'vintage': 2020}
    to_2010 = get_crosswalk(client, 'tract', 2020, 2010, state='RI',
                            weight='population')
    assert to_2010.attrs == {'level': 'tract', 'vintage': 2010}
    assert get_crosswalk(client, 'zcta').attrs['level'] == (
        'zip code tabulation area')
    assert chain_crosswalks(to_2020, to_2010).attrs == to_2010.attrs


# ---------------------------------------------------------------------------
# Live tests
# ---------------------------------------------------------------------------

def _api_key() -> str:
    """The Census Data API key in ~/.census, as the notebooks read it."""
    config = configparser.ConfigParser()
    config.read(Path.home() / '.census')
    key = config.get('census', 'api_key', fallback=None)
    if not key:
        pytest.skip('Needs a Census Data API key in ~/.census')
    return key


@pytest.mark.network
def test_live_population_crosswalk():
    client = make_client(key=_api_key(), sync=True)
    crosswalk = get_crosswalk(client, 'tract', weight='population',
                              state='RI')
    assert crosswalk['FROM_GEOID'].nunique() == 244
    assert np.allclose(crosswalk.groupby('FROM_GEOID').WEIGHT.sum(), 1)
    # A few dozen people are in pieces now in Massachusetts.
    assert 1052000 < crosswalk['POPULATION'].sum() <= 1052567


# ---------------------------------------------------------------------------
# Crosswalks from assignments
# ---------------------------------------------------------------------------

def test_assignment_crosswalk(caplog):
    assignments = pd.DataFrame({'tract': ['01', ' 02', '03', '04', '01'],
                                'area': ['X', 'X', ' ', None, 'X']})
    crosswalk = assignment_crosswalk(assignments, 'tract', 'area',
                                     sources=['01', '05', '05'])
    assert crosswalk.FROM_GEOID.tolist() == ['01', '02', '03', '04', '05']
    assert crosswalk.TO_GEOID.tolist() == ['X', 'X', None, None, None]
    assert crosswalk.WEIGHT.tolist() == [1.0] * 5
    assert "1 of 2 sources have no assignment" in caplog.text
    assert "['05']" in caplog.text
    df = pd.DataFrame({'GEOID': ['01', '02', '03', '05'],
                       'pop': [1, 2, 4, 8], 'moe': [3, 4, 5, 6]})
    moved = apply_crosswalk(df, crosswalk, counts=['pop'], moes=['moe'])
    assert moved.to_dict('list') == {'GEOID': ['X'], 'pop': [3.0],
                                     'moe': [5.0]}
    # Without sources, a tract that is not listed passes through.
    crosswalk = assignment_crosswalk(assignments, 'tract', 'area')
    moved = apply_crosswalk(df, crosswalk, counts=['pop'])
    assert moved.GEOID.tolist() == ['X', '05']


@pytest.mark.parametrize('missing,expected', [
    ((), ['4459000', '9999999', 'none']),
    ('9999999', ['4459000', None, 'none']),
    (['9999999', 'none'], ['4459000', None, None]),
])
def test_assignment_crosswalk_missing_codes(missing, expected):
    assignments = pd.DataFrame({'tabblk2020': ['1', '2', '3'],
                                'stplc': ['4459000', '9999999', 'none']})
    crosswalk = assignment_crosswalk(assignments, 'tabblk2020', 'stplc',
                                     missing=missing)
    assert crosswalk.TO_GEOID.tolist() == expected


def test_apply_crosswalk_level_alias():
    df = pd.DataFrame({'GEOID': ['02801'], 'pop': [1]})
    crosswalk = pd.DataFrame({'FROM_GEOID': ['02801'], 'TO_GEOID': ['02802'],
                              'WEIGHT': [1.0]})
    moved = apply_crosswalk(df, crosswalk, counts=['pop'], level='zcta')
    assert moved.attrs['level'] == 'zip code tabulation area'


def test_assignment_crosswalk_numbered_targets():
    # A missing value makes a column of integers floating point.
    assignments = pd.DataFrame({'tract': ['01', '02'], 'area': [60, None]})
    crosswalk = assignment_crosswalk(assignments, 'tract', 'area')
    assert crosswalk.TO_GEOID.tolist() == ['60', None]
    crosswalk = assignment_crosswalk(assignments.astype({'area': 'category'}),
                                     'tract', 'area')
    assert crosswalk.TO_GEOID.tolist() == ['60', None]


@pytest.mark.parametrize(('columns', 'sources', 'error', 'match'), [
    ({'tract': ['01']}, None, ValueError, r"missing from assignments: \['area'\]"),
    ({'tract': ['01', None], 'area': ['X', 'Y']}, None, ValueError,
     "no 'tract'"),
    ({'tract': [1], 'area': ['X']}, None, TypeError, 'must be strings'),
    ({'tract': ['01'], 'area': ['X']}, [1], TypeError, 'must be strings'),
    ({'tract': ['01'], 'area': ['X']}, '01', TypeError, 'not a string'),
    ({'tract': ['01'], 'area': ['X']}, ['36061000100'], ValueError,
     "None of the sources.*'36061000100', where assignments have '01'"),
    ({'tract': ['01', '01'], 'area': ['X', 'Y']}, None, ValueError,
     r"more than one target, e.g. \['01'\]"),
    ({'tract': ['01', '01'], 'area': ['X', None]}, None, ValueError,
     'more than one target'),
])
def test_assignment_crosswalk_invalid(columns, sources, error, match):
    with pytest.raises(error, match=match):
        assignment_crosswalk(pd.DataFrame(columns), 'tract', 'area',
                             sources=sources)
