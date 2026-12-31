"""Tests for uscensus.geo.assignments, against a fake server for the
block assignment and equivalency files and TIGERweb's blocks.
"""
import io
import re
import zipfile
from urllib.parse import parse_qs

import httpx
import pandas as pd
import pytest
import shapely

from uscensus.geo import (
    ablock_crosswalk,
    aget_block_assignments,
    apply_crosswalk,
    block_crosswalk,
    get_block_assignments,
    query_features,
)
from uscensus.geo.assignments import (
    AIANNH,
    AIANNH_RESERVATION,
    AIANNH_TRUST_LAND,
    ZCTA,
)
from uscensus.util.webcache import make_client

ROOT = '/arcgis/rest/services'
CENSUS2020 = f'{ROOT}/TIGERweb/tigerWMS_Census2020/MapServer'
BAF = '/geo/docs/maps-data/data/baf2020/'
BEF = '/programs-surveys/decennial/rdo/mapping-files/'

# Rhode Island's blocks: (GEOID, people, housing units, land).  Tract 1
# has people in both 118th districts; tract 2's people are in its first
# block; tract 3 is water; tract 4 has land but no people.
BLOCKS = [
    ('440010001001000', 60, 20, 100),
    ('440010001001001', 40, 10, 100),
    ('440010002001000', 10, 5, 50),
    ('440010002001001', 0, 0, 150),
    ('440030003001000', 30, 9, 40),
    ('440030003001001', 0, 0, 0),
    ('440030004001000', 0, 0, 80),
    ('250010101001000', 50, 15, 60),
]

# Each block's internal point: Rhode Island's in a row from west to
# east, and Massachusetts's north of the fifth.
POINTS = {geoid: (-71.60 + 0.01 * i, 41.6)
          for i, (geoid, *_) in enumerate(BLOCKS[:-1])}
POINTS['250010101001000'] = (-71.56, 42.0)

# The ZCTAs: the first holds tracts 1 and 2; the second crosses into
# Massachusetts; tract 3's water block and tract 4 are in neither.
ZCTAS = {'02801': shapely.box(-71.605, 41.55, -71.565, 41.65),
         '02802': shapely.box(-71.565, 41.55, -71.555, 42.05)}

# Each block's American Indian area and component type ('R' for a
# reservation, 'T' for off-reservation trust land): area 0010 crosses
# into Massachusetts.
AIANNH_CODES = {
    '440010001001000': ('2415', 'R'),
    '440010001001001': ('2415', 'R'),
    '440010002001000': ('0010', 'T'),
    '440030003001000': ('0010', 'R'),
    '250010101001000': ('0010', 'R'),
}

# Each block's county subdivision, place, unified school district, and
# districts of the 116th and 118th Congresses.
ASSIGNED = {
    '440010001001000': ('00001', '01000', '00010', '01', '01'),
    '440010001001001': ('00001', '', '00010', '01', '02'),
    '440010002001000': ('00002', '', '00010', '02', '02'),
    '440010002001001': ('00002', '', '00020', '02', '02'),
    '440030003001000': ('00003', '', '00020', '02', '01'),
    '440030003001001': ('00003', '', '00020', 'ZZ', 'ZZ'),
    '440030004001000': ('00004', '', '00020', '02', '01'),
}


def _zip(files):
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, 'w') as zf:
        for name, text in files.items():
            zf.writestr(name, text)
    return buffer.getvalue()


def _lines(header, rows):
    return '\r\n'.join([header, *rows]) + '\r\n'


BAF_ZIP = _zip({
    'BlockAssign_ST44_RI_MCD.txt': _lines('BLOCKID|COUNTYFP|COUSUBFP', [
        f'{b}|{b[2:5]}|{a[0]}' for b, a in ASSIGNED.items()]),
    'BlockAssign_ST44_RI_INCPLACE_CDP.txt': _lines('BLOCKID|PLACEFP', [
        f'{b}|{a[1]}' for b, a in ASSIGNED.items()]),
    'BlockAssign_ST44_RI_SDUNI.txt': _lines('BLOCKID|DISTRICT', [
        f'{b}|{a[2]}' for b, a in ASSIGNED.items()]),
    'BlockAssign_ST44_RI_CD.txt': _lines('BLOCKID|DISTRICT', [
        f'{b}|{a[3]}' for b, a in ASSIGNED.items()]),
    'BlockAssign_ST44_RI_AIANNH.txt': _lines('BLOCKID|AIANNHCE|COMPTYP', [
        f'{b}|{"|".join(AIANNH_CODES.get(b, ("", "")))}' for b in ASSIGNED]),
})

MA_BAF_ZIP = _zip({
    'BlockAssign_ST25_MA_AIANNH.txt': _lines('BLOCKID|AIANNHCE|COMPTYP', [
        '250010101001000|0010|R']),
})

# The 118th Congress: a file per state, with a space after the comma.
CD118_ZIP = _zip({
    '44_RI_CD118.txt': '\ufeff' + _lines('GEOID, CDFP', [
        f'{b}, {a[4]}' for b, a in ASSIGNED.items()]),
    '25_MA_CD118.txt': _lines('GEOID, CDFP', ['250010101001000, 09']),
})

# The 119th: only a national file for Rhode Island, with another
# state's blocks in it.
CD119_ZIP = _zip({
    'NationalCD119.txt': _lines('GEOID,CDFP', [
        '250010101001000,09',
        *(f'{b},{a[4]}' for b, a in ASSIGNED.items())]),
    '37_NC_CD119.txt': _lines('GEOID,CDFP', ['370010201001000,09']),
})

# The 120th: Rhode Island's own file, named the other way, alongside a
# national file that would give other districts.
CD120_ZIP = _zip({
    'CD120_44.txt': _lines('GEOID,STATEFP,COUNTYFP,TRACTCE,BLOCKCE,CDFP', [
        f'{b},44,{b[2:5]},{b[5:11]},{b[11:]},02' for b in ASSIGNED]),
    'NationalCD120.txt': _lines('GEOID,CDFP', [
        f'{b},01' for b in ASSIGNED]),
})

# 2022's state senate plan has no file for Rhode Island.
SLDU2022_ZIP = _zip({'25_MA_SLDU22.txt': _lines('GEOID,SLDUST', [
    '250010101001000,001'])})

FILES = {
    f'{BAF}BlockAssign_ST44_RI.zip': BAF_ZIP,
    f'{BAF}BlockAssign_ST25_MA.zip': MA_BAF_ZIP,
    f'{BEF}2023/118-congressional-district-bef/cd118.zip': CD118_ZIP,
    f'{BEF}2025/119-congressional-district-befs/cd119.zip': CD119_ZIP,
    f'{BEF}2027/120-congressional-district-befs/cd120.zip': CD120_ZIP,
    f'{BEF}2023/2022-state-legislative-bef/sldu_2022.zip': SLDU2022_ZIP,
}

FIELDS = ['GEOID', 'STATE', 'COUNTY', 'POP100', 'HU100', 'AREALAND',
          'INTPTLAT', 'INTPTLON']


class FakeServer:
    """The files above, and TIGERweb's 2020 blocks by state and ZCTAs by
    bounding box.
    """

    def __init__(self):
        self.downloads = []
        self.zcta_queries = []

    def blocks(self, params):
        state = re.fullmatch(r"STATE='(\d\d)'", params['where']).group(1)
        return {'type': 'FeatureCollection', 'features': [
            {'type': 'Feature', 'geometry': None, 'properties': {
                'GEOID': geoid, 'STATE': geoid[:2], 'COUNTY': geoid[2:5],
                'POP100': pop, 'HU100': housing, 'AREALAND': land,
                # As TIGERweb gives them: signed strings.
                'INTPTLON': f'{POINTS[geoid][0]:+.4f}',
                'INTPTLAT': f'{POINTS[geoid][1]:+.4f}'}}
            for geoid, pop, housing, land in BLOCKS if geoid[:2] == state]}

    def zctas(self, params):
        self.zcta_queries.append(params)
        x0, y0, x1, y1 = (float(v) for v in params['geometry'].split(','))
        search = shapely.envelope(shapely.multipoints([(x0, y0), (x1, y1)]))
        return {'type': 'FeatureCollection', 'features': [
            {'type': 'Feature', 'properties': {'GEOID': geoid},
             'geometry': shapely.geometry.mapping(shape)}
            for geoid, shape in ZCTAS.items() if shape.intersects(search)]}

    def __call__(self, request):
        path = request.url.path
        params = {k: v[0]
                  for k, v in parse_qs(request.url.query.decode()).items()}
        if path in FILES:
            self.downloads.append(path)
            return httpx.Response(200, content=FILES[path])
        if path == f'{ROOT}/TIGERweb':
            doc = {'services': [{'name': 'TIGERweb/tigerWMS_Census2020',
                                 'type': 'MapServer'}]}
        elif path == CENSUS2020:
            doc = {'layers': [{'id': 10, 'name': 'Census Blocks'},
                              {'id': 84, 'name': 'ZIP Code Tabulation Areas'}]}
        elif path == f'{CENSUS2020}/84':
            doc = {'name': 'ZIP Code Tabulation Areas', 'maxRecordCount': 1000,
                   'fields': [{'name': 'GEOID',
                               'type': 'esriFieldTypeString'}]}
        elif path == f'{CENSUS2020}/84/query':
            doc = self.zctas(params)
        elif path == f'{CENSUS2020}/10':
            doc = {'name': 'Census Blocks', 'maxRecordCount': 100000,
                   'fields': [{'name': f, 'type': 'esriFieldTypeString'}
                              for f in FIELDS]}
        elif path == f'{CENSUS2020}/10/query':
            doc = self.blocks(params)
        else:
            return httpx.Response(404, text='not found')
        return httpx.Response(200, json=doc)


class SyncTransport(httpx.BaseTransport):
    def __init__(self, handler):
        self.handler = handler

    def handle_request(self, request):
        return self.handler(request)


class AsyncTransport(httpx.AsyncBaseTransport):
    def __init__(self, handler):
        self.handler = handler

    async def handle_async_request(self, request):
        return self.handler(request)


@pytest.fixture
def server():
    return FakeServer()


@pytest.fixture
def client(server):
    with make_client(cache=':memory:', transport=SyncTransport(server)) as c:
        yield c


def _assigned(df):
    return {block: geoid if isinstance(geoid, str) else None
            for block, geoid in zip(df['BLOCK'], df['GEOID'])}


def _weights(df):
    return {(f, t if isinstance(t, str) else None): round(w, 9)
            for f, t, w in
            df[['FROM_GEOID', 'TO_GEOID', 'WEIGHT']].itertuples(index=False)}


# ---------------------------------------------------------------------------
# Block assignments
# ---------------------------------------------------------------------------

def test_assignment_file_levels(client):
    places = _assigned(get_block_assignments(client, 'place', state='RI'))
    assert places['440010001001000'] == '4401000'
    assert places['440010001001001'] is None
    cousubs = get_block_assignments(client, 'county subdivision', state='44')
    assert _assigned(cousubs)['440030003001000'] == '4400300003'
    schools = get_block_assignments(client, 'school district (unified)',
                                    state='RI')
    assert set(schools['GEOID']) == {'4400010', '4400020'}


def test_plans_of_2020(client):
    cd116 = get_block_assignments(client, 'congressional district',
                                  state='RI', plan=116)
    # Water outside every district.
    assert _assigned(cd116)['440030003001001'] is None
    assert _assigned(cd116)['440010002001000'] == '4402'
    # The 117th Congress kept the 116th's districts.
    cd117 = get_block_assignments(client, 'congressional district',
                                  state='RI', plan=117)
    pd.testing.assert_frame_equal(cd116, cd117)


def test_equivalency_files(client, server):
    cd118 = _assigned(get_block_assignments(
        client, 'congressional district', state='RI', plan=118))
    assert cd118['440010001001000'] == '4401'
    assert cd118['440010001001001'] == '4402'
    # From the national file, without the other state's blocks.
    cd119 = get_block_assignments(client, 'congressional district',
                                  state='RI', plan=119)
    assert len(cd119) == len(ASSIGNED)
    assert _assigned(cd119)['440030003001001'] is None
    # The state's own file, not the national one.
    cd120 = get_block_assignments(client, 'congressional district',
                                  state='RI', plan=120)
    assert set(cd120['GEOID']) == {'4402'}


@pytest.mark.asyncio
async def test_async_assignments(server):
    async with make_client(cache=':memory:', sync=False,
                           transport=AsyncTransport(server)) as aclient:
        result = await aget_block_assignments(
            aclient, 'congressional district', state='RI', plan=118)
        with pytest.raises(ValueError, match='no file needed'):
            await aget_block_assignments(aclient, 'tract', state='RI')
    assert _assigned(result)['440010001001001'] == '4402'


@pytest.mark.parametrize('level,kwargs,match', [
    ('city', {}, "Unsupported geography level 'city'"),
    ('congressional district', {}, r'Give the plan.*\[116, 118, 119, 120\]'),
    ('congressional district', {'plan': 115}, 'Unknown plan 115'),
    ('place', {'plan': 2022}, 'place has no plans'),
    ('tract', {}, 'no file needed'),
    ('place', {'state': 'XX'}, "Invalid state 'XX'"),
    ('place', {'state': '99'}, "Invalid state '99'"),
    ('school district (elementary)', {},
     r'No school district .elementary.s for state 44'),
    ('state legislative district (upper chamber)', {'plan': 2022},
     r'No state legislative district .upper chamber.s for state 44 in plan'),
])
def test_invalid_assignments(client, level, kwargs, match):
    kwargs = {'state': 'RI', **kwargs}
    with pytest.raises(ValueError, match=match):
        get_block_assignments(client, level, **kwargs)


def test_state_missing_from_national_file(client, monkeypatch):
    monkeypatch.setitem(
        FILES, f'{BEF}2025/119-congressional-district-befs/cd119.zip',
        _zip({'NationalCD119.txt': _lines('GEOID,CDFP',
                                          ['250010101001000,09'])}))
    with pytest.raises(ValueError, match='No congressional districts for '
                       'state 44 in plan 119'):
        get_block_assignments(client, 'congressional district', state='RI',
                              plan=119)


# ---------------------------------------------------------------------------
# Block crosswalks
# ---------------------------------------------------------------------------

def test_plan_to_plan(client):
    crosswalk = block_crosswalk(client, 'congressional district',
                                'congressional district', state='RI',
                                from_plan=116, to_plan=118)
    assert list(crosswalk.columns) == ['FROM_GEOID', 'TO_GEOID',
                                       'AREALAND_PART', 'POPULATION',
                                       'WEIGHT']
    # The water block is in no district of either plan.
    assert _weights(crosswalk) == {
        ('4401', '4401'): 0.6, ('4401', '4402'): 0.4,
        ('4402', '4401'): 0.75, ('4402', '4402'): 0.25}
    data = pd.DataFrame({'GEOID': ['4401', '4402'], 'pop': [100.0, 40.0],
                         'moe': [10.0, 8.0]})
    moved = apply_crosswalk(data, crosswalk, counts=['pop'], moes=['moe'])
    assert moved.set_index('GEOID')['pop'].to_dict() == pytest.approx(
        {'4401': 90.0, '4402': 50.0})


def test_tracts_to_districts(client):
    crosswalk = block_crosswalk(client, 'tract', 'congressional district',
                                state='RI', to_plan=118)
    # Tract 3's people are all in district 1, and its water block carries
    # nothing; tract 4, without people, goes by land.
    assert _weights(crosswalk) == {
        ('44001000100', '4401'): 0.6, ('44001000100', '4402'): 0.4,
        ('44001000200', '4402'): 1.0, ('44003000300', '4401'): 1.0,
        ('44003000400', '4401'): 1.0}


def test_sources_without_people_or_land(client):
    # A tract with neither: equal shares among its parts.
    crosswalk = block_crosswalk(client, 'block', 'place', state='RI')
    weights = _weights(crosswalk)
    assert weights[('440010001001000', '4401000')] == 1.0
    assert weights[('440030003001001', None)] == 1.0


def test_housing_units(client):
    crosswalk = block_crosswalk(client, 'county', 'place', state='RI',
                                measure='housing units')
    assert 'HOUSING_UNITS' in crosswalk.columns
    assert _weights(crosswalk)[('44001', '4401000')] == round(20 / 35, 9)


def test_county_controls(client, caplog):
    # County 003 grew from 30 people to 90.
    crosswalk = block_crosswalk(client, 'congressional district',
                                'congressional district', state='RI',
                                from_plan=116, to_plan=118,
                                controls=pd.Series({'44003': 90}))
    assert _weights(crosswalk)[('4402', '4401')] == 0.9
    assert "No control totals for ['44001']" in caplog.text


def test_county_subdivision_controls(client, server):
    # Within county 001, subdivision 1 halved and subdivision 2 doubled.
    controls = pd.Series({'4400100001': 50, '4400100002': 20,
                          '4400300003': 30, '4400300004': 0})
    crosswalk = block_crosswalk(client, 'county', 'congressional district',
                                state='RI', to_plan=118, controls=controls)
    weights = _weights(crosswalk)
    assert weights[('44001', '4401')] == round(30 / 70, 9)
    assert weights[('44001', '4402')] == round(40 / 70, 9)
    assert f'{BAF}BlockAssign_ST44_RI.zip' in server.downloads


@pytest.mark.asyncio
async def test_async_crosswalk_matches_sync(client, server):
    controls = pd.Series({'4400100001': 50, '4400100002': 20})
    expected = block_crosswalk(client, 'tract', 'place', state='RI',
                               controls=controls)
    async with make_client(cache=':memory:', sync=False,
                           transport=AsyncTransport(server)) as aclient:
        result = await ablock_crosswalk(aclient, 'tract', 'place',
                                        state='RI', controls=controls)
    pd.testing.assert_frame_equal(result, expected)


@pytest.mark.parametrize('kwargs,error,match', [
    ({'measure': 'jobs'}, ValueError, "Unknown measure 'jobs'"),
    ({'controls': {'44001': 1}}, TypeError, 'controls must be a Series'),
    ({'controls': pd.Series({'44001': 1, '4400100001': 2})}, ValueError,
     '5-digit county or 10-digit county subdivision'),
    ({'controls': pd.Series({'4400A': 1})}, ValueError, '5-digit county'),
    ({'to_plan': None}, ValueError, 'Give the plan'),
    ({'state': []}, ValueError, 'Give at least one state'),
])
def test_invalid_crosswalks(client, kwargs, error, match):
    kwargs = {'state': 'RI', 'to_plan': 118, **kwargs}
    with pytest.raises(error, match=match):
        block_crosswalk(client, 'tract', 'congressional district', **kwargs)


def test_empty_crosswalk(client, monkeypatch, server):
    monkeypatch.setattr(server, 'blocks', lambda params: {
        'type': 'FeatureCollection', 'features': []})
    crosswalk = block_crosswalk(client, 'tract', 'county', state='RI')
    assert crosswalk.empty
    assert list(crosswalk.columns) == ['FROM_GEOID', 'TO_GEOID',
                                       'AREALAND_PART', 'POPULATION',
                                       'WEIGHT']


# ---------------------------------------------------------------------------
# Geographies across state lines
# ---------------------------------------------------------------------------

def test_american_indian_areas(client):
    assert {k: v for k, v in _assigned(
        get_block_assignments(client, AIANNH, state='RI')).items() if v} == {
        '440010001001000': '2415', '440010001001001': '2415',
        '440010002001000': '0010', '440030003001000': '0010'}
    reservations = get_block_assignments(client, AIANNH_RESERVATION,
                                         state='RI')
    assert {k: v for k, v in _assigned(reservations).items() if v} == {
        '440010001001000': '2415R', '440010001001001': '2415R',
        '440030003001000': '0010R'}
    trust_land = get_block_assignments(client, AIANNH_TRUST_LAND, state='RI')
    assert {k: v for k, v in _assigned(trust_land).items() if v} == {
        '440010002001000': '0010T'}


def test_zctas(client, server):
    assert _assigned(get_block_assignments(client, ZCTA, state='RI')) == {
        '440010001001000': '02801', '440010001001001': '02801',
        '440010002001000': '02801', '440010002001001': '02801',
        '440030003001000': '02802', '440030003001001': None,
        '440030004001000': None}
    assert server.downloads == []
    # Full-resolution boundaries, in small pages.
    assert [q['resultRecordCount'] for q in server.zcta_queries] == ['100']


def test_zctas_of_a_state_without_blocks(client, server):
    assert get_block_assignments(client, ZCTA, state='CT').empty
    assert server.zcta_queries == []


@pytest.mark.parametrize('level', [AIANNH, ZCTA])
def test_crosswalks_across_state_lines(client, level):
    source = '0010' if level == AIANNH else '02802'
    # Within Rhode Island alone, the area's weights are shares of its
    # Rhode Island part; with Massachusetts, of the whole area.
    ri = _weights(block_crosswalk(client, level, 'county', state='RI'))
    both = _weights(block_crosswalk(client, level, 'county',
                                    state=['RI', 'MA']))
    if level == AIANNH:
        assert {k: v for k, v in ri.items() if k[0] == source} == {
            (source, '44001'): 0.25, (source, '44003'): 0.75}
        assert {k: v for k, v in both.items() if k[0] == source} == {
            (source, '44001'): round(10 / 90, 9),
            (source, '44003'): round(30 / 90, 9),
            (source, '25001'): round(50 / 90, 9)}
    else:
        assert {k: v for k, v in ri.items() if k[0] == source} == {
            (source, '44003'): 1.0}
        assert {k: v for k, v in both.items() if k[0] == source} == {
            (source, '44003'): 0.375, (source, '25001'): 0.625}
        assert both[('02801', '44001')] == 1.0


def test_crosswalk_records_its_targets(client):
    tracts = block_crosswalk(client, 'place', 'tract', state='RI')
    assert tracts.attrs == {'level': 'tract', 'vintage': 2020}
    districts = block_crosswalk(client, 'tract', 'congressional district',
                                state='RI', to_plan=118)
    assert districts.attrs == {'level': 'congressional district'}


def test_repeated_states(client):
    pd.testing.assert_frame_equal(
        block_crosswalk(client, 'zcta', 'county', state=['RI', '44', 'ri']),
        block_crosswalk(client, ZCTA, 'county', state='RI'))


@pytest.mark.asyncio
@pytest.mark.parametrize('level', [AIANNH, ZCTA])
async def test_async_across_state_lines(client, server, level):
    expected = block_crosswalk(client, level, 'county', state=['RI', 'MA'])
    assignments = get_block_assignments(client, level, state='RI')
    async with make_client(cache=':memory:',
                           transport=AsyncTransport(server),
                           sync=False) as aclient:
        result = await ablock_crosswalk(aclient, level, 'county',
                                        state=['RI', 'MA'])
        aassignments = await aget_block_assignments(aclient, level,
                                                    state='RI')
    pd.testing.assert_frame_equal(result, expected)
    pd.testing.assert_frame_equal(aassignments, assignments)


# ---------------------------------------------------------------------------
# Live test
# ---------------------------------------------------------------------------

@pytest.mark.network
def test_live_west_virginia_districts():
    with make_client(cache=':memory:') as client:
        crosswalk = block_crosswalk(client, 'congressional district',
                                    'congressional district', state='WV',
                                    from_plan=116, to_plan=118)
    # West Virginia went from three districts to two; the third is now
    # wholly in the first.
    weights = _weights(crosswalk)
    assert weights[('5403', '5401')] == 1.0
    sums = crosswalk.groupby('FROM_GEOID')['WEIGHT'].sum()
    assert sums.round(9).eq(1).all()


@pytest.mark.network
def test_live_zcta_across_state_lines():
    # ZCTA 02861 (Pawtucket) crosses from Rhode Island into
    # Massachusetts; its blocks in both states add up to TIGERweb's
    # population for it.
    with make_client(cache=':memory:') as client:
        crosswalk = block_crosswalk(client, ZCTA, 'county',
                                    state=['RI', 'MA'])
        zcta = query_features(client, 'ZIP Code Tabulation Areas',
                              vintage=2020, where="GEOID = '02861'",
                              fields=('GEOID', 'POP100'), geometry=False)
    parts = crosswalk[crosswalk['FROM_GEOID'] == '02861']
    assert set(parts['TO_GEOID'].str[:2]) == {'25', '44'}
    assert parts['POPULATION'].sum() == int(zcta['POP100'].iloc[0])
    assert parts['WEIGHT'].sum() == pytest.approx(1)
