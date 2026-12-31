"""Tests for uscensus.geo.interpolation, with a fake TIGERweb for blocks."""
import io
import re
import zipfile
from urllib.parse import parse_qs

import geopandas as gpd
import httpx
import pandas as pd
import pytest
import shapely
from shapely.geometry import box

from uscensus.geo import (
    apopulation_weights,
    apply_crosswalk,
    area_weights,
    population_weights,
    query_features,
)
from uscensus.util.webcache import make_client

ROOT = '/arcgis/rest/services'
CENSUS2020 = f'{ROOT}/TIGERweb/tigerWMS_Census2020/MapServer'

# A strip of Rhode Island, a twentieth of a degree to a unit.  In an
# equal-area projection, rectangles in longitude and latitude with the
# same latitudes have areas in proportion to their widths.
X0, Y0, UNIT = -71.6, 41.7, 0.05


def _box(xmin, xmax, ymin=0, ymax=2):
    # Densified, as real boundaries are, so that its edges stay its
    # edges when projected.
    return shapely.segmentize(box(X0 + xmin * UNIT, Y0 + ymin * UNIT,
                                  X0 + xmax * UNIT, Y0 + ymax * UNIT),
                              UNIT / 1000)


def _shapes(geoids, boxes, column='GEOID'):
    return gpd.GeoDataFrame({column: geoids}, geometry=boxes,
                            crs='EPSG:4326')


def _weights(df):
    return {(f, t if isinstance(t, str) else None): round(w, 9)
            for f, t, w in
            df[['FROM_GEOID', 'TO_GEOID', 'WEIGHT']].itertuples(index=False)}


# ---------------------------------------------------------------------------
# Area weights
# ---------------------------------------------------------------------------

def test_area_weights():
    source = _shapes(['A', 'B', 'C', 'D'],
                     [_box(0, 2), _box(2, 4), _box(10, 11), None])
    # In another coordinate system, as a local file might be.
    target = _shapes(['X', 'Y'], [_box(0, 1), _box(1, 3)],
                     column='NAME').to_crs('EPSG:3857')
    weights = area_weights(source, target, target_geoid='NAME')
    assert list(weights.columns) == ['FROM_GEOID', 'TO_GEOID', 'AREA_PART',
                                     'WEIGHT']
    # B is half outside every target; C and D (no boundary) wholly.
    assert _weights(weights) == {
        ('A', 'X'): 0.5, ('A', 'Y'): 0.5, ('B', 'Y'): 0.5, ('B', None): 0.5,
        ('C', None): 1.0, ('D', None): 1.0}
    assert weights.loc[0, 'AREA_PART'] > 0
    data = pd.DataFrame({'GEOID': ['A', 'B', 'C', 'D'],
                         'pop': [100.0, 10.0, 7.0, 1.0],
                         'pop_moe': [10.0, 4.0, 1.0, 1.0]})
    moved = apply_crosswalk(data, weights, counts=['pop'],
                            moes=['pop_moe']).set_index('GEOID')
    assert moved['pop'].to_dict() == pytest.approx({'X': 50.0, 'Y': 55.0})
    assert moved.loc['Y', 'pop_moe'] == pytest.approx((25 + 4) ** 0.5)


def test_area_weights_of_query_results():
    source = _shapes(['44', '25'], [_box(0, 2), _box(2, 4)], column='state')
    source.attrs['geography'] = ['state']
    target = _shapes(['X'], [_box(0, 3)])
    target.attrs = {'level': 'county', 'vintage': 2023, 'dataset': 'acs/acs5'}
    weights = area_weights(source, target)
    assert _weights(weights) == {('44', 'X'): 1.0, ('25', 'X'): 0.5,
                                 ('25', None): 0.5}
    assert weights.attrs == {'level': 'county', 'vintage': 2023}
    # Named by another column, the targets need not be of that level.
    named = area_weights(source, target.rename(columns={'GEOID': 'NAME'}),
                         target_geoid='NAME')
    assert named.attrs == {}


def test_area_weights_empty():
    empty = _shapes([], [])
    weights = area_weights(empty, _shapes(['X'], [_box(0, 1)]))
    assert weights.empty
    assert list(weights.columns) == ['FROM_GEOID', 'TO_GEOID', 'AREA_PART',
                                     'WEIGHT']


@pytest.mark.parametrize('source,kwargs,error,match', [
    (pd.DataFrame({'GEOID': ['A']}), {}, TypeError, 'must be a GeoDataFrame'),
    (gpd.GeoDataFrame({'GEOID': ['A']}, geometry=[_box(0, 1)]), {},
     ValueError, 'no coordinate reference system'),
    (_shapes(['A'], [_box(0, 1)]), {'source_geoid': 'TRACT'}, ValueError,
     "no column 'TRACT'"),
    (_shapes(['A', 'A'], [_box(0, 1), _box(1, 2)]), {}, ValueError,
     r"repeat GEOIDs: \['A'\]"),
])
def test_invalid_boundaries(source, kwargs, error, match):
    with pytest.raises(error, match=match):
        area_weights(source, _shapes(['X'], [_box(0, 1)]), **kwargs)


# ---------------------------------------------------------------------------
# Population weights
# ---------------------------------------------------------------------------

def _county(geoid, geometry):
    return {'type': 'Feature', 'geometry': geometry.__geo_interface__,
            'properties': {'GEOID': geoid}}


def _block(geoid, population, housing, x, y):
    return {'type': 'Feature', 'geometry': None, 'properties': {
        'GEOID': geoid, 'STATE': geoid[:2], 'COUNTY': geoid[2:5],
        'POP100': population, 'HU100': housing,
        'INTPTLAT': f'{Y0 + y * UNIT:+.7f}',
        'INTPTLON': f'{X0 + x * UNIT:+.7f}'}}


COUNTIES = [
    _county('44007', _box(0, 3, 0, 4)),
    _county('44009', _box(3, 6, 0, 4)),
    # In the sources' bounding box, but not touching them.
    _county('44001', _box(5.5, 6, 3, 4)),
]

BLOCKS = [
    # Source A (0-2): 30 people in X (0-1), 10 in Y (1-3).
    _block('440070001001000', 30, 12, 0.5, 1),
    _block('440070001001001', 10, 4, 1.5, 1),
    # Source B (2-4): 5 people in Y, 15 outside every target; and a block
    # without people.
    _block('440070002001000', 5, 2, 2.5, 1),
    _block('440090002001000', 15, 6, 3.5, 1),
    _block('440090002001001', 0, 0, 3.8, 1),
    # Source C (4-6) has no people: split by area.
    _block('440090003001000', 0, 0, 4.5, 1),
    _block('440010004001000', 99, 9, 5.8, 3.5),
]

def _assignment_zip():
    """A block assignment file: source A's two blocks in different
    county subdivisions.
    """
    rows = ['BLOCKID|COUNTYFP|COUSUBFP'] + [
        f"{f['properties']['GEOID']}|{f['properties']['GEOID'][2:5]}|"
        f"{'00002' if f['properties']['GEOID'].endswith('1001') else '00001'}"
        for f in BLOCKS]
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, 'w') as zf:
        zf.writestr('BlockAssign_ST44_RI_MCD.txt', '\n'.join(rows))
    return buffer.getvalue()


BAF_PATH = '/geo/docs/maps-data/data/baf2020/BlockAssign_ST44_RI.zip'

LAYERS = {82: ('Counties', ['GEOID']),
          10: ('Census Blocks', ['GEOID', 'STATE', 'COUNTY', 'POP100',
                                 'HU100', 'INTPTLAT', 'INTPTLON'])}


class FakeTigerWeb:
    """Serves the 2020 census's counties (by bounding box) and blocks (by
    state and county).
    """

    def __init__(self):
        self.block_queries = []

    def query(self, number, params):
        if number == 82:
            search = box(*(float(v) for v in params['geometry'].split(',')))
            features = [f for f in COUNTIES
                        if search.intersects(box(*_bounds(f)))]
        else:
            state, county = re.fullmatch(
                r"STATE='(\d\d)' AND COUNTY='(\d{3})'",
                params['where']).groups()
            self.block_queries.append(state + county)
            features = [f for f in BLOCKS
                        if f['properties']['GEOID'][:5] == state + county]
        return {'type': 'FeatureCollection', 'features': features}

    def __call__(self, request):
        path = request.url.path
        params = {k: v[0]
                  for k, v in parse_qs(request.url.query.decode()).items()}
        if path == BAF_PATH:
            return httpx.Response(200, content=_assignment_zip())
        if path == f'{ROOT}/TIGERweb':
            doc = {'services': [{'name': 'TIGERweb/tigerWMS_Census2020',
                                 'type': 'MapServer'}]}
        elif path == CENSUS2020:
            doc = {'layers': [{'id': n, 'name': name}
                              for n, (name, _) in LAYERS.items()]}
        elif m := re.fullmatch(rf'{CENSUS2020}/(\d+)(/query)?', path):
            number = int(m.group(1))
            name, fields = LAYERS[number]
            doc = (self.query(number, params) if m.group(2) else
                   {'name': name, 'maxRecordCount': 100000,
                    'fields': [{'name': f, 'type': 'esriFieldTypeString'}
                               for f in fields]})
        else:
            return httpx.Response(404, text='not found')
        return httpx.Response(200, json=doc)


def _bounds(feature):
    return shapely.geometry.shape(feature['geometry']).bounds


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
    return FakeTigerWeb()


@pytest.fixture
def client(server):
    with make_client(cache=':memory:', transport=SyncTransport(server)) as c:
        yield c


SOURCE = _shapes(['A', 'B', 'C'], [_box(0, 2), _box(2, 4), _box(4, 6)])
TARGET = _shapes(['X', 'Y'], [_box(0, 1), _box(1, 3)])


def test_population_weights(client, server):
    weights = population_weights(client, SOURCE, TARGET)
    assert list(weights.columns) == ['FROM_GEOID', 'TO_GEOID', 'POPULATION',
                                     'WEIGHT']
    assert _weights(weights) == {
        ('A', 'X'): 0.75, ('A', 'Y'): 0.25, ('B', 'Y'): 0.25,
        ('B', None): 0.75, ('C', None): 1.0}
    assert weights.set_index(['FROM_GEOID', 'TO_GEOID'])[
        'POPULATION'].to_dict()[('A', 'X')] == 30
    # Only the counties the sources touch.
    assert sorted(server.block_queries) == ['44007', '44009']


def test_housing_units(client):
    weights = population_weights(client, SOURCE, TARGET,
                                 measure='housing units')
    assert 'HOUSING_UNITS' in weights.columns
    assert _weights(weights)[('A', 'X')] == 0.75


def test_sources_without_people_split_by_area(client):
    # C has no people: half of it is in Z.
    target = _shapes(['X', 'Y', 'Z'], [_box(0, 1), _box(1, 3), _box(4, 5)])
    weights = population_weights(client, SOURCE, target)
    assert _weights(weights)[('C', 'Z')] == 0.5
    assert _weights(weights)[('C', None)] == 0.5


def test_no_counties(client, server):
    # Far from every county: no blocks, so by area.
    source = _shapes(['F'], [_box(100, 101)])
    target = _shapes(['X'], [_box(100, 100.5)])
    weights = population_weights(client, source, target)
    assert _weights(weights) == {('F', 'X'): 0.5, ('F', None): 0.5}
    assert server.block_queries == []


def test_empty_sources(client):
    weights = population_weights(client, _shapes([], []), TARGET)
    assert weights.empty


def test_county_controls(client, caplog):
    # 44009 grew from 15 people to 30: B's part there doubles.  A is in
    # 44007 alone, so its shares stay the same; 44007 has no control.
    controls = pd.Series({'44009': 30, '44005': 1})
    weights = population_weights(client, SOURCE, TARGET, controls=controls)
    assert _weights(weights) == {
        ('A', 'X'): 0.75, ('A', 'Y'): 0.25, ('B', 'Y'): round(5 / 35, 9),
        ('B', None): round(30 / 35, 9), ('C', None): 1.0}
    assert "No control totals for ['44007']" in caplog.text
    by_pair = weights.set_index(['FROM_GEOID', 'TO_GEOID'])['POPULATION']
    assert by_pair[('A', 'X')] == 30


def test_county_subdivision_controls(client, server):
    # Source A's second block (10 people, in Y) is alone in a subdivision
    # that grew to 30; the other subdivision (35 people) is unchanged, so
    # A splits evenly between X and Y.
    controls = pd.Series({'4400700001': 35, '4400700002': 30})
    weights = population_weights(client, SOURCE, TARGET, controls=controls)
    assert _weights(weights)[('A', 'X')] == 0.5


@pytest.mark.asyncio
async def test_async_county_subdivision_controls(client, server):
    controls = pd.Series({'4400700001': 35, '4400700002': 30})
    expected = population_weights(client, SOURCE, TARGET, controls=controls)
    async with make_client(cache=':memory:', sync=False,
                           transport=AsyncTransport(server)) as aclient:
        result = await apopulation_weights(aclient, SOURCE, TARGET,
                                           controls=controls)
    pd.testing.assert_frame_equal(result, expected)


def test_controls_for_counties_without_people(client):
    # Nothing to scale: C stays split by area.
    target = _shapes(['X', 'Y', 'Z'], [_box(0, 1), _box(1, 3), _box(4, 5)])
    weights = population_weights(client, SOURCE, target,
                                 controls=pd.Series({'44009': 30,
                                                     '44007': 40}))
    assert _weights(weights)[('C', 'Z')] == 0.5


@pytest.mark.parametrize('kwargs,error,match', [
    ({'year': 2000}, ValueError, 'No block populations for 2000'),
    ({'measure': 'jobs'}, ValueError, "Unknown measure 'jobs'"),
    ({'controls': {'44007': 1}}, TypeError, 'controls must be a Series'),
    ({'controls': pd.Series({'44': 1})}, ValueError,
     r"10-digit county subdivision GEOIDs, not \['44'\]"),
])
def test_invalid_arguments(client, kwargs, error, match):
    with pytest.raises(error, match=match):
        population_weights(client, SOURCE, TARGET, **kwargs)


@pytest.mark.asyncio
async def test_async_twin_matches_sync(client, server):
    expected = population_weights(client, SOURCE, TARGET)
    async with make_client(cache=':memory:', sync=False,
                           transport=AsyncTransport(server)) as aclient:
        result = await apopulation_weights(aclient, SOURCE, TARGET)
    pd.testing.assert_frame_equal(result, expected)


@pytest.mark.asyncio
async def test_async_empty_sources(server):
    async with make_client(cache=':memory:', sync=False,
                           transport=AsyncTransport(server)) as aclient:
        weights = await apopulation_weights(aclient, _shapes([], []), TARGET)
    assert weights.empty
    assert server.block_queries == []


# ---------------------------------------------------------------------------
# Live test
# ---------------------------------------------------------------------------

@pytest.mark.network
def test_live_population_weights():
    with make_client(cache=':memory:') as client:
        tracts = query_features(client, 'Census Tracts', vintage=2020,
                                state='11', fields=('GEOID', 'POP100'))
        zctas = query_features(client, 'ZIP Code Tabulation Areas',
                               vintage=2020, where="GEOID IN ('20001')",
                               fields=('GEOID', 'POP100'))
        weights = population_weights(client, tracts, zctas)
    data = pd.DataFrame(tracts.drop(columns='geometry'))
    moved = apply_crosswalk(data, weights, counts=['POP100'])
    # Tracts and ZCTAs are both made of whole 2020 blocks.
    assert moved.set_index('GEOID').loc['20001', 'POP100'] == pytest.approx(
        zctas['POP100'].iloc[0])
