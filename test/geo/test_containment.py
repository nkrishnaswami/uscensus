"""Tests for uscensus.geo.containment against a fake TIGERweb server."""
import re
from urllib.parse import parse_qs

import geopandas as gpd
import httpx
import pandas as pd
import pytest
from shapely.geometry import box, shape

from uscensus.geo import acontained_within, contained_within
from uscensus.geo.containment import (
    AIANNH,
    AIANNH_RESERVATION,
    AIANNH_TRUST_LAND,
    GEOID_PARTS,
    MAX_CODES,
    URBAN_AREA,
    _data_requests,
    _join_data,
    _Request,
    level_layers,
)
from uscensus.util.webcache import make_client

ROOT = '/arcgis/rest/services'
ACS2023 = f'{ROOT}/TIGERweb/tigerWMS_ACS2023/MapServer'

# A strip of Rhode Island, one degree of longitude to a unit.
X0, Y0, UNIT = -71.6, 41.7, 0.05


def _box(xmin, xmax, ymin=0, ymax=2):
    return box(X0 + xmin * UNIT, Y0 + ymin * UNIT,
               X0 + xmax * UNIT, Y0 + ymax * UNIT)


def _feature(geoid, name, geometry, state=None):
    properties = {'GEOID': geoid, 'NAME': name}
    if state:
        properties['STATE'] = state
    return {'type': 'Feature', 'geometry': geometry.__geo_interface__,
            'properties': properties}


# Layer number -> (name, features).
LAYERS = {
    28: ('Incorporated Places', [
        _feature('4400100', 'Town city', _box(0, 4), '44')]),
    30: ('Census Designated Places', [
        _feature('4400200', 'Village CDP', _box(0, 2), '44')]),
    8: ('Census Tracts', [
        # Wholly inside the city.
        _feature('44007000100', 'Census Tract 1', _box(0, 2), '44'),
        # Two thirds inside.
        _feature('44007000200', 'Census Tract 2', _box(3, 4.5), '44'),
        # An eighth inside.
        _feature('44009000300', 'Census Tract 3', _box(3.5, 7.5), '44'),
        # Touching only.
        _feature('44007000400', 'Census Tract 4', _box(4, 6), '44'),
        # Overlapping, but in another state's layer rows.
        _feature('36001000100', 'Census Tract 1', _box(1, 2, 0, 1), '36'),
    ]),
    88: ('Urban Areas', [
        _feature('12345', 'Town, RI Urban Area', _box(0, 3))]),
    2: ('2020 Census ZIP Code Tabulation Areas', [
        _feature('02901', 'ZCTA5 02901', _box(-1, 1)),
        _feature('02902', 'ZCTA5 02902', _box(1, 9))]),
    # An area with a reservation and, elsewhere, trust land; one with
    # only a reservation; and one with only trust land.
    36: ('Federal American Indian Reservations', [
        _feature('0010R', 'River Reservation', _box(3, 4)),
        _feature('0020R', 'Hill Reservation', _box(0, 1))]),
    38: ('Off-Reservation Trust Lands', [
        _feature('0010T', 'River Off-Reservation Trust Land', _box(8, 11)),
        _feature('0030T', 'Lake Off-Reservation Trust Land', _box(1, 2))]),
    **{40 + i: (name, []) for i, name in enumerate([
        'State American Indian Reservations', 'American Indian Joint-Use Areas',
        'Alaska Native Village Statistical Areas',
        'Oklahoma Tribal Statistical Areas',
        'State Designated Tribal Statistical Areas',
        'Tribal Designated Statistical Areas', 'Hawaiian Home Lands'])},
}


class FakeTigerWeb:
    """Serves the layers above, filtering queries by GEOID, state and
    bounding box.
    """

    def __init__(self):
        self.queries = []

    def layer_meta(self, number):
        name, features = LAYERS[number]
        fields = ['GEOID', 'NAME'] + (
            ['STATE'] if features and 'STATE' in features[0]['properties']
            else [])
        return {'name': name, 'maxRecordCount': 1000,
                'objectIdField': 'OBJECTID',
                'fields': [{'name': f, 'type': 'esriFieldTypeString'}
                           for f in fields]}

    def query(self, number, params):
        self.queries.append((number, params))
        features = LAYERS[number][1]
        where = params['where']
        if m := re.search(r'GEOID IN \(([^)]*)\)', where):
            wanted = set(re.findall(r"'([^']*)'", m.group(1)))
            features = [f for f in features
                        if f['properties']['GEOID'] in wanted]
        if m := re.search(r'AIANNH IN \(([^)]*)\)', where):
            wanted = set(re.findall(r"'([^']*)'", m.group(1)))
            features = [f for f in features
                        if f['properties']['GEOID'][:4] in wanted]
        if m := re.search(r"STATE='(\d\d)'", where):
            features = [f for f in features
                        if f['properties'].get('STATE') == m.group(1)]
        if 'geometry' in params:
            search = box(*(float(v) for v in params['geometry'].split(',')))
            features = [f for f in features
                        if shape(f['geometry']).intersects(search)]
        return {'type': 'FeatureCollection', 'features': features}

    def __call__(self, request):
        path = request.url.path
        params = {k: v[0]
                  for k, v in parse_qs(request.url.query.decode()).items()}
        if path == f'{ROOT}/TIGERweb':
            doc = {'services': [
                {'name': 'TIGERweb/tigerWMS_ACS2023', 'type': 'MapServer'}]}
        elif path == ROOT:
            doc = {'folders': ['TIGERweb'], 'services': []}
        elif path == ACS2023:
            doc = {'layers': [{'id': n, 'name': name}
                              for n, (name, _) in LAYERS.items()]}
        elif m := re.fullmatch(rf'{ACS2023}/(\d+)(/query)?', path):
            number = int(m.group(1))
            doc = (self.query(number, params) if m.group(2)
                   else self.layer_meta(number))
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
    return FakeTigerWeb()


@pytest.fixture
def client(server):
    return make_client(transport=SyncTransport(server))


@pytest.fixture
def aclient(server):
    return make_client(sync=False, transport=AsyncTransport(server))


# ---------------------------------------------------------------------------
# contained_within
# ---------------------------------------------------------------------------

def test_contained_within_shares_and_threshold(client):
    inside = contained_within(client, 'tract', 'place', '4400100',
                              vintage=2023)
    assert list(inside.columns) == ['GEOID', 'NAME', 'WITHIN', 'SHARE']
    assert inside['GEOID'].tolist() == ['44007000100', '44007000200']
    assert (inside['WITHIN'] == '4400100').all()
    assert inside['SHARE'].tolist() == pytest.approx([1, 2 / 3], abs=0.01)


def test_contained_within_threshold_zero_keeps_overlaps_only(client):
    inside = contained_within(client, 'tract', 'place', '4400100',
                              vintage=2023, min_share=0)
    # Not the tract that only touches, nor the other state's.
    assert inside['GEOID'].tolist() == [
        '44007000100', '44007000200', '44009000300']
    assert inside['SHARE'].iloc[2] == pytest.approx(1 / 8, abs=0.01)


def test_contained_within_wholly(client):
    inside = contained_within(client, 'tract', 'place', '4400100',
                              vintage=2023, min_share=0.99)
    assert inside['GEOID'].tolist() == ['44007000100']
    # Not exactly 1: these boxes' edges don't share vertices, so they
    # bend apart when projected (TIGER boundaries share vertices).
    assert inside['SHARE'].iloc[0] == pytest.approx(1, abs=0.001)


def test_contained_within_limits_to_the_state(client, server):
    contained_within(client, 'tract', 'place', '4400100', vintage=2023)
    tract_queries = [p for n, p in server.queries if n == 8]
    assert tract_queries and all("STATE='44'" in p['where']
                                 for p in tract_queries)


def test_contained_within_several_parents_and_layers(client):
    # Places span two layers: an incorporated place and a CDP.
    inside = contained_within(client, 'tract', 'place', '4400200',
                              '4400100', vintage=2023)
    assert inside[['WITHIN', 'GEOID']].values.tolist() == [
        ['4400100', '44007000100'], ['4400100', '44007000200'],
        ['4400200', '44007000100']]


def test_contained_within_children_not_in_states(client, server):
    inside = contained_within(client, 'zip code tabulation area', 'place',
                              '4400100', vintage=2023, min_share=0)
    assert inside['GEOID'].tolist() == ['02901', '02902']
    assert inside['SHARE'].tolist() == pytest.approx([0.5, 3 / 8], abs=0.01)
    zcta_queries = [p for n, p in server.queries if n == 2]
    assert all('STATE' not in p['where'] for p in zcta_queries)


def test_contained_within_zcta_alias(client):
    expected = contained_within(client, 'zip code tabulation area', 'place',
                                '4400100', vintage=2023, min_share=0)
    got = contained_within(client, 'zcta', 'place', '4400100',
                           vintage=2023, min_share=0)
    pd.testing.assert_frame_equal(got, expected)


def test_contained_within_an_american_indian_area(client):
    # Tract 2 is two thirds in the reservation, and ZCTA 02902 an eighth
    # in the reservation and an eighth in the trust land.
    inside = contained_within(client, 'tract', AIANNH, '0010', vintage=2023)
    assert inside['GEOID'].tolist() == ['44007000200']
    assert inside['SHARE'].tolist() == pytest.approx([2 / 3], abs=0.01)
    inside = contained_within(client, 'zcta', AIANNH, '0010', vintage=2023,
                              min_share=0)
    assert inside['SHARE'].tolist() == pytest.approx([1 / 4], abs=0.01)
    # A part by itself.
    inside = contained_within(client, 'zcta', AIANNH_RESERVATION, '0010R',
                              vintage=2023, min_share=0)
    assert inside['SHARE'].tolist() == pytest.approx([1 / 8], abs=0.01)


def test_contained_within_american_indian_areas_inside(client):
    # The first area's trust land, three quarters of it, is far outside
    # the city, and its bounding box, but counts.
    inside = contained_within(client, AIANNH, 'place', '4400100',
                              vintage=2023, min_share=0)
    assert inside['GEOID'].tolist() == ['0010', '0020', '0030']
    assert inside['NAME'].tolist() == [
        'River Reservation', 'Hill Reservation',
        'Lake Off-Reservation Trust Land']
    assert inside['SHARE'].tolist() == pytest.approx([1 / 4, 1, 1], abs=0.01)
    parts = contained_within(client, AIANNH_TRUST_LAND, 'place', '4400100',
                             vintage=2023)
    assert parts['GEOID'].tolist() == ['0030T']


def test_contained_within_no_american_indian_areas(client, monkeypatch):
    for number in (36, 38):
        monkeypatch.setitem(LAYERS, number, (LAYERS[number][0], []))
    assert contained_within(client, AIANNH, 'place', '4400100',
                            vintage=2023).empty


@pytest.mark.asyncio
async def test_acontained_within_american_indian_areas(client, aclient):
    for args in ((AIANNH, 'place', '4400100', '4400200'),
                 ('zcta', AIANNH, '0010')):
        pd.testing.assert_frame_equal(
            await acontained_within(aclient, *args, vintage=2023, min_share=0),
            contained_within(client, *args, vintage=2023, min_share=0))


def test_contained_within_an_urban_area(client):
    inside = contained_within(client, 'place', URBAN_AREA, '12345',
                              vintage=2023)
    assert inside['GEOID'].tolist() == ['4400100', '4400200']


@pytest.mark.parametrize('vintage, dataset, census', [
    (2012, 'acs/acs5', 2010), (2020, 'acs/acs5', 2010), (2021, None, 2010),
    (2010, None, 2010), (2022, 'acs/acs1', 2020), ('2024', None, 2020)])
def test_urban_area_layers_are_those_of_the_definition(vintage, dataset, census):
    names = [name for name, _ in level_layers(URBAN_AREA, vintage, dataset)]
    assert names == (['Urban Areas'] if census == 2020 else [
        '2010 Census Urbanized Areas', '2010 Census Urban Clusters'])


@pytest.mark.parametrize('vintage, dataset', [(2010, 'acs/acs5'), (2011, None)])
def test_urban_areas_of_2000_have_no_boundaries(vintage, dataset):
    with pytest.raises(ValueError, match='No urban area boundaries'):
        level_layers(URBAN_AREA, vintage, dataset)


def test_current_and_2020_census_urban_areas():
    assert level_layers(URBAN_AREA, 'current') == [('Urban Areas', 'current')]
    for dataset in (None, 'dec/dhc'):
        assert level_layers(URBAN_AREA, 2020, dataset) == [
            ('2020 Urban Areas', 2020)]


def test_contained_within_nothing_inside(client):
    inside = contained_within(client, 'zip code tabulation area', 'place',
                              '4400200', vintage=2023, min_share=1)
    assert inside.empty
    assert list(inside.columns) == ['GEOID', 'NAME', 'WITHIN', 'SHARE']


def test_contained_within_unknown_geoid(client):
    with pytest.raises(ValueError, match=r"No place with GEOID \['4499999'\]"):
        contained_within(client, 'tract', 'place', '4400100', '4499999',
                         vintage=2023)


def test_shares_with_no_children_found():
    # TIGERweb found nothing in the parent's bounding box.
    request = _Request('tract', 'place', ('4400100',), 0.5)
    parents = request.check_parents(gpd.GeoDataFrame(
        {'GEOID': ['4400100'], 'NAME': ['A']}, geometry=[_box(0, 2)],
        crs='EPSG:4326'))
    none = gpd.GeoDataFrame({'GEOID': [], 'NAME': []}, geometry=[],
                            crs='EPSG:4326')
    shares = request.shares(parents, {'4400100': none})
    assert shares.empty
    assert list(shares.columns) == ['GEOID', 'NAME', 'WITHIN', 'SHARE']


@pytest.mark.parametrize('args, kwargs, message', [
    (('census block', 'place', '4400100'), {}, 'Unsupported geography'),
    (('tract', 'city', '4400100'), {}, 'Unsupported geography'),
    (('tract', 'place'), {}, 'No place GEOIDs'),
    (('tract', 'place', "44' OR '1'='1"), {}, 'Invalid GEOID'),
    (('tract', 'place', '4400100'), {'min_share': 1.5}, 'min_share'),
])
def test_contained_within_invalid_arguments(client, args, kwargs, message):
    with pytest.raises(ValueError, match=message):
        contained_within(client, *args, vintage=2023, **kwargs)


@pytest.mark.asyncio
async def test_acontained_within_matches_sync(client, aclient):
    expected = contained_within(client, 'tract', 'place', '4400200',
                                '4400100', vintage=2023, min_share=0)
    got = await acontained_within(aclient, 'tract', 'place', '4400200',
                                  '4400100', vintage=2023, min_share=0)
    pd.testing.assert_frame_equal(got, expected)


# ---------------------------------------------------------------------------
# Census Data API requests and joins
# ---------------------------------------------------------------------------

def _requests(inside, level):
    return _data_requests(inside, level, GEOID_PARTS[level])


def _inside(*geoids):
    return pd.DataFrame({'GEOID': list(geoids), 'NAME': '',
                         'WITHIN': '4400100', 'SHARE': 1.0})


def test_data_requests_group_by_enclosing_geographies():
    requests = _requests(
        _inside('44007000100', '44007000200', '25005000300'), 'tract')
    assert requests == [
        ({'state': ['44'], 'county': ['007']}, ['000100', '000200']),
        ({'state': ['25'], 'county': ['005']}, ['000300'])]
    assert _requests(_inside('02901', '02902'),
                          'zip code tabulation area') == [
        ({}, ['02901', '02902'])]
    assert _requests(_inside('4459000', '4419180'), 'place') == [
        ({'state': ['44']}, ['59000', '19180'])]


def test_data_requests_merge_counties_of_a_state():
    # One request for the tracts of two counties: the API takes a list
    # of counties only with a wildcard for the tracts.
    requests = _requests(
        _inside('44007000100', '44009000300', '44007000200'), 'tract')
    assert requests == [
        ({'state': ['44'], 'county': ['007', '009']}, ['*'])]
    # Block groups in two tracts of a county likewise.
    assert _requests(_inside('440070001001', '440070002002'),
                          'block group') == [
        ({'state': ['44'], 'county': ['007'], 'tract': ['000100', '000200']},
         ['*'])]


def test_data_requests_use_a_wildcard_for_many_codes():
    many = _inside(*(f'44007{i:06d}' for i in range(MAX_CODES + 1)))
    assert _requests(many, 'tract') == [
        ({'state': ['44'], 'county': ['007']}, ['*'])]


def test_data_requests_check_geoids():
    with pytest.raises(ValueError, match='not a tract GEOID'):
        _requests(_inside('4400100'), 'tract')


def test_join_data_filters_and_adds_shares():
    data = pd.DataFrame({'B01003_001E': [10, 20, 30],
                         'state': '44', 'county': '007',
                         'tract': ['000100', '000200', '000900']})
    data.attrs = {'geography': ['state', 'county', 'tract'],
                  'level': 'tract'}
    inside = _inside('44007000100', '44007000200')
    inside.loc[1, 'SHARE'] = 0.6
    joined = _join_data(data, inside, GEOID_PARTS['tract'])
    assert joined.to_dict('list') == {
        'B01003_001E': [10, 20], 'state': ['44', '44'],
        'county': ['007', '007'], 'tract': ['000100', '000200'],
        'WITHIN': ['4400100', '4400100'], 'SHARE': [1.0, 0.6]}
    assert joined.attrs == data.attrs


def test_join_data_needs_the_geography_columns():
    with pytest.raises(ValueError, match="not in data: \\['tract'\\]"):
        _join_data(pd.DataFrame({'state': ['44'], 'county': ['007']}),
                   _inside('44007000100'), GEOID_PARTS['tract'])


@pytest.mark.network
def test_contained_within_live():
    # Ann Arbor, MI: its tracts don't all follow the city line.
    client = make_client()
    inside = contained_within(client, 'tract', 'place', '2603000',
                              vintage=2023, min_share=0)
    assert inside['GEOID'].str.startswith('26161').all()
    assert (inside['SHARE'] < 0.5).any() and (inside['SHARE'] > 0.99).any()
    most = inside[inside['SHARE'] >= 0.5]
    assert 25 <= len(most) <= 45
