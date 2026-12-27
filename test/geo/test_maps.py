"""Tests for uscensus.geo.maps against a fake TIGERweb server."""
import logging
import re
import sys
from urllib.parse import parse_qs

import geopandas as gpd
import httpx
import matplotlib
import matplotlib.pyplot as plt
import pandas as pd
import pytest
import shapely
from shapely.geometry import Point, box, shape

from uscensus.geo import (
    aerase_water,
    awith_geometry,
    erase_water,
    get_gazetteer,
    plot_map,
    shift_states,
    with_geometry,
)
from uscensus.geo import maps as maps_module
from uscensus.geo.containment import AIANNH, AIANNH_RESERVATION
from uscensus.geo.maps import EQUAL_AREA
from uscensus.util.webcache import make_client

matplotlib.use('Agg')

ROOT = '/arcgis/rest/services'
ACS2023 = f'{ROOT}/TIGERweb/tigerWMS_ACS2023/MapServer'
HYDRO = f'{ROOT}/TIGERweb/Hydro/MapServer'


def _feature(properties, geometry):
    return {'type': 'Feature', 'geometry': geometry.__geo_interface__,
            'properties': properties}


# Layer path -> (name, fields, features).
LAYERS = {
    f'{ACS2023}/82': ('Counties', ['GEOID', 'NAME', 'STATE'], [
        _feature({'GEOID': '44007', 'NAME': 'Providence', 'STATE': '44'},
                 box(-71.8, 41.7, -71.4, 42.0)),
        _feature({'GEOID': '44009', 'NAME': 'Washington', 'STATE': '44'},
                 box(-71.8, 41.3, -71.4, 41.7)),
        _feature({'GEOID': '25001', 'NAME': 'Barnstable', 'STATE': '25'},
                 box(-70.6, 41.5, -69.9, 42.1)),
    ]),
    f'{ACS2023}/28': ('Incorporated Places', ['GEOID', 'NAME', 'STATE'], [
        _feature({'GEOID': '4459000', 'NAME': 'Providence', 'STATE': '44'},
                 box(-71.5, 41.8, -71.4, 41.9))]),
    f'{ACS2023}/30': ('Census Designated Places', ['GEOID', 'NAME', 'STATE'], [
        _feature({'GEOID': '4400200', 'NAME': 'Village', 'STATE': '44'},
                 box(-71.7, 41.4, -71.6, 41.5))]),
    # An area in two parts, one with a reservation only.
    f'{ACS2023}/36': ('Federal American Indian Reservations',
                      ['GEOID', 'AIANNH', 'NAME'], [
        _feature({'GEOID': '0010R', 'AIANNH': '0010', 'NAME': 'River'},
                 box(-71.5, 41.8, -71.4, 41.9)),
        _feature({'GEOID': '0020R', 'AIANNH': '0020', 'NAME': 'Hill'},
                 box(-71.7, 41.8, -71.6, 41.9))]),
    f'{ACS2023}/38': ('Off-Reservation Trust Lands',
                      ['GEOID', 'AIANNH', 'NAME'], [
        _feature({'GEOID': '0010T', 'AIANNH': '0010', 'NAME': 'River Trust'},
                 box(-71.4, 41.8, -71.2, 41.9))]),
    **{f'{ACS2023}/{40 + i}': (name, ['GEOID', 'AIANNH', 'NAME'], [])
       for i, name in enumerate([
           'State American Indian Reservations',
           'American Indian Joint-Use Areas',
           'Alaska Native Village Statistical Areas',
           'Oklahoma Tribal Statistical Areas',
           'State Designated Tribal Statistical Areas',
           'Tribal Designated Statistical Areas', 'Hawaiian Home Lands'])},
    f'{ACS2023}/88': ('Urban Areas', ['GEOID', 'NAME'], [
        _feature({'GEOID': '12345', 'NAME': 'Town, RI Urban Area'},
                 box(-71.6, 41.7, -71.4, 41.9))]),
    f'{HYDRO}/1': ('Areal Hydrography', ['AREAWATER', 'NAME'], [
        # A big bay over half of Washington County.
        _feature({'AREAWATER': 5e8, 'NAME': 'Bay'},
                 box(-71.6, 41.3, -71.4, 41.7)),
        # A pond, too small by default.
        _feature({'AREAWATER': 1e4, 'NAME': 'Pond'},
                 box(-71.8, 41.9, -71.79, 41.91)),
    ]),
}


class FakeTigerWeb:
    """Serves the layers above, filtering queries by GEOID, state,
    AREAWATER and bounding box.
    """

    def __init__(self):
        self.queries = []

    def query(self, path, params):
        self.queries.append((path, params))
        features = LAYERS[path][2]
        where = params['where']
        if m := re.search(r'GEOID IN \(([^)]*)\)', where):
            wanted = set(re.findall(r"'([^']*)'", m.group(1)))
            features = [f for f in features
                        if f['properties']['GEOID'] in wanted]
        if m := re.search(r'AIANNH IN \(([^)]*)\)', where):
            wanted = set(re.findall(r"'([^']*)'", m.group(1)))
            features = [f for f in features
                        if f['properties']['AIANNH'] in wanted]
        if m := re.search(r"STATE='(\d\d)'", where):
            features = [f for f in features
                        if f['properties']['STATE'] == m.group(1)]
        if m := re.search(r'AREAWATER >= ([\d.e+]+)', where):
            features = [f for f in features
                        if f['properties']['AREAWATER'] >= float(m.group(1))]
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
                {'name': 'TIGERweb/tigerWMS_ACS2023', 'type': 'MapServer'},
                {'name': 'TIGERweb/Hydro', 'type': 'MapServer'}]}
        elif path == ACS2023:
            doc = {'layers': [
                {'id': int(p.rsplit('/', 1)[1]), 'name': name}
                for p, (name, _, _) in LAYERS.items() if p.startswith(ACS2023)]}
        elif path.removesuffix('/query') in LAYERS:
            layer = path.removesuffix('/query')
            if path.endswith('/query'):
                doc = self.query(layer, params)
            else:
                name, fields, _ = LAYERS[layer]
                doc = {'name': name, 'maxRecordCount': 1000,
                       'fields': [{'name': f, 'type': 'esriFieldTypeString'}
                                  for f in fields]}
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


@pytest.fixture(autouse=True)
def close_figures():
    yield
    plt.close('all')


def _counties(*codes, **attrs):
    """County results as QueryBuilder returns them."""
    data = pd.DataFrame({'B01003_001E': range(len(codes)),
                         'state': [c[:2] for c in codes],
                         'county': [c[2:] for c in codes]},
                        index=[f'row{i}' for i in range(len(codes))])
    data.attrs = {'geography': ['state', 'county'], 'level': 'county',
                  'dataset': 'acs/acs5', 'vintage': 2023} | attrs
    return data


def _queries(server, layer):
    return [p for path, p in server.queries if path == f'{ACS2023}/{layer}']


# ---------------------------------------------------------------------------
# with_geometry
# ---------------------------------------------------------------------------

def test_with_geometry(client, server):
    data = _counties('44009', '44007')
    gdf = with_geometry(client, data)
    assert isinstance(gdf, gpd.GeoDataFrame)
    assert gdf.crs == 'EPSG:4326'
    assert list(gdf.index) == ['row0', 'row1']
    assert gdf.attrs == data.attrs
    assert gdf.geometry.iloc[0].equals(box(-71.8, 41.3, -71.4, 41.7))
    assert list(gdf.columns[:-1]) == list(data.columns)
    # One query for the two counties, simplified for counties.
    (query,) = _queries(server, 82)
    assert query['where'] == "(GEOID IN ('44009','44007'))"
    assert query['maxAllowableOffset'] == '0.001'
    assert 'geometry' not in data.columns


def test_with_geometry_from_a_geoid_column(client, server):
    # As apply_crosswalk returns, given a level and vintage, for data
    # without geography code columns.
    data = pd.DataFrame({'GEOID': ['44009', '44007'], 'pop': [1.0, 2.0]})
    data.attrs = {'level': 'county', 'vintage': 2023}
    gdf = with_geometry(client, data)
    assert gdf.geometry.notna().all()


def test_with_geometry_missing_boundary_warns(client, caplog):
    with caplog.at_level(logging.WARNING, logger='uscensus.geo.maps'):
        gdf = with_geometry(client, _counties('44007', '44099'))
    assert gdf.geometry.iloc[1] is None
    assert 'No boundary for 1 of 2 rows' in caplog.text


def test_with_geometry_fetches_whole_states(client, server, monkeypatch):
    monkeypatch.setattr(maps_module, '_MAX_GEOIDS', 1)
    gdf = with_geometry(client, _counties('44009', '44007', '25001'))
    assert gdf.geometry.notna().all()
    wheres = sorted(q['where'] for q in _queries(server, 82))
    assert wheres == ["(GEOID IN ('25001'))", "STATE='44'"]


def test_with_geometry_places_from_both_layers(client, server):
    data = pd.DataFrame({'NAME': ['Providence', 'Village'],
                         'GEO_ID': ['1600000US4459000', '1600000US4400200']})
    gdf = with_geometry(client, data, level='place', vintage=2023)
    assert gdf.geometry.notna().all()
    assert _queries(server, 28) and _queries(server, 30)
    # Places get the default simplification.
    assert _queries(server, 28)[0]['maxAllowableOffset'] == '0.0001'


@pytest.mark.parametrize('most', [100, 1])
def test_with_geometry_american_indian_areas(client, server, monkeypatch, most):
    # Listed, or, when there are many, from whole layers.
    monkeypatch.setattr(maps_module, '_MAX_GEOIDS', most)
    df = pd.DataFrame({'GEOID': ['0020', '0010']})
    out = with_geometry(client, df, level=AIANNH, vintage=2023)
    # The reservation and trust land are joined.
    assert out.geometry.iloc[0].equals(box(-71.7, 41.8, -71.6, 41.9))
    assert out.geometry.iloc[1].equals(box(-71.5, 41.8, -71.2, 41.9))
    # One query of each layer either way.
    assert len(server.queries) == 9
    assert all(('IN' in params['where']) == (most == 100)
               for _, params in server.queries)
    parts = with_geometry(client, pd.DataFrame({'GEOID': ['0010R']}),
                          level=AIANNH_RESERVATION, vintage=2023)
    assert parts.geometry.iloc[0].equals(box(-71.5, 41.8, -71.4, 41.9))


def test_with_geometry_urban_areas(client):
    # The 2022 ACS uses the 2020 census's, which are in the 2023 service.
    df = pd.DataFrame({'urban area': ['12345']})
    df.attrs = {'geography': ['urban area'], 'level': 'urban area',
                'vintage': 2022, 'dataset': 'acs/acs5'}
    out = with_geometry(client, df)
    assert out.geometry.iloc[0].equals(box(-71.6, 41.7, -71.4, 41.9))


def test_with_geometry_without_any_geoids(client, server):
    df = pd.DataFrame({'GEOID': ['all areas']})
    out = with_geometry(client, df, level=AIANNH, vintage=2023)
    assert out.geometry.isna().all() and not server.queries


def test_with_geometry_ignores_values_that_arent_geoids(client, server):
    data = pd.DataFrame({'GEO_ID': ['0500000US44007',
                                    "0500000US44009') OR ('1'='1"]})
    gdf = with_geometry(client, data, level='county', vintage=2023)
    assert list(gdf.geometry.isna()) == [False, True]
    (query,) = _queries(server, 82)
    assert query['where'] == "(GEOID IN ('44007'))"


def test_with_geometry_zcta_alias():
    data = pd.DataFrame({'zip code tabulation area': ['02901']})
    data.attrs['geography'] = ['zip code tabulation area']
    request = maps_module._GeometryRequest(data, 'zcta', 2023, None)
    assert request.level == 'zip code tabulation area'


def test_with_geometry_full_resolution(client, server):
    with_geometry(client, _counties('44007'), simplify=0)
    assert 'maxAllowableOffset' not in _queries(server, 82)[0]


@pytest.mark.parametrize('data, kwargs, message', [
    (_counties('44007', level=None), {}, 'No geography level'),
    (_counties('44007'), {'level': 'block'}, 'No boundaries for geography'),
    (_counties('44007', vintage=None), {}, 'No vintage'),
    (_counties('44007').assign(geometry=1), {}, 'already has a geometry'),
])
def test_with_geometry_invalid(client, data, kwargs, message):
    with pytest.raises(ValueError, match=message):
        with_geometry(client, data, **kwargs)


@pytest.mark.asyncio
async def test_awith_geometry_matches_sync(client, aclient):
    data = _counties('44009', '44007', '25001')
    expected = with_geometry(client, data)
    got = await awith_geometry(aclient, data)
    pd.testing.assert_frame_equal(pd.DataFrame(got), pd.DataFrame(expected))


# ---------------------------------------------------------------------------
# shift_states
# ---------------------------------------------------------------------------

def _places():
    return gpd.GeoDataFrame(
        {'NAME': ['Kansas', 'Anchorage', 'Attu', 'Honolulu', 'San Juan',
                  'St. Thomas', 'Guam', 'Pago Pago']},
        geometry=[Point(-98, 38), Point(-149.9, 61.2), Point(173.2, 52.9),
                  Point(-157.86, 21.3), Point(-66.1, 18.45),
                  Point(-64.93, 18.34), Point(144.8, 13.45),
                  Point(-170.7, -14.28)],
        crs='EPSG:4326')


def test_shift_states_moves_insets_and_drops_pacific():
    places = _places()
    places.attrs = {'level': 'place'}
    shifted = shift_states(places)
    assert shifted.crs == EQUAL_AREA
    assert shifted.attrs == {'level': 'place'}
    assert shifted['NAME'].tolist()[-2:] == ['San Juan', 'St. Thomas']
    by_name = dict(zip(shifted['NAME'], shifted.geometry, strict=True))
    # The contiguous states are where the projection puts them.
    kansas = places.to_crs(EQUAL_AREA).geometry.iloc[0]
    assert by_name['Kansas'].equals(kansas)
    # The insets are below the contiguous states (south of Key West,
    # y = 278 km), Alaska and Hawaii in the west and Puerto Rico in the
    # east.
    for name in ('Anchorage', 'Attu', 'Honolulu', 'San Juan', 'St. Thomas'):
        assert by_name[name].y < 800_000, name
    assert by_name['Anchorage'].x < by_name['Honolulu'].x < 0
    assert by_name['San Juan'].x > 1_500_000
    # Across the antimeridian, Attu goes with the rest of Alaska.
    assert by_name['Attu'].x < by_name['Anchorage'].x


def test_shift_states_is_independent_of_other_features():
    alone = shift_states(_places().iloc[[1]]).geometry.iloc[0]
    together = shift_states(_places()).geometry.iloc[1]
    assert alone.equals(together)


def test_shift_states_options():
    places = _places()
    kept = shift_states(places, keep_pacific=True)
    assert len(kept) == len(places)
    big = shift_states(places, alaska_scale=1).geometry
    small = shift_states(places).geometry
    # Anchorage moves further from the anchor at full scale.
    assert big.iloc[1].distance(big.iloc[2]) > small.iloc[1].distance(
        small.iloc[2])


def test_shift_states_needs_a_crs():
    with pytest.raises(ValueError, match='no CRS'):
        shift_states(gpd.GeoDataFrame(geometry=[Point(0, 0)]))


# ---------------------------------------------------------------------------
# erase_water
# ---------------------------------------------------------------------------

def test_erase_water(client, server):
    counties = with_geometry(client, _counties('44009', '44007'))
    dry = erase_water(client, counties)
    assert dry.attrs == counties.attrs
    assert dry.crs == counties.crs
    # Half of Washington County was the bay; Providence County is dry.
    assert dry.geometry.iloc[0].area == pytest.approx(
        counties.geometry.iloc[0].area / 2)
    assert dry.geometry.iloc[1].equals(counties.geometry.iloc[1])
    (query,) = [p for path, p in server.queries if path == f'{HYDRO}/1']
    assert query['where'] == '(AREAWATER >= 1000000.0)'
    assert query['maxAllowableOffset'] == '0.0001'


@pytest.mark.parametrize('simplify, offset', [(0, None), (0.01, '0.01')])
def test_erase_water_simplify(client, server, simplify, offset):
    erase_water(client, with_geometry(client, _counties('44007')),
                simplify=simplify)
    (query,) = [p for path, p in server.queries if path == f'{HYDRO}/1']
    assert query.get('maxAllowableOffset') == offset


def test_erase_water_min_area(client):
    counties = with_geometry(client, _counties('44007'))
    dry = erase_water(client, counties, min_area=0)
    # The pond is now removed too.
    assert dry.geometry.iloc[0].area < counties.geometry.iloc[0].area


def test_erase_water_keeps_crs_and_handles_no_water(client):
    counties = with_geometry(client, _counties('25001')).to_crs(EQUAL_AREA)
    dry = erase_water(client, counties)
    assert dry.crs == EQUAL_AREA
    assert dry.geometry.iloc[0].equals(counties.geometry.iloc[0])


def test_erase_water_invalid(client):
    with pytest.raises(ValueError, match='no CRS'):
        erase_water(client, gpd.GeoDataFrame(geometry=[Point(0, 0)]))
    counties = with_geometry(client, _counties('44007'))
    with pytest.raises(ValueError, match='min_area'):
        erase_water(client, counties, min_area=-1)


@pytest.mark.asyncio
async def test_aerase_water_matches_sync(client, aclient):
    counties = with_geometry(client, _counties('44009', '44007'))
    expected = erase_water(client, counties)
    got = await aerase_water(aclient, counties)
    assert all(shapely.equals(got.geometry.values, expected.geometry.values))


# ---------------------------------------------------------------------------
# plot_map
# ---------------------------------------------------------------------------

def test_plot_map(client):
    counties = with_geometry(client, _counties('44009', '44007', '25001'))
    counties.attrs['labels'] = {'B01003_001E': 'Estimate!!Total'}
    ax = plot_map(counties, 'B01003_001E', title='Population',
                  outline='state')
    assert ax.get_title() == 'Population'
    assert not ax.axison
    colorbar = ax.figure.axes[-1]
    assert colorbar.get_ylabel() == 'Total'


def test_plot_map_scheme_and_missing(client):
    counties = with_geometry(client, _counties('44009', '44007', '25001'))
    counties['B01003_001E'] = [None, 1000, 3000]
    ax = plot_map(counties, 'B01003_001E', scheme='quantiles', k=2,
                  label='People')
    legend = ax.get_legend()
    assert legend.get_title().get_text() == 'People'
    texts = [t.get_text() for t in legend.get_texts()]
    assert 'No data' in texts
    # Whole numbers, without decimals.
    assert texts[:2] == ['1,000, 2,000', '2,000, 3,000']


def test_plot_map_scheme_fractions(client):
    counties = with_geometry(client, _counties('44009', '44007', '25001'))
    counties['B01003_001E'] = [0.25, 0.5, 0.75]
    legend = plot_map(counties, 'B01003_001E', scheme='quantiles',
                      k=2).get_legend()
    assert legend.get_texts()[0].get_text() == '0.25, 0.50'


def test_plot_map_shapes_and_given_axes(client):
    counties = with_geometry(client, _counties('44007'))
    _, ax = plt.subplots()
    assert plot_map(counties, ax=ax, crs=None, outline=counties) is ax


def test_plot_map_invalid(client):
    counties = with_geometry(client, _counties('44007'))
    with pytest.raises(ValueError, match="No column 'X'"):
        plot_map(counties, 'X')
    with pytest.raises(ValueError, match='outline must be'):
        plot_map(counties, outline='tract')
    with pytest.raises(ValueError, match="Can't outline counties"):
        plot_map(counties, outline='county')


def test_plot_map_without_matplotlib(client, monkeypatch):
    counties = with_geometry(client, _counties('44007'))
    monkeypatch.setitem(sys.modules, 'matplotlib.pyplot', None)
    with pytest.raises(ImportError, match=r'uscensus\[maps\]'):
        plot_map(counties)


@pytest.mark.network
def test_maps_live():
    client = make_client()
    data = _counties('44005', '44007', '44009')
    counties = with_geometry(client, data)
    assert counties.geometry.notna().all()
    dry = erase_water(client, counties)
    # Narragansett Bay: Newport (005) and Washington (009) Counties are
    # a third or more water.
    area = counties.to_crs(EQUAL_AREA).area
    dry_area = dry.to_crs(EQUAL_AREA).area
    assert (dry_area <= area * 1.001).all()
    assert dry_area['row0'] < area['row0'] * 0.75
    assert len(shift_states(dry)) == 3
    # The 2021 ACS uses the 2010 census's urban areas (here Santa Fe).
    urban = with_geometry(client, pd.DataFrame({'GEOID': ['79363']}),
                          level='urban area', vintage=2021)
    assert urban.geometry.iloc[0].contains(Point(-105.94, 35.69))
    # A reservation in three states, with its trust land: its area is
    # the Gazetteer's for the two together.
    navajo = with_geometry(client, pd.DataFrame({'GEOID': ['2430']}),
                           level=AIANNH, vintage=2023)
    gazetteer = get_gazetteer(client, AIANNH, 2023)
    listed = gazetteer[gazetteer.GEOID.str.startswith('2430')]
    total = pd.to_numeric(listed.ALAND).sum() + pd.to_numeric(listed.AWATER).sum()
    assert navajo.to_crs(EQUAL_AREA).area.iloc[0] == pytest.approx(total, rel=0.01)
