import asyncio

"""Tests for uscensus.geo.tigerweb against a fake TIGERweb server."""
import json
from urllib.parse import parse_qs

import geopandas as gpd
import httpx
import pandas as pd
import pytest
from shapely.geometry import Point, box

from uscensus.geo import tigerweb
from uscensus.geo.tigerweb import (
    Layer,
    TigerWebError,
    afind_layer,
    aget_boundaries,
    alist_layers,
    find_layer,
    geoid,
    get_boundaries,
    list_layers,
    query_features,
)
from uscensus.util.webcache import make_client

ROOT = '/arcgis/rest/services'
ACS2023 = f'{ROOT}/TIGERweb/tigerWMS_ACS2023/MapServer'


def _tract(i):
    """A fake tract feature: a unit square at x=i."""
    state, county = ('36', '061') if i % 2 else ('44', '007')
    return {'type': 'Feature',
            'geometry': box(i, 0, i + 1, 1).__geo_interface__,
            'properties': {'GEOID': f'{state}{county}{i:06d}',
                           'NAME': f'Census Tract {i}', 'STATE': state,
                           'COUNTY': county, 'OBJECTID': i}}


class FakeTigerWeb:
    """Serves the directory, services, layers and a paged tracts query.
    Pages over `fail_above` features, or at the (offset, size) pairs in
    `fail_at`, get an empty response, as large responses do from the
    real server.  Without `counts`, count requests get no count.
    """

    def __init__(self, n_tracts=25, fail_above=None, fail_at=(),
                 counts=True):
        self.tracts = [_tract(i) for i in range(n_tracts)]
        self.fail_above = fail_above
        self.fail_at = set(fail_at)
        self.counts = counts
        self.queries = []
        self.urls = []

    def documents(self):
        layer_meta = {
            'name': 'Census Tracts', 'maxRecordCount': 100000,
            'objectIdField': 'OBJECTID',
            'fields': [{'name': n, 'type': 'esriFieldTypeString'}
                       for n in ('GEOID', 'NAME', 'STATE', 'COUNTY')] +
                      [{'name': 'STGEOMETRY', 'type': 'esriFieldTypeGeometry'},
                       {'name': 'OBJECTID', 'type': 'esriFieldTypeOID'}]}
        return {
            ROOT: {'folders': ['Generalized_ACS2023', 'TIGERweb'],
                   'services': []},
            f'{ROOT}/TIGERweb': {'services': [
                {'name': 'TIGERweb/tigerWMS_ACS2023', 'type': 'MapServer'},
                {'name': 'TIGERweb/tigerWMS_Census2020', 'type': 'MapServer'},
                {'name': 'TIGERweb/tigerWMS_Current', 'type': 'MapServer'}]},
            ACS2023: {'layers': [
                {'id': 8, 'name': 'Census Tracts'},
                {'id': 9, 'name': 'Census Tracts Labels'},
                {'id': 54, 'name': '118th Congressional Districts'},
                {'id': 55, 'name': '116th Congressional Districts'},
                {'id': 80, 'name': 'States'},
                {'id': 99, 'name': 'Boundaries', 'subLayerIds': [8, 80]}]},
            f'{ACS2023}/8': layer_meta,
            f'{ACS2023}/80': {**layer_meta, 'name': 'States', 'fields': [
                {'name': 'GEOID', 'type': 'esriFieldTypeString'}]},
            f'{ROOT}/Generalized_ACS2023': {'services': [
                {'name': 'Generalized_ACS2023/State_County',
                 'type': 'MapServer'}]},
            f'{ROOT}/Generalized_ACS2023/State_County/MapServer': {'layers': [
                {'id': 4, 'name': 'States 20M'},
                {'id': 12, 'name': 'Counties 5M'},
                {'id': 13, 'name': 'Counties 20M'}]},
        }

    def query(self, params):
        self.queries.append(params)
        if 'BAD' in params['where']:
            return {'error': {'code': 400, 'message': 'Invalid query',
                              'details': ['bad where']}}
        if params.get('returnCountOnly') == 'true':
            return ({'count': len(self.matches(params))} if self.counts
                    else {})
        size = int(params['resultRecordCount'])
        start = int(params['resultOffset'])
        if (self.fail_above and size > self.fail_above
                or (start, size) in self.fail_at):
            return None
        matches = self.matches(params)
        page = matches[start:start + size]
        fields = params['outFields'].split(',')
        features = [{**t, 'properties': {k: v for k, v in t['properties'].items()
                                         if fields == ['*'] or k in fields},
                     'geometry': t['geometry']
                     if params['returnGeometry'] == 'true' else None}
                    for t in page]
        doc = {'type': 'FeatureCollection', 'features': features}
        if start + size < len(matches):
            doc['properties'] = {'exceededTransferLimit': True}
        return doc

    def matches(self, params):
        matches = self.tracts
        where = params['where']
        if "STATE='36'" in where:
            matches = [t for t in matches if t['properties']['STATE'] == '36']
        if "COUNTY='061'" in where:
            matches = [t for t in matches if t['properties']['COUNTY'] == '061']
        if 'geometry' in params:
            x = float(params['geometry'].split(',')[0])
            matches = [t for t in matches
                       if t['properties']['OBJECTID'] == int(x)]
        return matches

    def __call__(self, request):
        self.urls.append(request.url)
        path = request.url.path
        params = {k: v[0] for k, v in parse_qs(request.url.query.decode()).items()}
        if path == f'{ACS2023}/8/query':
            doc = self.query(params)
        else:
            doc = self.documents().get(path)
            if doc is None:
                return httpx.Response(404, text='not found')
        if doc is None:
            return httpx.Response(200, content=b'')
        return httpx.Response(200, json=doc)


@pytest.fixture
def server():
    return FakeTigerWeb()


class SyncTransport(httpx.BaseTransport):
    # Not httpx.MockTransport: the caching client takes a transport
    # that is also an AsyncBaseTransport to be async.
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
def client(server):
    return make_client(key='KEY', sync=True,
                       transport=SyncTransport(server))


@pytest.fixture
def aclient(server):
    return make_client(sync=False,
                       transport=AsyncTransport(server))


TRACTS = Layer('TIGERweb/tigerWMS_ACS2023', 8, 'Census Tracts')


def test_layer_url():
    assert TRACTS.url == (
        'https://tigerweb.geo.census.gov/arcgis/rest/services/'
        'TIGERweb/tigerWMS_ACS2023/MapServer/8')


def test_list_layers_skips_labels_and_groups(client):
    names = [layer.name for layer in list_layers(client, 2023)]
    assert names == ['Census Tracts', '118th Congressional Districts',
                     '116th Congressional Districts', 'States']
    labelled = [layer.name for layer in list_layers(client, 2023, labels=True)]
    assert 'Census Tracts Labels' in labelled


def test_list_layers_unknown_vintage(client):
    with pytest.raises(ValueError, match=r"No TIGERweb service for 2011; "
                       r"vintages: \['2020', '2023'\]"):
        list_layers(client, 2011)


@pytest.mark.parametrize(('vintage', 'service'), [
    ('current', 'TIGERweb/tigerWMS_Current'),
    (2010, 'TIGERweb/tigerWMS_Census2010'),
    (2020, 'TIGERweb/tigerWMS_Census2020'),
    ('2023', 'TIGERweb/tigerWMS_ACS2023'),
])
def test_service_for_vintage(vintage, service):
    assert tigerweb._service_folder(vintage, False) == ('TIGERweb', service)


def test_generalized_service_folder():
    assert tigerweb._service_folder(2020, True)[0] == 'Generalized_TAB2020'
    assert tigerweb._service_folder(2023, True)[0] == 'Generalized_ACS2023'
    with pytest.raises(ValueError, match='require a vintage'):
        tigerweb._service_folder('current', True)


def test_find_layer(client):
    assert find_layer(client, 'census tracts', 2023) == TRACTS
    # Exact match is preferred to a partial one.
    assert find_layer(client, 'States', 2023).id == 80


def test_find_layer_ambiguous_and_missing(client):
    with pytest.raises(ValueError, match='ambiguous.*116th.*118th'):
        find_layer(client, 'Congressional Districts', 2023)
    assert find_layer(client, '118th Congressional', 2023).id == 54
    with pytest.raises(ValueError, match="No layer 'Places'"):
        find_layer(client, 'Places', 2023)


def test_find_generalized_layer(client):
    layer = find_layer(client, 'Counties', 2023, generalized=True,
                       resolution='20m')
    assert layer == Layer('Generalized_ACS2023/State_County', 13,
                          'Counties 20M')
    with pytest.raises(ValueError, match='Invalid resolution'):
        find_layer(client, 'Counties', 2023, generalized=True,
                   resolution='1M')
    with pytest.raises(ValueError, match='No generalized boundaries for 2019'):
        find_layer(client, 'Counties', 2019, generalized=True)


def _pages(server):
    return [q for q in server.queries if 'returnCountOnly' not in q]


def test_query_features_pages(client, server):
    gdf = query_features(client, TRACTS, page_size=10)
    assert len(gdf) == 25
    assert gdf.crs == 'EPSG:4326'
    assert gdf.GEOID.is_unique
    assert list(gdf.columns)[-1] == 'geometry'
    # The first page, then a count, then the rest at once (in any order).
    offsets = [q.get('resultOffset', 'count') for q in server.queries]
    assert offsets[:2] == ['0', 'count']
    assert sorted(offsets[2:]) == ['10', '20']
    assert all(q['orderByFields'] == 'OBJECTID' and q['outSR'] == '4326'
               and q['f'] == 'geojson' for q in _pages(server))


def test_concurrent_pages_keep_their_order(client, server):
    server.tracts = [_tract(i) for i in range(95)]
    gdf = query_features(client, TRACTS, page_size=10)
    assert gdf['GEOID'].tolist() == [t['properties']['GEOID']
                                     for t in server.tracts]


def test_one_page_needs_no_count(client, server):
    assert len(query_features(client, TRACTS, page_size=30)) == 25
    assert len(server.queries) == 1


def test_pages_without_a_count(client, server):
    server.counts = False
    gdf = query_features(client, TRACTS, page_size=10)
    assert len(gdf) == 25
    assert [q['resultOffset'] for q in _pages(server)] == ['0', '10', '20']


def test_concurrent_page_retried_smaller(client, server):
    # The first page is fine, but the page at offset 20 is too large.
    server.tracts = [_tract(i) for i in range(45)]
    server.fail_at = {(20, 20)}
    gdf = query_features(client, TRACTS, page_size=20)
    assert gdf['GEOID'].tolist() == [t['properties']['GEOID']
                                     for t in server.tracts]
    pages = [(q['resultOffset'], q['resultRecordCount'])
             for q in _pages(server)]
    assert pages[0] == ('0', '20')
    assert sorted(pages[1:3]) == [('20', '20'), ('40', '20')]
    assert pages[3:] == [('20', '10'), ('30', '10')]


def test_query_features_by_name(client):
    gdf = query_features(client, 'Census Tracts', vintage=2023)
    assert len(gdf) == 25


def test_query_features_retries_smaller_pages(client, server):
    server.fail_above = 12
    gdf = query_features(client, TRACTS, page_size=40)
    assert len(gdf) == 25
    sizes = [q['resultRecordCount'] for q in server.queries]
    assert sizes == ['40', '20', '10', '10', '10']
    assert [q['resultOffset'] for q in server.queries[2:]] == ['0', '10', '20']


REJECTED = ('<html><head><title>Request Rejected</title></head><body>The '
            'requested URL was rejected.</body></html>')


def _rejecting(server, reject):
    """Answers from `server`, but with TIGERweb's page for an answer too
    large for it where `reject(params)`."""
    def handler(request):
        params = dict(request.url.params)
        if reject(params):
            server.queries.append(params)
            return httpx.Response(200, html=REJECTED)
        return server(request)
    return httpx.MockTransport(handler)


def _too_many(params):
    return int(params.get('resultRecordCount', 0)) > 12


def test_rejected_pages_are_retried_smaller(server):
    # At once, without repeating the same request.
    client = httpx.Client(transport=_rejecting(server, _too_many))
    assert len(query_features(client, TRACTS, page_size=40)) == 25
    assert [q['resultRecordCount'] for q in _pages(server)] == [
        '40', '20', '10', '10', '10']


@pytest.mark.asyncio
async def test_rejected_pages_are_retried_smaller_async(server):
    async with httpx.AsyncClient(
            transport=_rejecting(server, _too_many)) as client:
        gdf = await tigerweb.aquery_features(client, TRACTS, page_size=40)
    assert len(gdf) == 25


def test_other_rejected_requests_raise(server):
    client = httpx.Client(transport=_rejecting(
        server, lambda params: 'resultRecordCount' not in params))
    with pytest.raises(TigerWebError, match='web page instead of data'):
        query_features(client, TRACTS)


def test_query_features_gives_up(client, server, monkeypatch):
    server.fail_above = 1
    monkeypatch.setattr(tigerweb, 'MIN_PAGE_SIZE', 4)
    with pytest.raises(TigerWebError, match='even 4 features'):
        query_features(client, TRACTS, page_size=16)


def test_query_features_filters(client, server):
    gdf = query_features(client, TRACTS, state='NY', county='061',
                         where='AREALAND > 0')
    assert set(gdf.STATE) == {'36'} and set(gdf.COUNTY) == {'061'}
    assert server.queries[-1]['where'] == (
        "STATE='36' AND COUNTY='061' AND (AREALAND > 0)")


def test_query_features_point_and_bbox(client, server):
    gdf = query_features(client, TRACTS, point=(3.5, 0.5))
    assert gdf.NAME.tolist() == ['Census Tract 3']
    q = server.queries[-1]
    assert (q['geometry'], q['geometryType'], q['inSR']) == (
        '3.5,0.5', 'esriGeometryPoint', '4326')
    query_features(client, TRACTS, bbox=(1, 0, 2, 1))
    assert server.queries[-1]['geometryType'] == 'esriGeometryEnvelope'
    with pytest.raises(ValueError, match='not both'):
        query_features(client, TRACTS, point=(0, 0), bbox=(0, 0, 1, 1))
    with pytest.raises(ValueError, match='xmin, ymin'):
        query_features(client, TRACTS, bbox=(2, 0, 1, 1))


def test_query_features_attributes_only(client, server):
    gdf = query_features(client, TRACTS, fields=['GEOID'], geometry=False,
                         simplify=0.01)
    assert list(gdf.columns) == ['GEOID', 'geometry']
    assert gdf.geometry.isna().all()
    q = server.queries[-1]
    assert q['returnGeometry'] == 'false'
    assert q['maxAllowableOffset'] == '0.01'
    # Without geometry, pages are as large as the server allows.
    assert q['resultRecordCount'] == '100000'


def test_query_features_simplify_zero_is_full_resolution(client, server):
    query_features(client, TRACTS, simplify=0)
    assert 'maxAllowableOffset' not in server.queries[-1]


def test_query_features_validation(client):
    with pytest.raises(ValueError, match="Unknown fields.*'POP'"):
        query_features(client, TRACTS, fields=['GEOID', 'POP'])
    with pytest.raises(ValueError, match='Invalid state'):
        query_features(client, TRACTS, state='New York')
    with pytest.raises(ValueError, match='county requires state'):
        query_features(client, TRACTS, county='061')
    with pytest.raises(ValueError, match='Invalid county'):
        query_features(client, TRACTS, state='36', county="1' OR 1=1")
    states = Layer('TIGERweb/tigerWMS_ACS2023', 80, 'States')
    with pytest.raises(ValueError, match='no STATE field'):
        query_features(client, states, state='36')


def test_query_features_empty_result(client):
    gdf = query_features(client, TRACTS, point=(1000, 0), fields=['GEOID', 'NAME'])
    assert gdf.empty
    assert list(gdf.columns) == ['GEOID', 'NAME', 'geometry']
    assert gdf.crs == 'EPSG:4326'


def test_arcgis_error_reported(client):
    with pytest.raises(TigerWebError, match=r'400: Invalid query \(bad where\)'):
        query_features(client, TRACTS, where='BAD')


def test_api_key_not_sent(client, server):
    query_features(client, TRACTS)
    assert all('key' not in url.params for url in server.urls)


def test_get_boundaries(client):
    gdf = get_boundaries(client, 'Census Tracts', vintage=2023, state='36')
    assert gdf.index.name == 'GEOID'
    assert list(gdf.columns) == ['NAME', 'geometry']
    assert all(i.startswith('36') for i in gdf.index)


@pytest.mark.asyncio
async def test_async(aclient, server):
    assert await afind_layer(aclient, 'Census Tracts', 2023) == TRACTS
    gdf = await aget_boundaries(aclient, TRACTS, state='36', county='061')
    assert len(gdf) == 12
    gdf = await tigerweb.aquery_features(aclient, TRACTS, page_size=10)
    assert len(gdf) == 25


def test_geoid_from_geo_id_and_ucgid():
    data = pd.DataFrame({'GEO_ID': ['1400000US36061007600', '0400000US44']})
    assert geoid(data).tolist() == ['36061007600', '44']
    data = pd.DataFrame({'ucgid': ['0500000US44007']})
    assert geoid(data).tolist() == ['44007']
    assert geoid(data).name == 'GEOID'


def test_geoid_from_columns():
    data = pd.DataFrame({'B19013_001E': [1, 2], 'state': ['36', '36'],
                         'county': ['061', '047'], 'tract': ['007600', '000100']})
    with pytest.raises(ValueError, match='pass columns'):
        geoid(data)
    data.attrs['geography'] = ['state', 'county', 'tract']
    assert geoid(data).tolist() == ['36061007600', '36047000100']
    assert geoid(data, ['state', 'county']).tolist() == ['36061', '36047']
    with pytest.raises(ValueError, match=r"missing from df: \['place'\]"):
        geoid(data, ['state', 'place'])


def test_geoid_from_a_geoid_column():
    # As apply_crosswalk returns without a level: recorded geography
    # columns still come first.
    data = pd.DataFrame({'GEOID': ['44007', '44009'], 'state': ['44', '44'],
                         'county': ['001', '003']})
    assert geoid(data).tolist() == ['44007', '44009']
    data.attrs['geography'] = ['state', 'county']
    assert geoid(data).tolist() == ['44001', '44003']


def test_geoid_from_the_index():
    # As in a tabulation by geography.
    index = pd.MultiIndex.from_tuples([('44', '00101'), ('44', '00102')],
                                      names=['state', 'puma'])
    data = pd.DataFrame({'estimate': [1, 2]}, index=index)
    data.attrs['geography'] = ['state', 'puma']
    ids = geoid(data)
    assert ids.tolist() == ['4400101', '4400102']
    assert ids.index.equals(index)
    assert geoid(data.reset_index()).tolist() == ids.tolist()
    named = pd.DataFrame({'x': [1]}, index=pd.Index(['44007'], name='GEOID'))
    assert geoid(named).tolist() == ['44007']


def test_join_data_to_boundaries(client):
    boundaries = get_boundaries(client, TRACTS, state='36')
    data = pd.DataFrame({'value': [1.0, 2.0], 'state': ['36', '36'],
                         'county': ['061', '061'], 'tract': ['000001', '000003']})
    data.attrs['geography'] = ['state', 'county', 'tract']
    joined = boundaries.join(data.set_index(geoid(data)), how='inner')
    assert joined.value.tolist() == [1.0, 2.0]
    assert joined.geometry.iloc[0].contains(Point(1.5, 0.5))


def test_response_parsing():
    request = httpx.Request('GET', 'https://tigerweb.invalid/x')
    assert tigerweb._parse(httpx.Response(200, content=b' ', request=request)) is None
    with pytest.raises(TigerWebError, match='Invalid JSON'):
        tigerweb._parse(httpx.Response(200, content=b'<html>', request=request))
    doc = {'features': []}
    assert tigerweb._parse(httpx.Response(
        200, content=json.dumps(doc).encode(), request=request)) == doc


def test_empty_response_reported():
    with pytest.raises(TigerWebError, match='Empty response from TIGERweb '
                       'for the directory'):
        tigerweb._required(None, 'the directory')


def test_boundaries_need_geoid():
    gdf = gpd.GeoDataFrame({'NAME': ['A']}, geometry=[Point(0, 0)])
    with pytest.raises(TigerWebError, match='Census Tracts has no GEOID'):
        tigerweb._index_by_geoid(gdf, 'Census Tracts')


def test_geoid_ignores_columns_without_us():
    data = pd.DataFrame({'GEO_ID': ['36', '44'], 'state': ['36', '44']})
    data.attrs['geography'] = ['state']
    assert geoid(data).tolist() == ['36', '44']


# ---------------------------------------------------------------------------
# Layers of other ArcGIS servers
# ---------------------------------------------------------------------------

CITY = 'https://gis.city.invalid/arcgis/rest/services/Areas/FeatureServer/0'


class FakeCityServer:
    """A layer of three areas, served two at a time."""

    def __init__(self, count=3, cap=None, **meta):
        # Features there are; the most in any page after the first.
        self.count = count
        self.cap = cap
        self.meta = {'maxRecordCount': 2, 'objectIdField': 'FID',
                     'supportedQueryFormats': 'JSON, geoJSON, PBF',
                     'advancedQueryCapabilities': {'supportsPagination': True},
                     'fields': [{'name': 'CODE', 'type': 'esriFieldTypeString'}],
                     **meta}
        self.empty = False

    def __call__(self, request):
        assert request.url.host == 'gis.city.invalid'
        params = request.url.params
        if not request.url.path.endswith('/query'):
            return httpx.Response(200, json=self.meta)
        if self.empty:
            return httpx.Response(200, content=b'')
        if 'BAD' in params['where']:
            return httpx.Response(200, json={'error': {
                'code': 400, 'message': 'Invalid query'}})
        assert params['orderByFields'] == 'FID'
        if params.get('returnCountOnly') == 'true':
            return httpx.Response(200, json={'count': self.count})
        start = int(params['resultOffset'])
        size = int(params['resultRecordCount'])
        if start and self.cap is not None:
            size = min(size, self.cap)
        end = start + size
        return httpx.Response(200, json={
            'type': 'FeatureCollection',
            'properties': {'exceededTransferLimit': end < self.count},
            'features': [{**_tract(i), 'properties': {'CODE': f'A{i}'}}
                         for i in range(self.count)][start:end]})


def _city_client(server):
    return make_client(transport=SyncTransport(server), sync=True)


@pytest.mark.parametrize('url', [CITY, CITY + '/', ' ' + CITY,
                                 CITY.replace('https', 'HTTPS')])
def test_query_features_by_url(url):
    areas = query_features(_city_client(FakeCityServer()), url)
    assert areas.CODE.tolist() == ['A0', 'A1', 'A2']
    assert areas.crs == 'EPSG:4326'


@pytest.mark.asyncio
async def test_aquery_features_by_url():
    client = make_client(transport=AsyncTransport(FakeCityServer()), sync=False)
    areas = await tigerweb.aquery_features(client, CITY, fields=['CODE'])
    assert areas.CODE.tolist() == ['A0', 'A1', 'A2']


@pytest.mark.parametrize('url', [
    CITY + '/query?where=1=1&f=pgeojson', CITY.removesuffix('/0'),
    'https://city.invalid/areas.zip'])
def test_not_a_layer_url(url):
    with pytest.raises(ValueError, match='Not the URL of a layer'):
        query_features(_city_client(FakeCityServer()), url)


def test_url_refuses_tigerweb_arguments():
    client = _city_client(FakeCityServer())
    with pytest.raises(ValueError, match='^vintage, state: not allowed with the URL'):
        query_features(client, CITY, vintage=2020, state='36')
    with pytest.raises(ValueError, match='^generalized, resolution, county: '):
        query_features(client, CITY, generalized=True, resolution='5M',
                       county='061')


@pytest.mark.parametrize(('meta', 'match'), [
    ({'supportedQueryFormats': 'JSON, AMF'}, 'only JSON, AMF'),
    ({'advancedQueryCapabilities': {'supportsPagination': False}},
     'reading features in pages')])
def test_unusable_layers(meta, match):
    with pytest.raises(TigerWebError, match=match):
        query_features(_city_client(FakeCityServer(**meta)), CITY)


def test_layer_without_capabilities():
    # Servers that do not say what they support are tried.
    server = FakeCityServer(supportedQueryFormats=None,
                            advancedQueryCapabilities=None)
    assert len(query_features(_city_client(server), CITY)) == 3


def test_object_id_field_by_type():
    # As map services give it.
    server = FakeCityServer(objectIdField=None, fields=[
        {'name': 'CODE', 'type': 'esriFieldTypeString'},
        {'name': 'FID', 'type': 'esriFieldTypeOID'}])
    assert len(query_features(_city_client(server), CITY)) == 3


def test_short_pages_are_completed():
    areas = query_features(_city_client(
        FakeCityServer(count=10, cap=3, maxRecordCount=4)), CITY)
    assert areas.CODE.tolist() == [f'A{i}' for i in range(10)]


def test_missing_features_are_an_error():
    with pytest.raises(TigerWebError, match='^gis.city.invalid returned only '
                       '4 of the 10 features'):
        query_features(_city_client(
            FakeCityServer(count=10, cap=0, maxRecordCount=4)), CITY)


@pytest.mark.parametrize(('details', 'message'), [
    (None, 'Unable$'), ('Bad field', r'Unable \(Bad field\)$'),
    (['Bad', '', 'field'], r'Unable \(Bad; field\)$')])
def test_error_details(details, message):
    response = httpx.Response(200, request=httpx.Request('GET', CITY), json={
        'error': {'code': 400, 'message': 'Unable', 'details': details}})
    with pytest.raises(TigerWebError, match=message):
        tigerweb._parse(response)


def test_errors_name_the_server():
    server = FakeCityServer()
    with pytest.raises(TigerWebError, match='^gis.city.invalid error 400: '):
        query_features(_city_client(server), CITY, where='BAD')
    server.empty = True
    with pytest.raises(TigerWebError, match='^gis.city.invalid returned no'):
        query_features(_city_client(server), CITY)


def _maintenance(request):
    return httpx.Response(200, html='<html>Down for maintenance</html>')


@pytest.mark.asyncio
async def test_web_page_in_place_of_data(monkeypatch):
    async def no_sleep(seconds):
        pass
    monkeypatch.setattr('time.sleep', lambda seconds: None)
    monkeypatch.setattr('asyncio.sleep', no_sleep)
    with pytest.raises(TigerWebError, match='Down for maintenance'):
        list_layers(make_client(transport=httpx.MockTransport(_maintenance)))
    async with make_client(transport=httpx.MockTransport(_maintenance),
                           sync=False) as client:
        with pytest.raises(TigerWebError, match='Down for maintenance'):
            await alist_layers(client)


@pytest.mark.asyncio
async def test_limit_holds_across_calls():
    now = peak = 0

    async def respond(request):
        nonlocal now, peak
        now += 1
        peak = max(peak, now)
        await asyncio.sleep(0.001)
        now -= 1
        return httpx.Response(200, json={'services': [], 'folders': []})

    async with make_client(transport=httpx.MockTransport(respond),
                           sync=False) as client:
        await asyncio.gather(*(alist_layers(client) for _ in range(20)),
                             return_exceptions=True)
    assert peak == tigerweb.MAX_CONCURRENT_PAGES


@pytest.mark.network
def test_live_city_layer():
    """New York City's tracts, each with its neighborhood."""
    tracts = query_features(
        make_client(), 'https://services5.arcgis.com/GfwWNkhOj9bNBqoJ/arcgis/'
        'rest/services/NYC_Census_Tracts_for_2020_US_Census_Water_Included/'
        'FeatureServer/0', fields=('GEOID', 'NTA2020'), geometry=False)
    assert len(tracts) == 2327  # more than one page
    assert tracts.GEOID.is_unique
    assert tracts.NTA2020.nunique() == 262
