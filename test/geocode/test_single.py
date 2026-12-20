import httpx
import numpy as np
import pandas as pd
import pytest

from uscensus.geocode.single import (
    GEOCODER_URL,
    ageocode_address,
    ageocode_point,
    geocode_address,
    geocode_point,
)
from uscensus.util.datastores import AsyncNopDataStore, SyncNopDataStore
from uscensus.util.webcache import make_client
from uscensus.util.errors import CensusHTTPError

# ---------------------------------------------------------------------------
# A fake geocoder, answering like the real one (trimmed)
# ---------------------------------------------------------------------------

TRACT = {'GEOID': '11001980000', 'NAME': 'Census Tract 9800',
         'STATE': '11', 'COUNTY': '001', 'TRACT': '980000',
         'AREALAND': 6514231}
COUNTY = {'GEOID': '11001', 'NAME': 'District of Columbia', 'STATE': '11',
          'COUNTY': '001'}
GEOGRAPHIES = {'Census Tracts': [TRACT], 'Counties': [COUNTY]}
MATCH = {
    'matchedAddress': '101 INDEPENDENCE AVE SE, WASHINGTON, DC, 20557',
    'coordinates': {'x': -77.005822174096, 'y': 38.887555713721},
    'tigerLine': {'side': 'R', 'tigerLineId': '76229891'},
    'addressComponents': {'zip': '20557'},
    'geographies': GEOGRAPHIES,
}


class FakeGeocoder:
    def __init__(self) -> None:
        self.requests: list[httpx.URL] = []

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        url = request.url
        self.requests.append(url)
        params = url.params
        assert params['format'] == 'json'
        if url.path.endswith('/coordinates'):
            if params['x'] == '0.0':
                return httpx.Response(400, json={
                    'errors': ['X coordinate must be a number'],
                    'status': '400'})
            # A point at sea is in no geography.
            geographies = {} if params['y'] == '30.0' else GEOGRAPHIES
            return httpx.Response(200, json={'result': {
                'input': {}, 'geographies': geographies}})
        address = params.get('address') or params.get('street')
        matches = {'101 Independence Ave SE': [MATCH],
                   'two': [MATCH, {**MATCH, 'geographies': {}}]}
        return httpx.Response(200, json={'result': {
            'input': {}, 'addressMatches': matches.get(address, [])}})

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        return self.handle_request(request)


class FakeGeocoderSync(FakeGeocoder, httpx.BaseTransport):
    pass


class FakeGeocoderAsync(FakeGeocoder, httpx.AsyncBaseTransport):
    pass


@pytest.fixture
def server() -> FakeGeocoderSync:
    return FakeGeocoderSync()


@pytest.fixture
def client(server) -> httpx.Client:
    return make_client(cache=SyncNopDataStore(), transport=server, sync=True)


@pytest.fixture
def aclient() -> httpx.AsyncClient:
    return make_client(cache=AsyncNopDataStore(), transport=FakeGeocoderAsync(),
                       sync=False)


# ---------------------------------------------------------------------------
# Points
# ---------------------------------------------------------------------------

def test_geocode_point(client, server):
    found = geocode_point(client, -77.0365, 38.8977,
                          vintage='Census2020_Current',
                          layers=['Census Tracts', 10])
    assert found[['LAYER', 'GEOID', 'NAME']].values.tolist() == [
        ['Census Tracts', '11001980000', 'Census Tract 9800'],
        ['Counties', '11001', 'District of Columbia']]
    assert list(found.columns[:3]) == ['LAYER', 'GEOID', 'NAME']
    # Attributes a layer lacks are missing.
    assert pd.isna(found.set_index('LAYER').loc['Counties', 'TRACT'])
    params = server.requests[0].params
    assert str(server.requests[0]).startswith(GEOCODER_URL + 'coordinates')
    assert (params['x'], params['y']) == ('-77.0365', '38.8977')
    assert params['vintage'] == 'Census2020_Current'
    assert params['benchmark'] == 'Public_AR_Current'
    assert params['layers'] == 'Census Tracts,10'


def test_geocode_point_takes_numpy_numbers(client, server):
    geocode_point(client, np.float64(-77.0), np.int64(38), layers=8)
    assert server.requests[0].params['y'] == '38.0'
    assert server.requests[0].params['layers'] == '8'


def test_point_in_no_geography(client):
    found = geocode_point(client, -40.0, 30.0)
    assert found.empty
    assert list(found.columns) == ['LAYER', 'GEOID', 'NAME']


@pytest.mark.parametrize('lon,lat', [
    ([-77.0, -76.0], 38.9),
    (pd.Series([-77.0]), 38.9),
    (np.array([-77.0]), 38.9),
    ('-77.0', 38.9),
    (True, 38.9),
    (-77.0, None),
])
def test_point_takes_one_point(client, server, lon, lat):
    with pytest.raises(TypeError, match='one point per call'):
        geocode_point(client, lon, lat)
    assert server.requests == []


@pytest.mark.parametrize('lon,lat', [
    (-181.0, 0.0), (0.0, 91.0), (float('nan'), 0.0), (float('inf'), 0.0)])
def test_point_out_of_range(client, server, lon, lat):
    with pytest.raises(ValueError, match='Invalid'):
        geocode_point(client, lon, lat)
    assert server.requests == []


def test_service_error_explained(client):
    with pytest.raises(CensusHTTPError,
                       match='X coordinate must be a number'):
        geocode_point(client, 0.0, 0.0)


# ---------------------------------------------------------------------------
# Addresses
# ---------------------------------------------------------------------------

def test_geocode_address(client, server):
    found = geocode_address(client, '101 Independence Ave SE')
    assert list(found.columns[:9]) == [
        'MATCH', 'MATCHED_ADDRESS', 'LON', 'LAT', 'TIGER_LINE_ID', 'SIDE',
        'LAYER', 'GEOID', 'NAME']
    assert found['GEOID'].tolist() == ['11001980000', '11001']
    assert (found['MATCH'] == 0).all()
    assert found['LON'].iloc[0] == pytest.approx(-77.005822)
    assert found['SIDE'].iloc[0] == 'R'
    assert str(server.requests[0]).startswith(GEOCODER_URL + 'onelineaddress')


def test_geocode_address_in_parts(client, server):
    geocode_address(client, street='101 Independence Ave SE',
                    city='Washington', state='DC')
    geocode_address(client, street='101 Independence Ave SE',
                    zip_code='20540')
    first, second = (r.params for r in server.requests)
    assert server.requests[0].path.endswith('/address')
    assert (first['city'], first['state']) == ('Washington', 'DC')
    assert 'zip' not in first
    assert second['zip'] == '20540'


def test_address_with_several_matches(client):
    found = geocode_address(client, 'two')
    assert found['MATCH'].tolist() == [0, 0, 1]
    # The second match has no geographies: one row, without them.
    assert pd.isna(found['GEOID'].iloc[2])


def test_address_without_match(client):
    found = geocode_address(client, 'nowhere at all')
    assert found.empty
    assert 'MATCHED_ADDRESS' in found.columns


@pytest.mark.parametrize('kwargs,error,match', [
    ({'address': ['a', 'b']}, TypeError, 'one address per call'),
    ({'address': pd.Series(['a'])}, TypeError, 'one address per call'),
    ({'street': ['a'], 'zip_code': '1'}, TypeError, 'one address per call'),
    ({}, ValueError, 'Pass address, or street'),
    ({'street': 'x', 'city': 'y'}, ValueError, 'Pass address, or street'),
    ({'address': 'x', 'zip_code': '1'}, ValueError, 'not both'),
])
def test_address_arguments(client, server, kwargs, error, match):
    with pytest.raises(error, match=match):
        geocode_address(client, **kwargs)
    assert server.requests == []


# ---------------------------------------------------------------------------
# Async twins
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_async_twins_match_sync(client, aclient):
    pd.testing.assert_frame_equal(
        await ageocode_point(aclient, -77.0365, 38.8977),
        geocode_point(client, -77.0365, 38.8977))
    pd.testing.assert_frame_equal(
        await ageocode_address(aclient, street='101 Independence Ave SE',
                               zip_code='20540'),
        geocode_address(client, street='101 Independence Ave SE',
                        zip_code='20540'))


# ---------------------------------------------------------------------------
# Live tests
# ---------------------------------------------------------------------------

@pytest.mark.network
def test_live_geocode_point_and_address():
    client = make_client(cache=SyncNopDataStore(), sync=True)
    found = geocode_point(client, -77.0365, 38.8977,
                          vintage='Census2020_Current',
                          layers='Census Tracts')
    assert found['GEOID'].tolist() == ['11001980000']
    found = geocode_address(
        client, '101 Independence Ave SE, Washington, DC 20540',
        layers='Counties')
    assert found['GEOID'].iloc[0] == '11001'
