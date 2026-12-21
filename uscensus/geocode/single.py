"""Geocoding one address or point at a time with the Census Geocoder's
[single-request services](https://geocoding.geo.census.gov/geocoder/Geocoding_Services_API.html).

 * `geocode_point`: the Census geographies containing a point (tract,
   block group, block, county, place, congressional district, ...).
 * `geocode_address`: an address's location, and the geographies
   containing it.

Each call looks up exactly one point or address: the service answers one
per request, and it's shared, so these deliberately take no lists or
DataFrames.  For many addresses use `uscensus.geocode.CensusBulkGeocoder`
(up to 10,000 per batch); for many points, a spatial join with boundary
files (`uscensus.geo.get_county_boundaries`, TIGERweb's
`uscensus.geo.query_features`).

Each function has an `a`-prefixed async twin.
"""
from __future__ import annotations

import math
from numbers import Real
from typing import TYPE_CHECKING

import pandas as pd

from uscensus.util.webcache import afetch, fetch

if TYPE_CHECKING:
    import httpx

GEOCODER_URL = 'https://geocoding.geo.census.gov/geocoder/geographies/'

# The defaults: the current address ranges, and the current geographies.
# `Census2020_Current` (or `Census2010_Current`, `ACS2023_Current`, ...)
# gives a census's or ACS year's geographies instead; the service's
# /vintages and /benchmarks lists say which there are.
DEFAULT_BENCHMARK = 'Public_AR_Current'
DEFAULT_VINTAGE = 'Current_Current'

# Why the functions take one point or address, for the errors.
_ONE_AT_A_TIME = (
    'geocodes one {what} per call; for many addresses use '
    'CensusBulkGeocoder, and for many points a spatial join with boundary '
    'files')

# The first columns of the results; the layers' other attributes follow.
_GEOGRAPHY_COLUMNS = ['LAYER', 'GEOID', 'NAME']
_MATCH_COLUMNS = ['MATCH', 'MATCHED_ADDRESS', 'LON', 'LAT', 'TIGER_LINE_ID',
                  'SIDE']


# ---------------------------------------------------------------------------
# Requests
# ---------------------------------------------------------------------------

def _coordinate(name: str, value: object, limit: float) -> float:
    if isinstance(value, bool) or not isinstance(value, Real):
        raise TypeError(f'{name} must be one number: geocode_point '
                        + _ONE_AT_A_TIME.format(what='point'))
    number = float(value)
    if not math.isfinite(number) or abs(number) > limit:
        raise ValueError(f'Invalid {name} {value!r}')
    return number


def _layers(layers: str | int | list[str | int]) -> str:
    if isinstance(layers, (str, int)):
        return str(layers)
    return ','.join(map(str, layers))


def _point_request(lon: object, lat: object, benchmark: str, vintage: str,
                   layers: str | int | list[str | int]) -> tuple[str, dict]:
    return GEOCODER_URL + 'coordinates', {
        'x': _coordinate('lon', lon, 180), 'y': _coordinate('lat', lat, 90),
        'benchmark': benchmark, 'vintage': vintage,
        'layers': _layers(layers), 'format': 'json'}


def _address_request(
        address: str | None,
        street: str | None,
        city: str | None,
        state: str | None,
        zip_code: str | None,
        benchmark: str,
        vintage: str,
        layers: str | int | list[str | int],
) -> tuple[str, dict]:
    parts = {'street': street, 'city': city, 'state': state, 'zip': zip_code}
    for name, value in {'address': address, **parts}.items():
        if value is not None and not isinstance(value, str):
            raise TypeError(f'{name} must be a string: geocode_address '
                            + _ONE_AT_A_TIME.format(what='address'))
    common = {'benchmark': benchmark, 'vintage': vintage,
              'layers': _layers(layers), 'format': 'json'}
    if address is not None:
        if any(v is not None for v in parts.values()):
            raise ValueError('Pass address, or street with city and state '
                             'or zip_code, not both')
        return GEOCODER_URL + 'onelineaddress', {'address': address,
                                                 **common}
    if street is None or (zip_code is None and (city is None
                                                or state is None)):
        raise ValueError('Pass address, or street with city and state or '
                         'zip_code')
    given = {k: v for k, v in parts.items() if v is not None}
    return GEOCODER_URL + 'address', {**given, **common}


# ---------------------------------------------------------------------------
# Responses
# ---------------------------------------------------------------------------

def _geographies(geographies: dict) -> pd.DataFrame:
    """One row per geography, by layer."""
    rows = [{'LAYER': layer, **feature}
            for layer, features in geographies.items()
            for feature in features]
    df = pd.DataFrame(rows)
    for column in _GEOGRAPHY_COLUMNS:
        if column not in df:
            df[column] = pd.Series(dtype=object)
    others = [c for c in df.columns if c not in _GEOGRAPHY_COLUMNS]
    return df[_GEOGRAPHY_COLUMNS + others]


def _point_result(response: httpx.Response) -> pd.DataFrame:
    return _geographies(response.json()['result'].get('geographies', {}))


def _address_result(response: httpx.Response) -> pd.DataFrame:
    frames = []
    for number, match in enumerate(response.json()['result']
                                   .get('addressMatches', [])):
        geographies = _geographies(match.get('geographies', {}))
        line = match.get('tigerLine', {})
        info = {
            'MATCH': number,
            'MATCHED_ADDRESS': match.get('matchedAddress'),
            'LON': match.get('coordinates', {}).get('x'),
            'LAT': match.get('coordinates', {}).get('y'),
            'TIGER_LINE_ID': line.get('tigerLineId'),
            'SIDE': line.get('side'),
        }
        if geographies.empty:
            frames.append(pd.DataFrame([info]))
            continue
        for column, value in reversed(info.items()):
            geographies.insert(0, column, value)
        frames.append(geographies)
    if not frames:
        return pd.DataFrame(columns=_MATCH_COLUMNS + _GEOGRAPHY_COLUMNS)
    return pd.concat(frames, ignore_index=True)


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def geocode_point(
        client: httpx.Client,
        lon: float,
        lat: float,
        *,
        benchmark: str = DEFAULT_BENCHMARK,
        vintage: str = DEFAULT_VINTAGE,
        layers: str | int | list[str | int] = 'all',
) -> pd.DataFrame:
    """Return the Census geographies containing one point.

    Args:
        client: The client to request with.
        lon: The point's longitude, in degrees (NAD83, which is within a
            meter or so of the WGS84 of GPS).
        lat: Its latitude.
        benchmark: The address and feature data to use; see
            `DEFAULT_BENCHMARK`.
        vintage: Whose geographies: the current ones by default, or e.g.
            `'Census2020_Current'` for the 2020 census's tracts and
            blocks, or `'ACS2023_Current'` for the 2023 ACS's.
        layers: The layers to return, by name or TIGERweb layer number
            (e.g. `['Census Tracts', 'Counties']`, or `10` for block
            groups); `'all'` by default.  The service ignores names
            it doesn't know.

    Returns:
        A DataFrame with a row per geography: `LAYER` (e.g. "Census
        Tracts"), `GEOID`, `NAME`, then the layer's other attributes
        (`STATE`, `COUNTY`, `TRACT`, `AREALAND`, ...; missing where a
        layer lacks them).  Empty for a point in no geography (e.g. at
        sea).

    Raises:
        TypeError: `lon` or `lat` isn't one number.
        ValueError: `lon` or `lat` is out of range.
        uscensus.util.CensusHTTPError: The service rejected the request; the
            message has its explanation.

    Example:
        ```python
        found = geocode_point(client, -77.0365, 38.8977,
                              vintage='Census2020_Current')
        found.set_index('LAYER').loc['Census Tracts', 'GEOID']  # '11001980000'
        ```
    """
    url, params = _point_request(lon, lat, benchmark, vintage, layers)
    return _point_result(fetch(client, url, params=params))


async def ageocode_point(
        client: httpx.AsyncClient,
        lon: float,
        lat: float,
        *,
        benchmark: str = DEFAULT_BENCHMARK,
        vintage: str = DEFAULT_VINTAGE,
        layers: str | int | list[str | int] = 'all',
) -> pd.DataFrame:
    """See `geocode_point`."""
    url, params = _point_request(lon, lat, benchmark, vintage, layers)
    return _point_result(await afetch(client, url, params=params))


def geocode_address(
        client: httpx.Client,
        address: str | None = None,
        *,
        street: str | None = None,
        city: str | None = None,
        state: str | None = None,
        zip_code: str | None = None,
        benchmark: str = DEFAULT_BENCHMARK,
        vintage: str = DEFAULT_VINTAGE,
        layers: str | int | list[str | int] = 'all',
) -> pd.DataFrame:
    """Return one address's location, and the geographies containing it.

    Pass the address on one line (`address`), or in parts: `street`
    with `city` and `state`, or with `zip_code`.

    The service takes the address in the request's URL, so it's also in
    error messages, and in the logs if httpx's logger is at INFO.  For
    sensitive addresses, quiet it with
    `logging.getLogger('httpx').setLevel(logging.WARNING)`, or use
    `CensusBulkGeocoder`, which sends addresses in the request's body.

    Args:
        client: The client to request with.
        address: The whole address, e.g. "101 Independence Ave SE,
            Washington, DC 20540".
        street: The street address, e.g. "101 Independence Ave SE".
        city: The city.
        state: The state, e.g. "DC".
        zip_code: The ZIP code.
        benchmark: The address data to match against; see
            `DEFAULT_BENCHMARK`.
        vintage: Whose geographies; see `geocode_point`.
        layers: The layers to return; see `geocode_point`.

    Returns:
        A DataFrame with a row per geography of each match: `MATCH` (0
        for the first; an address can match more than one place),
        `MATCHED_ADDRESS`, `LON`, `LAT`, `TIGER_LINE_ID` and `SIDE` (the
        street segment and side of the street matched), then the
        geography's `LAYER`, `GEOID`, `NAME` and other attributes as for
        `geocode_point`.  Empty if nothing matched.

    Raises:
        TypeError: An argument isn't one string.
        ValueError: Not enough of the address, or both forms, given.
        uscensus.util.CensusHTTPError: The service rejected the request; the
            message has its explanation.

    Example:
        ```python
        found = geocode_address(
            client, '101 Independence Ave SE, Washington, DC 20540',
            layers='Census Tracts')
        found[['MATCHED_ADDRESS', 'LON', 'LAT', 'GEOID']]
        ```
    """
    url, params = _address_request(address, street, city, state, zip_code,
                                   benchmark, vintage, layers)
    return _address_result(fetch(client, url, params=params))


async def ageocode_address(
        client: httpx.AsyncClient,
        address: str | None = None,
        *,
        street: str | None = None,
        city: str | None = None,
        state: str | None = None,
        zip_code: str | None = None,
        benchmark: str = DEFAULT_BENCHMARK,
        vintage: str = DEFAULT_VINTAGE,
        layers: str | int | list[str | int] = 'all',
) -> pd.DataFrame:
    """See `geocode_address`."""
    url, params = _address_request(address, street, city, state, zip_code,
                                   benchmark, vintage, layers)
    return _address_result(await afetch(client, url, params=params))
