"""State and county codes and boundaries from the Census Bureau's
cartographic boundary files.

The boundary files are generalized (at resolution '20m', '5m' or
'500k') and clipped to the shoreline, which suits national and state
maps, and each vintage is one download, cached.  For other geographies
(tracts, places, ZCTAs, districts, ...), full-resolution geometry or
only part of the country, use `uscensus.geo` (TIGERweb).

Each function has an `a`-prefixed async twin for async clients; the
twins share everything but the download.
"""

import zipfile
from tempfile import NamedTemporaryFile

import geopandas as gpd
import httpx
import pandas as pd

from uscensus.util.webcache import afetch, fetch

BOUNDARY_RESOLUTIONS = ('20m', '5m', '500k')

# The vintage of boundary files the functions use by default: the newest
# published (GENZ2025) when this release was made.  Later releases may
# move it forward; pass `vintage` to pin one.
DEFAULT_VINTAGE = 2025

_STATE_CODE_COLUMNS = ['STATEFP', 'STATENS', 'STUSPS', 'NAME']
_COUNTY_CODE_COLUMNS = ['GEOID', 'STATEFP', 'STUSPS', 'STATE_NAME',
                        'COUNTYFP', 'COUNTYNS', 'NAME', 'NAMELSAD']


def _boundaries_url(resolution: str, vintage: str | int) -> str:
    if resolution not in BOUNDARY_RESOLUTIONS:
        raise ValueError(f'Invalid resolution {resolution}')
    return (f'https://www2.census.gov/geo/tiger/GENZ{vintage}/gdb/'
            f'cb_{vintage}_us_all_{resolution}.zip')


def _layer_name(kind: str, resolution: str, vintage: str | int) -> str:
    return f'cb_{vintage}_us_{kind}_{resolution}'


def _read_layer(content: bytes, layer: str) -> gpd.GeoDataFrame:
    """Extract one layer, as a GeoDataFrame, from the zipped
    geodatabase in `content`.
    """
    # Save the zip data to a temporary file. It needs to be in the FS
    # so we can refer to its name.
    with NamedTemporaryFile(suffix='.zip') as tempzip:
        tempzip.write(content)
        tempzip.flush()
        # The geodatabase is the first directory with a '.gdb/' suffix.
        with zipfile.ZipFile(tempzip.name, 'r') as zf:
            gdbname = next((name[:-1] for name in zf.namelist()
                            if name.endswith('.gdb/')), None)
        if gdbname is None:
            raise ValueError('Geodatabase not found in downloaded data!')
        return gpd.read_file(f'/vsizip/{tempzip.name}/{gdbname}', layer=layer)


def _get_boundaries(client: httpx.Client, resolution: str,
                    vintage: str | int, kind: str) -> gpd.GeoDataFrame:
    """Retrieve a cartographic boundary file geodatabase, and extract
    the `kind` ('state' or 'county') layer as a GeoDataFrame.
    """
    response = fetch(client, _boundaries_url(resolution, vintage))
    return _read_layer(response.content, _layer_name(kind, resolution, vintage))


async def _aget_boundaries(client: httpx.AsyncClient, resolution: str,
                           vintage: str | int, kind: str) -> gpd.GeoDataFrame:
    """See `_get_boundaries`."""
    response = await afetch(client, _boundaries_url(resolution, vintage))
    return _read_layer(response.content, _layer_name(kind, resolution, vintage))


def _filter_state(boundaries: gpd.GeoDataFrame, state: str | None,
                  name: str) -> gpd.GeoDataFrame:
    """Select the rows of a state, given as any of its postal
    abbreviation, FIPS code, GNIS code (if the layer has them) or name
    (in the column `name`), ignoring case.
    """
    if not state:
        return boundaries
    wanted = state.strip().casefold()
    for column in ('STUSPS', 'STATEFP', 'STATENS', name):
        if column in boundaries.columns:
            found = boundaries[boundaries[column].str.casefold() == wanted]
            if len(found):
                return found
    raise ValueError(
        f'No state {state!r} in the boundary file: expected a postal '
        'abbreviation, FIPS code or name of one of '
        f'{", ".join(sorted(boundaries["STUSPS"].unique()))}')


def get_county_boundaries(
        client: httpx.Client,
        *,
        state: str | None = None,
        vintage: str | int = DEFAULT_VINTAGE,
        resolution: str = '20m') -> gpd.GeoDataFrame:
    """Return county boundaries for `vintage`, for one state if `state`
    (postal abbreviation, FIPS code or name, ignoring case) is given.

    Raises:
        ValueError: The resolution is invalid, or the file has no such
            state.
    """
    return _filter_state(
        _get_boundaries(client, resolution, vintage, 'county'), state,
        'STATE_NAME')


async def aget_county_boundaries(
        client: httpx.AsyncClient,
        *,
        state: str | None = None,
        vintage: str | int = DEFAULT_VINTAGE,
        resolution: str = '20m') -> gpd.GeoDataFrame:
    """See `get_county_boundaries`."""
    return _filter_state(
        await _aget_boundaries(client, resolution, vintage, 'county'), state,
        'STATE_NAME')


def get_state_boundaries(
        client: httpx.Client,
        *,
        state: str | None = None,
        vintage: str | int = DEFAULT_VINTAGE,
        resolution: str = '20m') -> gpd.GeoDataFrame:
    """Return state and territory boundaries for `vintage`, or one
    state's if `state` (postal abbreviation, FIPS code, GNIS code or
    name, ignoring case) is given.

    Raises:
        ValueError: The resolution is invalid, or the file has no such
            state.
    """
    return _filter_state(
        _get_boundaries(client, resolution, vintage, 'state'), state, 'NAME')


async def aget_state_boundaries(
        client: httpx.AsyncClient,
        *,
        state: str | None = None,
        vintage: str | int = DEFAULT_VINTAGE,
        resolution: str = '20m') -> gpd.GeoDataFrame:
    """See `get_state_boundaries`."""
    return _filter_state(
        await _aget_boundaries(client, resolution, vintage, 'state'), state, 'NAME')


def get_state_codes(
        client: httpx.Client,
        *,
        vintage: str | int = DEFAULT_VINTAGE) -> pd.DataFrame:
    """Return a DataFrame with codes and names for US states and
    territories, for vintage.
    """
    return get_state_boundaries(client, vintage=vintage)[_STATE_CODE_COLUMNS]


async def aget_state_codes(
        client: httpx.AsyncClient,
        *,
        vintage: str | int = DEFAULT_VINTAGE) -> pd.DataFrame:
    """See `get_state_codes`."""
    boundaries = await aget_state_boundaries(client, vintage=vintage)
    return boundaries[_STATE_CODE_COLUMNS]


def get_county_codes(
        client: httpx.Client,
        *,
        vintage: str | int = DEFAULT_VINTAGE,
        state: str | None = None) -> pd.DataFrame:
    """Return a DataFrame with codes and names for US counties, for
    vintage, and for one state if `state` is given.

    `NAME` is the county's name without its description ("Richmond"),
    and `NAMELSAD` with it ("Richmond city" or "Richmond County"), which
    `uscensus.geo.names.match_names` matches against.

    Raises:
        ValueError: The file has no such state.
    """
    boundaries = get_county_boundaries(client, vintage=vintage, state=state)
    return boundaries[_COUNTY_CODE_COLUMNS]


async def aget_county_codes(
        client: httpx.AsyncClient,
        *,
        vintage: str | int = DEFAULT_VINTAGE,
        state: str | None = None) -> pd.DataFrame:
    """See `get_county_codes`."""
    boundaries = await aget_county_boundaries(client, vintage=vintage,
                                              state=state)
    return boundaries[_COUNTY_CODE_COLUMNS]
