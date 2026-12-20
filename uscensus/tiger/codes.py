"""County subdivision and place codes, from the Census Bureau's 2020
reference files, and GNIS feature IDs with their Census codes, from the
USGS Geographic Names Information System.

 * `get_county_subdivision_codes`: every county subdivision (towns,
   townships, CCDs, ...) with its county, class and functional status.
 * `get_place_codes`: every place (incorporated places and CDPs), with
   a row for each county it's in.
 * `get_gnis_codes`: GNIS's Federal Codes file: civil, census and
   populated place features (including communities that aren't Census
   places) with their state, county and Census codes.

The Census Bureau's `*NS` codes (e.g. `PLACENS`, `COUSUBNS`) are GNIS
feature IDs, so the tables join on `GNIS_ID`.  Match names to codes
with `uscensus.tiger.names`.

Each download is cached for the client; each function has an
`a`-prefixed async twin for async clients.
"""
from __future__ import annotations

import io
import zipfile
from functools import cache

import httpx
import pandas as pd
from uscensus.tiger.names import normalize_name
from uscensus.tiger.tigerweb import _STATE_FIPS, _state_code
from uscensus.util.webcache import afetch, fetch

# The 2020 reference files.  They're the only vintage in this format:
# the 2010 files are laid out differently, and later boundary changes
# (annexations, incorporations, new CDPs) aren't published as lists.
REFERENCE_URL = 'https://www2.census.gov/geo/docs/reference/codes2020/'

# GNIS's staged downloads, refreshed every few months.  There's a
# national file (8 MB) and one per state.
GNIS_URL = ('https://prd-tnm.s3.amazonaws.com/StagedProducts/'
            'GeographicNames/FederalCodes/')

_STATE_USPS = {fips: usps for usps, fips in _STATE_FIPS.items()}

_COUSUB_COLUMNS = {
    'GEOID': None, 'STATEFP': 'STATEFP', 'STUSPS': 'STATE',
    'COUNTYFP': 'COUNTYFP', 'COUNTY_NAME': 'COUNTYNAME',
    'COUSUBFP': 'COUSUBFP', 'COUSUBNS': 'COUSUBNS', 'NAME': 'COUSUBNAME',
    'CLASSFP': 'CLASSFP', 'FUNCSTAT': 'FUNCSTAT',
}
_PLACE_COLUMNS = {
    'GEOID': None, 'STATEFP': 'STATEFP', 'STUSPS': 'STATE',
    'COUNTYFP': 'COUNTYFP', 'COUNTY_NAME': 'COUNTYNAME',
    'PLACEFP': 'PLACEFP', 'PLACENS': 'PLACENS', 'NAME': 'PLACENAME',
    'TYPE': 'TYPE', 'CLASSFP': 'CLASSFP', 'FUNCSTAT': 'FUNCSTAT',
}
_GNIS_COLUMNS = {
    'GNIS_ID': 'feature_id', 'NAME': 'feature_name',
    'FEATURE_CLASS': 'feature_class', 'CENSUS_CODE': 'census_code',
    'CLASSFP': 'census_class_code', 'STATEFP': 'state_numeric',
    'STUSPS': None, 'COUNTYFP': 'county_numeric',
    'COUNTY_NAME': 'county_name', 'LATITUDE': 'prim_lat_dec',
    'LONGITUDE': 'prim_long_dec',
}

# Downloads by the async functions, keyed like the functools.cache keys
# of the sync ones: by client (identity) and URL.
_async_tables: dict[tuple, pd.DataFrame] = {}


# ---------------------------------------------------------------------------
# Parsing
# ---------------------------------------------------------------------------

def _read_table(content: bytes) -> pd.DataFrame:
    """Read a pipe-delimited reference file, or the one in a zip."""
    if content[:2] == b'PK':
        with zipfile.ZipFile(io.BytesIO(content)) as zf:
            name = next(n for n in zf.namelist() if n.endswith('.txt'))
            content = zf.read(name)
    return pd.read_csv(io.BytesIO(content), sep='|', dtype=str,
                       encoding='utf-8-sig', keep_default_na=False)


def _cousubs(raw: pd.DataFrame) -> pd.DataFrame:
    df = raw.rename(columns={v: k for k, v in _COUSUB_COLUMNS.items() if v})
    df['GEOID'] = df['STATEFP'] + df['COUNTYFP'] + df['COUSUBFP']
    return df[list(_COUSUB_COLUMNS)]


def _places(raw: pd.DataFrame) -> pd.DataFrame:
    df = raw.rename(columns={v: k for k, v in _PLACE_COLUMNS.items() if v})
    df['GEOID'] = df['STATEFP'] + df['PLACEFP']
    return df[list(_PLACE_COLUMNS)]


def _gnis(raw: pd.DataFrame) -> pd.DataFrame:
    df = raw.rename(columns={v: k for k, v in _GNIS_COLUMNS.items() if v})
    # Zero-padded like the Census Bureau's *NS codes, to join on.
    df['GNIS_ID'] = df['GNIS_ID'].str.zfill(8)
    df['STUSPS'] = df['STATEFP'].map(_STATE_USPS).fillna('')
    for column in ('LATITUDE', 'LONGITUDE'):
        df[column] = pd.to_numeric(df[column], errors='coerce')
    return df[list(_GNIS_COLUMNS)].reset_index(drop=True)


# ---------------------------------------------------------------------------
# Downloads
# ---------------------------------------------------------------------------

@cache
def _get_table(session: httpx.Client, url: str) -> pd.DataFrame:
    return _read_table(fetch(url, session).content)


async def _aget_table(session: httpx.AsyncClient, url: str) -> pd.DataFrame:
    key = (session, url)
    if key not in _async_tables:
        response = await afetch(url, session)
        _async_tables[key] = _read_table(response.content)
    return _async_tables[key]


def _gnis_url(state: str | None) -> str:
    if state is None:
        return f'{GNIS_URL}FedCodes_National_Text.zip'
    usps = _STATE_USPS.get(_state_code(state))
    if usps is None:
        raise ValueError(f'Invalid state {state!r}')
    return f'{GNIS_URL}FedCodes_{usps}_Text.zip'


# ---------------------------------------------------------------------------
# Filtering
# ---------------------------------------------------------------------------

def _filter(
        df: pd.DataFrame,
        state: str | None,
        county: str | None,
) -> pd.DataFrame:
    """Select the rows for `state` (FIPS code or postal abbreviation)
    and `county` (FIPS code or name, e.g. "Kings", "Kings County").
    """
    if county is not None and state is None:
        raise ValueError('county requires state')
    if state is not None:
        df = df[df['STATEFP'] == _state_code(state)]
    if county is not None:
        if county.isdigit() and len(county) == 3:
            df = df[df['COUNTYFP'] == county]
        else:
            df = df[df['COUNTY_NAME'].map(normalize_name)
                    == normalize_name(county)]
    return df.reset_index(drop=True)


def _filter_class(df: pd.DataFrame,
                  feature_class: str | None) -> pd.DataFrame:
    if feature_class is None:
        return df
    return df[df['FEATURE_CLASS'] == feature_class].reset_index(drop=True)


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def get_county_subdivision_codes(
        session: httpx.Client,
        *,
        state: str | None = None,
        county: str | None = None,
) -> pd.DataFrame:
    """Return the codes and names of county subdivisions, from the 2020
    reference file.

    Args:
        session: The client to download with.
        state: Only this state's (FIPS code or postal abbreviation).
        county: Only this county's (FIPS code or name), in `state`.

    Returns:
        A DataFrame with `GEOID` (state, county and subdivision codes),
        `STATEFP`, `STUSPS`, `COUNTYFP`, `COUNTY_NAME`, `COUSUBFP`,
        `COUSUBNS` (GNIS ID), `NAME` (e.g. "Caro city"), `CLASSFP`
        (e.g. "T1" for an active township or town government) and
        `FUNCSTAT` ("A" for an active government).

    Raises:
        ValueError: For an invalid state, or `county` without `state`.
    """
    raw = _get_table(session, f'{REFERENCE_URL}national_cousub2020.txt')
    return _filter(_cousubs(raw), state, county)


async def aget_county_subdivision_codes(
        session: httpx.AsyncClient,
        *,
        state: str | None = None,
        county: str | None = None,
) -> pd.DataFrame:
    """See `get_county_subdivision_codes`."""
    raw = await _aget_table(session,
                            f'{REFERENCE_URL}national_cousub2020.txt')
    return _filter(_cousubs(raw), state, county)


def get_place_codes(
        session: httpx.Client,
        *,
        state: str | None = None,
        county: str | None = None,
) -> pd.DataFrame:
    """Return the codes and names of places, from the 2020 reference
    file.

    Places can cross county lines, so a place has a row for each county
    it's in (`GEOID` repeats); use `drop_duplicates('GEOID')` for one
    row per place.

    Args:
        session: The client to download with.
        state: Only this state's (FIPS code or postal abbreviation).
        county: Only places (partly) in this county (FIPS code or
            name), in `state`.

    Returns:
        A DataFrame with `GEOID` (state and place codes), `STATEFP`,
        `STUSPS`, `COUNTYFP`, `COUNTY_NAME`, `PLACEFP`, `PLACENS` (GNIS
        ID), `NAME` (e.g. "Caro city"), `TYPE` ("INCORPORATED PLACE" or
        "CENSUS DESIGNATED PLACE"), `CLASSFP` and `FUNCSTAT`.

    Raises:
        ValueError: For an invalid state, or `county` without `state`.
    """
    raw = _get_table(session,
                     f'{REFERENCE_URL}national_place_by_county2020.txt')
    return _filter(_places(raw), state, county)


async def aget_place_codes(
        session: httpx.AsyncClient,
        *,
        state: str | None = None,
        county: str | None = None,
) -> pd.DataFrame:
    """See `get_place_codes`."""
    raw = await _aget_table(
        session, f'{REFERENCE_URL}national_place_by_county2020.txt')
    return _filter(_places(raw), state, county)


def get_gnis_codes(
        session: httpx.Client,
        *,
        state: str | None = None,
        county: str | None = None,
        feature_class: str | None = None,
) -> pd.DataFrame:
    """Return GNIS features with their Census codes, from GNIS's
    Federal Codes file.

    It lists about 200,000 features: civil divisions (e.g. "City of
    Caro", "Township of Coloma"), Census areas, military installations,
    and populated places. The populated places include communities that
    aren't Census places, each with the code of its place or of a
    Census code list entry, and their county. A feature in several
    counties has a row for each.

    With `state`, only that state's file is downloaded.

    Args:
        session: The client to download with.
        state: Only this state's (FIPS code or postal abbreviation).
        county: Only this county's (FIPS code or name), in `state`.
        feature_class: Only this class: `'Civil'`, `'Census'`,
            `'Populated Place'` or `'Military'`.

    Returns:
        A DataFrame with `GNIS_ID` (zero-padded to 8 digits, like the
        Census Bureau's `*NS` codes), `NAME`, `FEATURE_CLASS`,
        `CENSUS_CODE` (e.g. the place or county subdivision code),
        `CLASSFP` (its Census class code), `STATEFP`, `STUSPS`,
        `COUNTYFP`, `COUNTY_NAME`, `LATITUDE` and `LONGITUDE`.

    Raises:
        ValueError: For an invalid state, or `county` without `state`.
    """
    raw = _get_table(session, _gnis_url(state))
    return _filter_class(_filter(_gnis(raw), state, county), feature_class)


async def aget_gnis_codes(
        session: httpx.AsyncClient,
        *,
        state: str | None = None,
        county: str | None = None,
        feature_class: str | None = None,
) -> pd.DataFrame:
    """See `get_gnis_codes`."""
    raw = await _aget_table(session, _gnis_url(state))
    return _filter_class(_filter(_gnis(raw), state, county), feature_class)
