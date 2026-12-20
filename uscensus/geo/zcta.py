"""ZIP Code Tabulation Areas (ZCTAs): which counties, county
subdivisions and places each one overlaps, from the Census Bureau's
2020 relationship files, and assigning ZIP codes to them.

A ZCTA approximates the area a ZIP code delivers to; the Census Bureau
builds them from blocks, so they cross county and city lines.  Not every
ZIP code has one: post office box and single-organization ZIP codes
have no area of their own.

 * `get_zcta_relationships`: every overlap of a ZCTA with a county,
   county subdivision or place, with the share of each one's land in
   the overlap.
 * `assign_zips`: the county, county subdivision or place with the most
   of each ZIP code's land.
 * `normalize_zip`: five-digit ZIP codes from ZIP+4 codes, numbers that
   lost their leading zeros, and the like.

The shares are of land area, not population; a ZIP code split between a
city and farmland may have most of its people in the smaller part.

Each download is cached for the client; each function that downloads
has an `a`-prefixed async twin.
"""
from __future__ import annotations

import re
from typing import TYPE_CHECKING

import pandas as pd
from uscensus.geo.codes import _aget_table, _get_table
from uscensus.geo.tigerweb import _state_code

if TYPE_CHECKING:
    from collections.abc import Iterable

    import httpx

RELATIONSHIP_URL = ('https://www2.census.gov/geo/docs/maps-data/data/rel2020/'
                    'zcta520/')

# The geographies with relationship files, and their names in the files.
ZCTA_TARGETS = {
    'county': 'COUNTY',
    'county subdivision': 'COUSUB',
    'place': 'PLACE',
}

_FILES = {
    'county': 'tab20_zcta520_county20_natl.txt',
    'county subdivision': 'tab20_zcta520_cousub20_natl.txt',
    'place': 'tab20_zcta520_place20_natl.txt',
}

_COLUMNS = ['ZCTA', 'GEOID', 'STATEFP', 'NAME', 'AREALAND_ZCTA',
            'AREALAND', 'AREALAND_PART', 'ZCTA_LAND_SHARE', 'LAND_SHARE']


# ---------------------------------------------------------------------------
# Parsing
# ---------------------------------------------------------------------------

def _url(to: str) -> str:
    if to not in _FILES:
        raise ValueError(f'Invalid geography {to!r}: expected one of '
                         f'{", ".join(map(repr, _FILES))}')
    return RELATIONSHIP_URL + _FILES[to]


def _relationships(raw: pd.DataFrame, to: str) -> pd.DataFrame:
    """The overlaps in a relationship file, without the parts of
    geographies outside every ZCTA.
    """
    t = ZCTA_TARGETS[to]
    raw = raw[raw['GEOID_ZCTA5_20'] != '']
    # In the place file, the part of a ZCTA outside every place has no
    # place.
    geoid = raw[f'GEOID_{t}_20'].replace('', None)
    df = pd.DataFrame({
        'ZCTA': raw['GEOID_ZCTA5_20'],
        'GEOID': geoid,
        'STATEFP': geoid.str[:2],
        'NAME': raw[f'NAMELSAD_{t}_20'].where(geoid.notna()),
        'AREALAND_ZCTA': pd.to_numeric(raw['AREALAND_ZCTA5_20']),
        'AREALAND': pd.to_numeric(raw[f'AREALAND_{t}_20']),
        'AREALAND_PART': pd.to_numeric(raw['AREALAND_PART']),
    })
    # A ZCTA (or geography) that's all water has no land to share.
    df['ZCTA_LAND_SHARE'] = df['AREALAND_PART'] / df['AREALAND_ZCTA'].where(
        df['AREALAND_ZCTA'] > 0)
    df['LAND_SHARE'] = df['AREALAND_PART'] / df['AREALAND'].where(
        df['AREALAND'] > 0)
    return df[_COLUMNS].reset_index(drop=True)


def _filter_state(df: pd.DataFrame, state: str | None) -> pd.DataFrame:
    if state is None:
        return df
    return df[df['STATEFP'] == _state_code(state)].reset_index(drop=True)


# ---------------------------------------------------------------------------
# ZIP codes
# ---------------------------------------------------------------------------

def normalize_zip(zip_code: object) -> str | None:
    """A five-digit ZIP code, or None if `zip_code` isn't one.

    It accepts ZIP+4 codes ("10118-0110", "101180110"), and numbers or
    short strings that lost their leading zeros (2134 for "02134"), as
    spreadsheets often leave them.

    Example:
        ```python
        normalize_zip('10118-0110')   # '10118'
        normalize_zip(2134)           # '02134'
        normalize_zip('PO Box 12')    # None
        ```
    """
    if zip_code is None or (isinstance(zip_code, float)
                            and (pd.isna(zip_code)
                                 or not zip_code.is_integer())):
        return None
    if isinstance(zip_code, float):
        zip_code = int(zip_code)
    text = str(zip_code).strip()
    if match := re.fullmatch(r'(\d{5})(?:-?\d{4})?', text):
        return match.group(1)
    if re.fullmatch(r'\d{3,4}', text):
        return text.zfill(5)
    return None


def _assign(
        relationships: pd.DataFrame,
        zips: Iterable[object],
        min_share: float,
) -> pd.DataFrame:
    zips = zips if isinstance(zips, pd.Series) else pd.Series(list(zips))
    normalized = zips.map(normalize_zip)
    # The largest part of each ZCTA, and how many geographies it's in,
    # leaving out the part outside every place.
    ordered = relationships[relationships['GEOID'].notna()].sort_values(
        ['ZCTA', 'ZCTA_LAND_SHARE'], ascending=[True, False])
    best = ordered.drop_duplicates('ZCTA').set_index('ZCTA')
    best['OVERLAPS'] = ordered.groupby('ZCTA').size()
    best = best[best['ZCTA_LAND_SHARE'].fillna(0) >= min_share]
    result = best.reindex(normalized.tolist())
    result.index = zips.index
    result.insert(0, 'ZCTA', normalized.where(normalized.isin(best.index)))
    result['OVERLAPS'] = result['OVERLAPS'].astype('Int64')
    return result[['ZCTA', 'GEOID', 'STATEFP', 'NAME', 'ZCTA_LAND_SHARE',
                   'OVERLAPS']]


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def get_zcta_relationships(
        session: httpx.Client,
        to: str = 'county',
        *,
        state: str | None = None,
) -> pd.DataFrame:
    """Return how 2020 ZCTAs overlap counties, county subdivisions or
    places, one row per overlap.

    Args:
        session: The client to download with.
        to: `'county'`, `'county subdivision'` or `'place'`.
        state: Only overlaps with this state's geographies (FIPS code or
            postal abbreviation).  A ZCTA can cross a state line.

    Returns:
        A DataFrame with `ZCTA`, the geography's `GEOID`, `STATEFP` and
        `NAME` (e.g. "Kings County"), land areas in square meters
        (`AREALAND_ZCTA`, `AREALAND` of the geography and
        `AREALAND_PART` of the overlap), `ZCTA_LAND_SHARE` (the share
        of the ZCTA's land in the geography) and `LAND_SHARE` (the
        share of the geography's land in the ZCTA).  For places, a row
        without a `GEOID` is the part of the ZCTA outside every place.

    Raises:
        ValueError: For an invalid `to` or state.
    """
    raw = _get_table(session, _url(to))
    return _filter_state(_relationships(raw, to), state)


async def aget_zcta_relationships(
        session: httpx.AsyncClient,
        to: str = 'county',
        *,
        state: str | None = None,
) -> pd.DataFrame:
    """See `get_zcta_relationships`."""
    raw = await _aget_table(session, _url(to))
    return _filter_state(_relationships(raw, to), state)


def assign_zips(
        session: httpx.Client,
        zips: Iterable[object],
        to: str = 'county',
        *,
        min_share: float = 0.0,
) -> pd.DataFrame:
    """Assign each ZIP code to the county, county subdivision or place
    with the most of its ZCTA's land.

    For places, that's the place with the most land even if most of the
    ZCTA is outside every place; `ZCTA_LAND_SHARE` says how much, and
    `min_share` can require more.

    Args:
        session: The client to download with.
        zips: The ZIP codes, in any form `normalize_zip` accepts; a
            Series keeps its index.
        to: `'county'`, `'county subdivision'` or `'place'`.
        min_share: Leave a ZIP code unassigned unless at least this
            share of its land (0 to 1) is in one geography, e.g. 0.95 to
            keep only ZIP codes (almost) entirely in one county.

    Returns:
        A DataFrame with the index of `zips` and the `ZCTA`, the
        geography's `GEOID`, `STATEFP` and `NAME`, `ZCTA_LAND_SHARE`,
        and `OVERLAPS`, the number of geographies the ZCTA overlaps.
        The columns are missing for a ZIP code without a ZCTA (e.g. a
        post office box ZIP code), outside every place (for `'place'`),
        or below `min_share`.

    Raises:
        ValueError: For an invalid `to`.

    Example:
        ```python
        assign_zips(client, ['10118', '02134-1234', 2138])[['ZCTA', 'NAME']]
        ```
    """
    return _assign(get_zcta_relationships(session, to), zips, min_share)


async def aassign_zips(
        session: httpx.AsyncClient,
        zips: Iterable[object],
        to: str = 'county',
        *,
        min_share: float = 0.0,
) -> pd.DataFrame:
    """See `assign_zips`."""
    return _assign(await aget_zcta_relationships(session, to), zips,
                   min_share)
