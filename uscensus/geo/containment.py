"""Geographies contained within others, by area.

Many geographies don't nest: tracts nest in counties, but not in cities
(places), ZIP Code Tabulation Areas or school districts.  So "the tracts
in Providence" isn't a Census Data API query; it needs the tracts whose
area lies (mostly) inside the city.  `contained_within` finds them from
TIGERweb's full-resolution boundaries for a vintage: each candidate's
share of its area inside the parent, keeping those with at least
`min_share`.  `QueryBuilder.set_geo_within` (`uscensus.data`) queries data
for them.

Shares are of total area, land and water: a coastal tract whose water
lies outside a city counts that water against its share.

An American Indian area (level `AIANNH`) is its reservation, or
statistical area, together with any off-reservation trust land, as in
the Census Data API; `AIANNH_RESERVATION` and `AIANNH_TRUST_LAND` are
the parts by themselves.

Each function has an `a`-prefixed async twin for async clients.
"""
import asyncio
import re
from collections.abc import Iterable

import geopandas as gpd
import httpx
import numpy as np
import pandas as pd
import shapely

from uscensus.geo.tigerweb import (
    Layer,
    afind_layer,
    aquery_features,
    find_layer,
    query_features,
)

# Short names accepted for Census Data API geography levels, as by
# `uscensus.geo.get_crosswalk`.
LEVEL_ALIASES = {'zcta': 'zip code tabulation area'}

# The American Indian, Alaska Native and Native Hawaiian area levels, as
# the Census Data API names them: whole areas, and their two parts.
AIANNH = 'american indian area/alaska native area/hawaiian home land'
AIANNH_RESERVATION = ('american indian area/alaska native area '
                      '(reservation or statistical entity only)')
AIANNH_TRUST_LAND = ('american indian area (off-reservation trust land '
                     'only)/hawaiian home land')

# TIGERweb has a layer for each kind of area, and an area's reservation
# and off-reservation trust land are separate features.  Their GEOIDs
# are the area's code and 'R' (reservations and statistical areas) or
# 'T' (trust land and Hawaiian home lands).
_RESERVATION_LAYERS = (
    'Federal American Indian Reservations',
    'State American Indian Reservations',
    'American Indian Joint-Use Areas',
    'Alaska Native Village Statistical Areas',
    'Oklahoma Tribal Statistical Areas',
    'State Designated Tribal Statistical Areas',
    'Tribal Designated Statistical Areas',
)
_TRUST_LAND_LAYERS = ('Off-Reservation Trust Lands', 'Hawaiian Home Lands')

# The TIGERweb layers of each Census Data API geography level.  Places
# and core-based statistical areas each span two layers.  Names are
# matched as by `find_layer` (an exact name, or a unique layer containing
# it), since some change with the vintage (e.g. "118th Congressional
# Districts").
LAYERS: dict[str, tuple[str, ...]] = {
    'state': ('States',),
    'county': ('Counties',),
    'county subdivision': ('County Subdivisions',),
    'tract': ('Census Tracts',),
    'block group': ('Census Block Groups',),
    'place': ('Incorporated Places', 'Census Designated Places'),
    'zip code tabulation area': ('ZIP Code Tabulation Areas',),
    'school district (unified)': ('Unified School Districts',),
    'school district (elementary)': ('Elementary School Districts',),
    'school district (secondary)': ('Secondary School Districts',),
    'congressional district': ('Congressional Districts',),
    'state legislative district (upper chamber)': (
        'State Legislative Districts - Upper',),
    'state legislative district (lower chamber)': (
        'State Legislative Districts - Lower',),
    'public use microdata area': ('Public Use Microdata Areas',),
    'metropolitan statistical area/micropolitan statistical area': (
        'Metropolitan Statistical Areas', 'Micropolitan Statistical Areas'),
    'metropolitan division': ('Metropolitan Divisions',),
    'combined statistical area': ('Combined Statistical Areas',),
    AIANNH: _RESERVATION_LAYERS + _TRUST_LAND_LAYERS,
    AIANNH_RESERVATION: _RESERVATION_LAYERS,
    AIANNH_TRUST_LAND: _TRUST_LAND_LAYERS,
}

# The parts of each level's GEOID, outermost first, as (Census Data API
# level, width): the `in` and `for` clauses of a query for it.
GEOID_PARTS: dict[str, tuple[tuple[str, int], ...]] = {
    'state': (('state', 2),),
    'county': (('state', 2), ('county', 3)),
    'county subdivision': (('state', 2), ('county', 3),
                           ('county subdivision', 5)),
    'tract': (('state', 2), ('county', 3), ('tract', 6)),
    'block group': (('state', 2), ('county', 3), ('tract', 6),
                    ('block group', 1)),
    'place': (('state', 2), ('place', 5)),
    'zip code tabulation area': (('zip code tabulation area', 5),),
    'school district (unified)': (('state', 2),
                                  ('school district (unified)', 5)),
    'school district (elementary)': (('state', 2),
                                     ('school district (elementary)', 5)),
    'school district (secondary)': (('state', 2),
                                    ('school district (secondary)', 5)),
    'congressional district': (('state', 2), ('congressional district', 2)),
    'state legislative district (upper chamber)': (
        ('state', 2), ('state legislative district (upper chamber)', 3)),
    'state legislative district (lower chamber)': (
        ('state', 2), ('state legislative district (lower chamber)', 3)),
    'public use microdata area': (('state', 2),
                                  ('public use microdata area', 5)),
    'metropolitan statistical area/micropolitan statistical area': (
        ('metropolitan statistical area/micropolitan statistical area', 5),),
    'metropolitan division': (
        ('metropolitan statistical area/micropolitan statistical area', 5),
        ('metropolitan division', 5)),
    'combined statistical area': (('combined statistical area', 3),),
    AIANNH: ((AIANNH, 4),),
    AIANNH_RESERVATION: ((AIANNH_RESERVATION, 5),),
    AIANNH_TRUST_LAND: ((AIANNH_TRUST_LAND, 5),),
}

# An equal-area projection (CONUS Albers), for comparing areas and for
# national maps (`uscensus.geo.maps` uses it too).  Albers preserves
# area everywhere, so shares are right outside the contiguous states
# too, though shapes there are distorted.
EQUAL_AREA = 'EPSG:5070'

# The fields to get from TIGERweb: only the geometry is needed besides.
_FIELDS = ('GEOID', 'NAME')

# The columns of `contained_within`'s result.
_COLUMNS = ['GEOID', 'NAME', 'WITHIN', 'SHARE']

# The most codes to list in one Census Data API request for
# `QueryBuilder.set_geo_within`; above it, the request asks for all of
# the enclosing geography's (`*`) and the results are filtered, keeping
# URLs short.
MAX_CODES = 50


# ---------------------------------------------------------------------------
# TIGERweb's features for a level's geographies
# ---------------------------------------------------------------------------

def _where_geoids(level: str, geoids: Iterable[str]) -> str:
    """The TIGERweb condition for geographies of a level by GEOID."""
    # Whole areas' codes are in a field of their own: GEOID is a part's.
    field = 'AIANNH' if level == AIANNH else 'GEOID'
    return '{} IN ({})'.format(
        field, ','.join(f"'{geoid}'" for geoid in geoids))


def _whole(level: str, features: gpd.GeoDataFrame) -> gpd.GeoDataFrame:
    """One feature for each geography of a level, by its GEOID: the
    parts of an American Indian area are joined, with the name of the
    first (its reservation, if it has one).
    """
    if level != AIANNH or features.empty:
        return features
    parts = features.assign(GEOID=features['GEOID'].str[:4],
                            geometry=features.geometry.make_valid())
    return parts.dissolve('GEOID', as_index=False)


# ---------------------------------------------------------------------------
# Checking the request and computing shares
# ---------------------------------------------------------------------------

class _Request:
    """A validated `contained_within` request."""

    def __init__(self, level: str, within: str, geoids: tuple[str, ...],
                 min_share: float) -> None:
        level = LEVEL_ALIASES.get(level, level)
        within = LEVEL_ALIASES.get(within, within)
        for name in (level, within):
            if name not in LAYERS:
                raise ValueError(
                    f'Unsupported geography level {name!r}: expected one of '
                    f'{", ".join(map(repr, LAYERS))}')
        if not geoids:
            raise ValueError(f'No {within} GEOIDs given')
        for geoid in geoids:
            if not re.fullmatch(r'[0-9A-Za-z]+', geoid):
                raise ValueError(f'Invalid GEOID {geoid!r}')
        if not 0 <= min_share <= 1:
            raise ValueError(f'min_share must be from 0 to 1, not {min_share}')
        self.level = level
        self.within = within
        self.geoids = tuple(dict.fromkeys(geoids))
        self.min_share = min_share

    def parent_where(self) -> str:
        return _where_geoids(self.within, self.geoids)

    def check_parents(self, parents: gpd.GeoDataFrame) -> gpd.GeoDataFrame:
        parents = _whole(self.within, parents)
        missing = sorted(set(self.geoids) - set(parents['GEOID']))
        if missing:
            raise ValueError(f'No {self.within} with GEOID {missing} in TIGERweb '
                             'for this vintage')
        return parents.drop_duplicates('GEOID').set_index('GEOID')

    def searches(self, parents: gpd.GeoDataFrame
                 ) -> list[tuple[str, tuple[float, float, float, float],
                                 str | None]]:
        """For each parent, its GEOID, the bounding box to search for
        children in, and the state to limit them to, if any.
        """
        out = []
        for parent_geoid, geometry in parents.geometry.items():
            xmin, ymin, xmax, ymax = (float(v) for v in geometry.bounds)
            out.append((str(parent_geoid), (xmin, ymin, xmax, ymax),
                        self.state_of(str(parent_geoid))))
        return out

    def state_of(self, parent_geoid: str) -> str | None:
        """The state to limit the children to, when both levels nest in
        states.
        """
        nested = (GEOID_PARTS[self.level][0][0] == 'state'
                  and GEOID_PARTS[self.within][0][0] == 'state')
        return parent_geoid[:2] if nested else None

    def whole_where(self, found: list[gpd.GeoDataFrame]) -> list[str]:
        """The conditions to get all of the areas `found` in a bounding
        box, which may have parts outside it.
        """
        codes = sorted({geoid[:4] for frame in found
                        for geoid in frame['GEOID']})
        return [_where_geoids(self.level, codes[start:start + MAX_CODES])
                for start in range(0, len(codes), MAX_CODES)]

    def shares(self, parents: gpd.GeoDataFrame,
               children: dict[str, gpd.GeoDataFrame]) -> pd.DataFrame:
        """Each child's share of its area inside its parent, for the
        children of each parent GEOID in `children`.
        """
        frames = []
        projected = parents.to_crs(EQUAL_AREA)
        for parent_geoid, kids in children.items():
            if kids.empty:
                continue
            kids = _whole(self.level, kids)
            kids = kids.drop_duplicates('GEOID').to_crs(EQUAL_AREA)
            parent = shapely.make_valid(projected.geometry[parent_geoid])
            geometry = shapely.make_valid(kids.geometry.values)
            area = shapely.area(geometry)
            inside = shapely.area(shapely.intersection(geometry, parent))
            # Rounding can make a wholly contained share a hair over 1.
            share = np.minimum(
                np.divide(inside, area, out=np.zeros_like(area),
                          where=area > 0), 1.0)
            frames.append(pd.DataFrame({
                'GEOID': kids['GEOID'].to_numpy(),
                'NAME': kids['NAME'].to_numpy(),
                'WITHIN': parent_geoid,
                'SHARE': share,
            }))
        if not frames:
            return pd.DataFrame(columns=_COLUMNS)
        out = pd.concat(frames, ignore_index=True)
        out = out[(out['SHARE'] > 0) & (out['SHARE'] >= self.min_share)]
        return out.sort_values(['WITHIN', 'GEOID'], ignore_index=True)[_COLUMNS]


def _concat(frames: list[gpd.GeoDataFrame]) -> gpd.GeoDataFrame:
    return gpd.GeoDataFrame(pd.concat(frames, ignore_index=True),
                            crs=frames[0].crs)


def _children(client: httpx.Client, request: _Request, layers: list[Layer],
              bbox: tuple[float, float, float, float],
              state: str | None) -> gpd.GeoDataFrame:
    """The features of a request's level that meet a bounding box."""
    whole = request.level == AIANNH
    found = [query_features(client, layer, bbox=bbox, state=state,
                            fields=_FIELDS, geometry=not whole)
             for layer in layers]
    if whole and (wheres := request.whole_where(found)):
        found = [query_features(client, layer, where=where, fields=_FIELDS)
                 for where in wheres for layer in layers]
    return _concat(found)


async def _achildren(client: httpx.AsyncClient, request: _Request,
                     layers: list[Layer],
                     bbox: tuple[float, float, float, float],
                     state: str | None) -> gpd.GeoDataFrame:
    """See `_children`."""
    whole = request.level == AIANNH
    found = list(await asyncio.gather(*(
        aquery_features(client, layer, bbox=bbox, state=state,
                        fields=_FIELDS, geometry=not whole)
        for layer in layers)))
    if whole and (wheres := request.whole_where(found)):
        found = list(await asyncio.gather(*(
            aquery_features(client, layer, where=where, fields=_FIELDS)
            for where in wheres for layer in layers)))
    return _concat(found)


# ---------------------------------------------------------------------------
# Public functions
# ---------------------------------------------------------------------------

def contained_within(
        client: httpx.Client,
        level: str,
        within: str,
        *geoids: str,
        vintage: int | str = 'current',
        min_share: float = 0.5,
) -> pd.DataFrame:
    """Find the geographies of one level inside others, by area.

    Each geography of `level` that overlaps a `within` geography gets
    its share of area inside it, from TIGERweb's full-resolution
    boundaries; those with at least `min_share` are kept.

    Args:
        client: A sync client from `uscensus.util.make_client`.
        level: The geographies to find, as a Census Data API level, e.g.
            `'tract'`; one of `LAYERS` (or `'zcta'`, for short).
        within: The level of the containing geographies, e.g. `'place'`.
        *geoids: The GEOIDs of the containing geographies, e.g.
            `'4459000'` (Providence, RI).
        vintage: Whose boundaries, as for `uscensus.geo.list_layers`:
            e.g. the year of the data you'll join to.
        min_share: The smallest share of a geography's area inside a
            containing one for it to count: 0.5 (the default) gives each
            geography to the one holding most of it; 1 only wholly
            contained ones (allowing for rounding, use e.g. 0.99); 0
            every one that overlaps.

    Returns:
        A row per geography inside each containing one: `GEOID`,
        `NAME`, `WITHIN` (the containing geography's GEOID) and `SHARE`
        (of its area, land and water, inside it), sorted by `WITHIN` and
        `GEOID`.

    Raises:
        ValueError: An unsupported level, no or invalid GEOIDs,
            `min_share` outside 0 to 1, or a GEOID TIGERweb doesn't have.
        uscensus.geo.TigerWebError: TIGERweb reported an error.

    Example:
        ```python
        inside = contained_within(client, 'tract', 'place', '4459000',
                                  vintage=2023)
        inside[['GEOID', 'SHARE']].head()
        ```
    """
    request = _Request(level, within, geoids, min_share)
    parent_layers = [find_layer(client, name, vintage) for name in LAYERS[request.within]]
    child_layers = [find_layer(client, name, vintage) for name in LAYERS[request.level]]
    parents = request.check_parents(_concat([
        query_features(client, layer, where=request.parent_where(),
                       fields=_FIELDS) for layer in parent_layers]))
    children = {
        parent_geoid: _children(client, request, child_layers, bbox, state)
        for parent_geoid, bbox, state in request.searches(parents)}
    return request.shares(parents, children)


async def acontained_within(
        client: httpx.AsyncClient,
        level: str,
        within: str,
        *geoids: str,
        vintage: int | str = 'current',
        min_share: float = 0.5,
) -> pd.DataFrame:
    """See `contained_within`."""
    request = _Request(level, within, geoids, min_share)
    layers: list[Layer] = await asyncio.gather(*(
        afind_layer(client, name, vintage)
        for name in LAYERS[request.within] + LAYERS[request.level]))
    parent_layers = layers[:len(LAYERS[request.within])]
    child_layers = layers[len(LAYERS[request.within]):]
    parents = request.check_parents(_concat(await asyncio.gather(*(
        aquery_features(client, layer, where=request.parent_where(),
                        fields=_FIELDS) for layer in parent_layers))))
    searches = request.searches(parents)
    found = await asyncio.gather(*(
        _achildren(client, request, child_layers, bbox, state)
        for _, bbox, state in searches))
    children = {
        parent_geoid: features
        for (parent_geoid, _, _), features in zip(searches, found, strict=True)}
    return request.shares(parents, children)


# ---------------------------------------------------------------------------
# Census Data API queries for the geographies found
# ---------------------------------------------------------------------------

def _data_requests(inside: pd.DataFrame, level: str
                   ) -> list[tuple[dict[str, list[str]], list[str]]]:
    """Group `contained_within` results into Census Data API requests:
    (`in` geographies, `for` codes) pairs.

    Geographies sharing their enclosing codes are one request for their
    own codes (`['*']` for too many).  Those whose enclosing codes
    differ only in the innermost (e.g. tracts in several counties of a
    state) are one request for all of them, listing the innermost codes
    (the API allows a list there only with a `for` wildcard), whose
    results `_join_data` filters.
    """
    parts = GEOID_PARTS[level]
    groups: dict[tuple[str, ...], list[str]] = {}
    for geoid in dict.fromkeys(inside['GEOID']):
        if len(geoid) != sum(width for _, width in parts):
            raise ValueError(f'GEOID {geoid!r} is not a {level} GEOID')
        codes, start = [], 0
        for _, width in parts:
            codes.append(geoid[start:start + width])
            start += width
        groups.setdefault(tuple(codes[:-1]), []).append(codes[-1])
    names = [name for name, _ in parts[:-1]]
    # The groups under each outer geography (all but the innermost
    # enclosing code).
    outer: dict[tuple[str, ...], list[tuple[str, ...]]] = {}
    for enclosing in groups:
        outer.setdefault(enclosing[:-1], []).append(enclosing)
    requests = []
    for prefix, members in outer.items():
        geo_in = {name: [code] for name, code in zip(names, prefix,
                                                     strict=False)}
        if len(members) == 1:
            codes = groups[members[0]]
            if names:
                geo_in[names[-1]] = [members[0][-1]]
            requests.append(
                (geo_in, codes if len(codes) <= MAX_CODES else ['*']))
        else:
            geo_in[names[-1]] = [member[-1] for member in members]
            requests.append((geo_in, ['*']))
    return requests


def _join_data(data: pd.DataFrame, inside: pd.DataFrame, level: str
               ) -> pd.DataFrame:
    """Keep the rows of Census Data API results for the geographies
    `inside` holds, adding its `WITHIN` and `SHARE` columns.
    """
    columns = [name for name, _ in GEOID_PARTS[level]]
    missing = [c for c in columns if c not in data.columns]
    if missing:
        raise ValueError(f'Geography columns not in data: {missing}')
    # Summed rather than joined row by row, which fails with no rows.
    key = data[columns[0]].astype(str)
    for column in columns[1:]:
        key = key + data[column].astype(str)
    joined = data.assign(_GEOID=key.to_numpy()).merge(
        inside[['GEOID', 'WITHIN', 'SHARE']].rename(
            columns={'GEOID': '_GEOID'}),
        on='_GEOID', how='inner').drop(columns='_GEOID')
    joined = joined.sort_values(['WITHIN', *columns], ignore_index=True)
    joined.attrs = dict(data.attrs)
    return joined
