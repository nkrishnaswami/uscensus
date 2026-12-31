"""Weights for moving data between geographies that no crosswalk covers.

The Census Bureau's relationship files (`uscensus.geo.get_crosswalk`)
relate census geographies of the 2010 and 2020 censuses.  For other
pairs (school or legislative districts across redistricting,
neighborhoods or service areas drawn locally, or any boundaries without
a relationship file) these functions estimate the share of each source
geography in each target geography:

 * `area_weights`: by the area of each overlap.  It needs only the
   boundaries, but assumes that people are spread evenly over each
   source geography, including any water in it.
 * `population_weights`: by the census population (or housing units)
   of the blocks in each overlap, from TIGERweb's block layers.  It is
   much more accurate where people are spread unevenly (a tract that is
   half town and half farmland), and needs a request for each county
   the sources touch.

The 2020 census's block populations carry the noise its disclosure
avoidance system adds; only state totals were held exact.  They are
still the right weights: there is no exact block population, the
weights add up many blocks (and errors shrink as blocks are added
together), and the Census Bureau tabulates districts and places from
these same counts.  Total housing units per block were held exact, so
`measure='housing units'` gives weights free of that noise, with
housing as a proxy for people.

Both return the columns of a crosswalk (`FROM_GEOID`, `TO_GEOID` and
`WEIGHT`), so `uscensus.geo.apply_crosswalk` moves counts and their
margins of error with them.  The part of a source geography outside
every target is a row with no `TO_GEOID`, so each source's weights add
up to 1, and `apply_crosswalk` drops that part.  Targets should not
overlap one another, or the overlap is counted in each.

Example:
    ```python
    tracts = with_geometry(client, acs_tracts)
    tracts['GEOID'] = geoid(tracts)
    weights = population_weights(client, tracts, districts,
                                 target_geoid='DISTRICT')
    moved = apply_crosswalk(tracts.drop(columns='geometry'), weights,
                            counts=['B01003_001E'], moes=['B01003_001M'])
    ```
"""
import asyncio
from collections.abc import Sequence

import geopandas as gpd
import httpx
import numpy as np
import pandas as pd
import shapely

from uscensus.geo.assignments import (
    MEASURES,
    _check_controls,
    _control_keys,
    _control_level,
    _scaled,
    aget_block_assignments,
    get_block_assignments,
)
from uscensus.geo.containment import EQUAL_AREA
from uscensus.geo.crosswalk import _with_remainder
from uscensus.geo.tigerweb import (
    _with_geoid,
    afind_layer,
    aquery_features,
    find_layer,
    query_features,
)

# The censuses whose TIGERweb services have block layers with
# populations and housing units.
CENSUS_YEARS = (2010, 2020)

# How far (in degrees, about 100 meters) to simplify county boundaries
# when finding the counties the sources touch: only whether they
# overlap matters, and full-resolution counties are large.
_COUNTY_SIMPLIFY = 0.001


# ---------------------------------------------------------------------------
# Checking the boundaries
# ---------------------------------------------------------------------------

def _valid(geometry: np.ndarray) -> np.ndarray:
    """Valid geometries, with a missing one as an empty polygon."""
    geometry = geometry.copy()
    geometry[shapely.is_missing(geometry)] = shapely.Polygon()
    return shapely.make_valid(geometry)


class _Shapes:
    """One side's GEOIDs and boundaries, valid and in `EQUAL_AREA`."""

    def __init__(self, gdf: gpd.GeoDataFrame, column: str,
                 what: str) -> None:
        if not isinstance(gdf, gpd.GeoDataFrame):
            raise TypeError(f'The {what} must be a GeoDataFrame, not '
                            f'{type(gdf).__name__}')
        if gdf.crs is None:
            raise ValueError(f'The {what} have no coordinate reference '
                             'system')
        # What the shapes are, unless they are identified otherwise.
        self.attrs = {key: gdf.attrs[key] for key in ('level', 'vintage')
                      if column == 'GEOID' and gdf.attrs.get(key)}
        try:
            gdf = _with_geoid(gdf, column)
        except ValueError as e:
            raise ValueError(f'The {what} have no column {column!r}: {e}'
                             ) from e
        ids = gdf[column].astype(str)
        repeated = sorted(ids[ids.duplicated()].unique())
        if repeated:
            raise ValueError(f'The {what} repeat GEOIDs: {repeated[:10]}')
        self.ids = ids.to_numpy()
        self.geometry = _valid(gdf.geometry.to_crs(EQUAL_AREA).to_numpy())
        # For TIGERweb, which takes longitude and latitude.
        self.lonlat = _valid(gdf.geometry.to_crs('EPSG:4326').to_numpy())

    def subset(self, keep: np.ndarray) -> '_Shapes':
        copy = object.__new__(_Shapes)
        copy.ids = self.ids[keep]
        copy.geometry = self.geometry[keep]
        copy.lonlat = self.lonlat[keep]
        copy.attrs = self.attrs
        return copy


def _area_pieces(src: _Shapes, dst: _Shapes) -> pd.DataFrame:
    """The area of each overlap of a source and a target, in square
    meters.
    """
    source, target = shapely.STRtree(dst.geometry).query(
        src.geometry, predicate='intersects')
    part = shapely.area(shapely.intersection(src.geometry[source],
                                             dst.geometry[target]))
    pieces = pd.DataFrame({'FROM_GEOID': src.ids[source],
                           'TO_GEOID': dst.ids[target], 'AREA_PART': part})
    return pieces[pieces['AREA_PART'] > 0]


def _area_weighted(src: _Shapes, dst: _Shapes) -> pd.DataFrame:
    pieces = _area_pieces(src, dst)
    area = pd.Series(shapely.area(src.geometry), index=src.ids)
    pieces['WEIGHT'] = pieces['AREA_PART'] / pieces['FROM_GEOID'].map(area)
    return pieces


def _complete(pieces: pd.DataFrame, ids: np.ndarray, attrs: dict,
              columns: list[str]) -> pd.DataFrame:
    """Weights for every source: rounding can make a whole share a hair
    over 1, and a source outside every target goes wholly to none.
    `attrs` describe the targets, for `apply_crosswalk`.
    """
    pieces = pieces.assign(WEIGHT=np.minimum(pieces['WEIGHT'], 1.0))
    missing = sorted(set(ids) - set(pieces['FROM_GEOID']))
    nowhere = pd.DataFrame({'FROM_GEOID': missing, 'TO_GEOID': None,
                            'WEIGHT': 0.0})
    frames = [frame for frame in (pieces, nowhere) if not frame.empty]
    if not frames:
        return pd.DataFrame(columns=columns)
    weights = _with_remainder(pd.concat(frames, ignore_index=True))[columns]
    weights.attrs = dict(attrs)
    return weights


# ---------------------------------------------------------------------------
# Population weights
# ---------------------------------------------------------------------------

class _Population:
    """A checked `population_weights` request, and the weights from the
    blocks it fetches.
    """

    def __init__(self, source: gpd.GeoDataFrame, target: gpd.GeoDataFrame,
                 year: int, measure: str, source_geoid: str,
                 target_geoid: str, controls: pd.Series | None) -> None:
        if year not in CENSUS_YEARS:
            raise ValueError(f'No block populations for {year}: use one of '
                             f'{CENSUS_YEARS}')
        if measure not in MEASURES:
            raise ValueError(f'Unknown measure {measure!r}: use one of '
                             f'{list(MEASURES)}')
        self.controls = _check_controls(controls)
        self.control_level = _control_level(self.controls)
        self.src = _Shapes(source, source_geoid, 'sources')
        self.dst = _Shapes(target, target_geoid, 'targets')
        self.year = year
        self.field, self.column = MEASURES[measure]
        self.empty = not len(self.src.ids)
        bounds = (0.0,) * 4 if self.empty else (
            float(v) for v in shapely.total_bounds(self.src.lonlat))
        xmin, ymin, xmax, ymax = bounds
        self.bbox = (xmin, ymin, xmax, ymax)

    def counties(self, counties: gpd.GeoDataFrame) -> list[str]:
        """The GEOIDs of the counties that the sources overlap, of
        those in the sources' bounding box.
        """
        if counties.empty:
            return []
        hits, _ = shapely.STRtree(self.src.lonlat).query(
            counties.geometry.to_numpy(), predicate='intersects')
        return sorted(set(counties['GEOID'].iloc[np.unique(hits)]))

    def fields(self) -> tuple[str, ...]:
        return ('GEOID', self.field, 'INTPTLAT', 'INTPTLON')

    def cousub_states(self, counties: list[str]) -> list[str]:
        """The states whose county subdivision assignments the controls
        need.
        """
        if self.control_level != 'county subdivision':
            return []
        return sorted({county[:2] for county in counties})

    def weights(self, blocks: Sequence[pd.DataFrame],
                cousubs: Sequence[pd.DataFrame] = ()) -> pd.DataFrame:
        frames = [b for b in blocks if not b.empty]
        found = (pd.concat(frames, ignore_index=True).drop_duplicates('GEOID')
                 if frames else pd.DataFrame(columns=list(self.fields())))
        values = pd.to_numeric(found[self.field]).fillna(0).to_numpy(float)
        if self.controls is not None:
            assigned = pd.concat(cousubs) if cousubs else None
            keys = _control_keys(found['GEOID'].astype(str),
                                 self.control_level, assigned)
            values = _scaled(keys, values, self.controls)
        points = gpd.GeoSeries(
            shapely.points(pd.to_numeric(found['INTPTLON']).to_numpy(float),
                           pd.to_numeric(found['INTPTLAT']).to_numpy(float)),
            crs='EPSG:4326').to_crs(EQUAL_AREA).to_numpy()
        # Each block, by its internal point, in the sources and targets
        # that contain it.
        block, source = shapely.STRtree(self.src.geometry).query(
            points, predicate='within')
        in_sources = pd.DataFrame({'BLOCK': block,
                                   'FROM_GEOID': self.src.ids[source],
                                   'VALUE': values[block]})
        block, target = shapely.STRtree(self.dst.geometry).query(
            points, predicate='within')
        in_targets = pd.DataFrame({'BLOCK': block,
                                   'TO_GEOID': self.dst.ids[target]})
        pieces = in_sources.merge(in_targets, how='left', on='BLOCK').groupby(
            ['FROM_GEOID', 'TO_GEOID'], dropna=False, sort=False)[
            'VALUE'].sum().rename(self.column).reset_index()
        totals = in_sources.groupby('FROM_GEOID')['VALUE'].sum()
        total = pieces['FROM_GEOID'].map(totals)
        pieces['WEIGHT'] = pieces[self.column] / total
        pieces = pieces[total > 0]
        # A source with no people (or housing units), or no blocks, is
        # split by area.
        empty = ~np.isin(self.src.ids, totals[totals > 0].index)
        by_area = _area_weighted(self.src.subset(empty), self.dst).drop(
            columns='AREA_PART').assign(**{self.column: 0.0})
        frames = [frame for frame in (pieces, by_area) if not frame.empty]
        combined = (pd.concat(frames, ignore_index=True) if frames
                    else pd.DataFrame(columns=['FROM_GEOID', 'TO_GEOID',
                                               self.column, 'WEIGHT']))
        return _complete(combined, self.src.ids, self.dst.attrs,
                         ['FROM_GEOID', 'TO_GEOID', self.column, 'WEIGHT'])


# ---------------------------------------------------------------------------
# Public functions
# ---------------------------------------------------------------------------

def area_weights(
        source: gpd.GeoDataFrame,
        target: gpd.GeoDataFrame,
        *,
        source_geoid: str = 'GEOID',
        target_geoid: str = 'GEOID',
) -> pd.DataFrame:
    """Weights for moving data from one set of geographies to another by
    the area of each overlap.

    Areas are measured in an equal-area projection (`EQUAL_AREA`).  Each
    source's weight for a target is the share of the source's area in
    it, which assumes that what is counted is spread evenly over the
    source.  That is seldom true of people, so prefer
    `population_weights` for counts of people or housing; remove water
    first (`uscensus.geo.erase_water`) for coastal geographies.

    Args:
        source: The geographies to move data from, with boundaries in
            any coordinate reference system.
        target: The geographies to move data to.
        source_geoid: The column of `source` identifying each geography.
            If it has no `GEOID` column, `uscensus.geo.geoid` makes one.
        target_geoid: The column of `target` identifying each geography.
            If it has no `GEOID` column, `uscensus.geo.geoid` makes one.

    Returns:
        A crosswalk for `uscensus.geo.apply_crosswalk`: `FROM_GEOID`,
        `TO_GEOID`, `AREA_PART` (the overlap's area in square meters)
        and `WEIGHT`, with a row without `TO_GEOID` for the part of a
        source outside every target.

    Raises:
        TypeError: `source` or `target` is not a GeoDataFrame.
        ValueError: Either has no coordinate reference system, lacks its
            GEOID column, or repeats a GEOID.

    Example:
        ```python
        weights = area_weights(tracts, neighborhoods, target_geoid='NAME')
        moved = apply_crosswalk(tracts.drop(columns='geometry'), weights,
                                counts=['B25001_001E'])
        ```
    """
    src = _Shapes(source, source_geoid, 'sources')
    dst = _Shapes(target, target_geoid, 'targets')
    return _complete(_area_weighted(src, dst), src.ids, dst.attrs,
                     ['FROM_GEOID', 'TO_GEOID', 'AREA_PART', 'WEIGHT'])


def population_weights(
        client: httpx.Client,
        source: gpd.GeoDataFrame,
        target: gpd.GeoDataFrame,
        *,
        year: int = 2020,
        measure: str = 'population',
        source_geoid: str = 'GEOID',
        target_geoid: str = 'GEOID',
        controls: pd.Series | None = None,
) -> pd.DataFrame:
    """Weights for moving data from one set of geographies to another by
    the census population (or housing units) of the blocks in each
    overlap.

    Each census block counts wholly in the source and target that
    contain its internal point, so blocks are the resolution: weights
    between geographies made of whole blocks of `year`'s census (e.g.
    its tracts) are exact, and others are close.  A source with no
    population (or no blocks) is split by area, as `area_weights` does.

    The boundaries can come from `uscensus.geo.query_features`, or from a
    GeoJSON, TopoJSON or shapefile read with `geopandas.read_file`.  If
    the file does not record a coordinate reference system, as TopoJSON
    does not, set it with `set_crs`.

    The blocks come from TIGERweb's block layer for `year`'s census, one
    county at a time (about 10 MB for the largest), for the counties the
    sources overlap.  Use the census nearest the data's year.

    For a year between censuses, `controls` scales each county's (or
    county subdivision's) blocks to the Population Estimates Program's
    estimate of its population (or housing units) for that year.  Every
    block in a county is scaled by the same factor, so county controls
    change only the weights of sources that span counties (states,
    metropolitan areas, districts or ZCTAs that cross county lines);
    county subdivision controls, from the 2020 block assignment files,
    also capture growth that differs within a county.
    The estimates are in the Census Data API: `pep/charv` (counties from
    2020, vintage 2023 and later), and `pep/population` (vintages 2015
    to 2019) or `pep/charagegroups` for the 2010s.

    Args:
        client: The client to query TIGERweb with.
        source: The geographies to move data from, with boundaries in
            any coordinate reference system.
        target: The geographies to move data to.
        year: The census whose blocks to use: 2010 or 2020.
        measure: `'population'` or `'housing units'` (for data about
            housing, such as home values).
        source_geoid: The column of `source` identifying each geography.
            If it has no `GEOID` column, `uscensus.geo.geoid` makes one.
        target_geoid: The column of `target` identifying each geography.
            If it has no `GEOID` column, `uscensus.geo.geoid` makes one.
        controls: Optional totals for the data's year, indexed by
            5-digit county or 10-digit county subdivision GEOIDs.
            Geographies without one (logged as a warning) keep their
            census counts.

    Returns:
        A crosswalk for `uscensus.geo.apply_crosswalk`: `FROM_GEOID`,
        `TO_GEOID`, `POPULATION` (or `HOUSING_UNITS`) in the overlap,
        scaled to `controls` if given, and `WEIGHT`, with a row without
        `TO_GEOID` for the part of a source outside every target.

    Raises:
        TypeError: `source` or `target` is not a GeoDataFrame, or
            `controls` is not a Series.
        ValueError: Either has no coordinate reference system, lacks its
            GEOID column, or repeats a GEOID; `year` or `measure` is not
            supported; or `controls` is not indexed by county or county
            subdivision GEOIDs.
        uscensus.util.CensusError: TIGERweb could not be reached or
            refused the request.

    Example:
        ```python
        weights = population_weights(client, tracts, districts,
                                     target_geoid='DISTRICT')
        moved = apply_crosswalk(tracts.drop(columns='geometry'), weights,
                                counts=['B01003_001E'],
                                moes=['B01003_001M'])
        ```

        With county estimates for 2024, from a `QueryBuilder` result
        for `pep/charv`:

        ```python
        controls = estimates.set_index(estimates.state + estimates.county)['POP']
        weights = population_weights(client, metros, districts,
                                     controls=controls)
        ```
    """
    request = _Population(source, target, year, measure, source_geoid,
                          target_geoid, controls)
    if request.empty:
        return request.weights([])
    counties = query_features(client, 'Counties', vintage=year,
                              bbox=request.bbox, fields=('GEOID',),
                              simplify=_COUNTY_SIMPLIFY)
    layer = find_layer(client, 'Census Blocks', vintage=year)
    touched = request.counties(counties)
    blocks = [query_features(client, layer, state=county[:2],
                             county=county[2:], fields=request.fields(),
                             geometry=False)
              for county in touched]
    cousubs = [get_block_assignments(client, 'county subdivision', state=s)
               for s in request.cousub_states(touched)]
    return request.weights(blocks, cousubs)


async def apopulation_weights(
        client: httpx.AsyncClient,
        source: gpd.GeoDataFrame,
        target: gpd.GeoDataFrame,
        *,
        year: int = 2020,
        measure: str = 'population',
        source_geoid: str = 'GEOID',
        target_geoid: str = 'GEOID',
        controls: pd.Series | None = None,
) -> pd.DataFrame:
    """See `population_weights`."""
    request = _Population(source, target, year, measure, source_geoid,
                          target_geoid, controls)
    if request.empty:
        return request.weights([])
    counties = await aquery_features(client, 'Counties', vintage=year,
                                     bbox=request.bbox, fields=('GEOID',),
                                     simplify=_COUNTY_SIMPLIFY)
    layer = await afind_layer(client, 'Census Blocks', vintage=year)
    touched = request.counties(counties)
    blocks, cousubs = await asyncio.gather(
        asyncio.gather(*(
            aquery_features(client, layer, state=county[:2],
                            county=county[2:], fields=request.fields(),
                            geometry=False)
            for county in touched)),
        asyncio.gather(*(
            aget_block_assignments(client, 'county subdivision', state=s)
            for s in request.cousub_states(touched))))
    return request.weights(blocks, cousubs)
