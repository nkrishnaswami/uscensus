"""Crosswalks between 2010 and 2020 census geographies, and moving data
from one census's geographies to the other's.

Tracts, block groups, county subdivisions, places and ZCTAs were
redrawn for the 2020 census, so data on 2010 geographies (e.g. the ACS
through 2019) doesn't join to data on 2020 geographies.  A crosswalk
says how much of each source geography is in each target geography:

 * `get_crosswalk`: the weights, by land area from the Census Bureau's
   relationship files, or (for tracts and block groups) by population,
   splitting each block's census population by land among the blocks
   it became.
 * `assignment_crosswalk`: a crosswalk from a table that assigns each
   source geography to one area, such as a city's list of the tracts in
   each of its neighborhoods.
 * `chain_crosswalks`: one crosswalk from several that follow one
   another.
 * `apply_crosswalk`: move data with a crosswalk, splitting count
   columns by the weights and adding them up.

Population weights are better where people are unevenly spread (a tract
that's half town and half farmland), and need a block-level Census Data
API query for each county; land weights need only the relationship
file.  Check which census's geographies your data uses: the ACS changed
from 2010 to 2020 geographies around 2020, at different times for
different products.

`get_crosswalk` has an async twin, `aget_crosswalk`, which queries the
counties concurrently.
"""
import asyncio
import logging
from collections.abc import Iterable, Sequence
from functools import reduce
from typing import Any

import httpx
import numpy as np
import pandas as pd

from uscensus.geo.codes import _aget_table, _get_table
from uscensus.geo.containment import GEOID_PARTS, LEVEL_ALIASES
from uscensus.geo.tigerweb import _STATE_FIPS, _state_code, _with_geoid
from uscensus.util.webcache import afetch, fetch

_logger = logging.getLogger(__name__)

RELATIONSHIP_URL = 'https://www2.census.gov/geo/docs/maps-data/data/rel2020/'

# Each geography's relationship-file folder and name in the files; the
# Census Data API's names, and 'zcta' for short.
_LEVELS = {
    'tract': ('tract', 'TRACT'),
    'block group': ('blkgrp', 'BLKGRP'),
    'county subdivision': ('cousub', 'COUSUB'),
    'place': ('place', 'PLACE'),
    'zip code tabulation area': ('zcta520', 'ZCTA5'),
    'zcta': ('zcta520', 'ZCTA5'),
}

# The geographies made of whole blocks, with the length of their GEOIDs
# (state, county, tract and the block's first digit for block groups),
# which population weights need.
_BLOCK_PREFIX = {'tract': 11, 'block group': 12}

# The block populations: each census's redistricting data.
_POPULATION = {
    2010: ('https://api.census.gov/data/2010/dec/pl', 'P001001'),
    2020: ('https://api.census.gov/data/2020/dec/pl', 'P1_001N'),
}

# Weights below this are rounding, not territory.
_TOLERANCE = 1e-9

_COLUMNS = ['FROM_GEOID', 'TO_GEOID', 'AREALAND_PART', 'WEIGHT']

# Census Data API columns that identify a geography rather than describe
# it.  Like the geography code columns, they are kept only for a target
# with its source's GEOID, since a renamed geography's would be stale.
_IDENTIFIERS = ('GEO_ID', 'ucgid')

# The `attrs` that describe the geographies, which a crosswalk changes.
_GEOGRAPHY_ATTRS = ('geography', 'level', 'vintage')


# ---------------------------------------------------------------------------
# Arguments
# ---------------------------------------------------------------------------

class _Request:
    """The checked arguments of `get_crosswalk`."""

    def __init__(
            self,
            level: str,
            from_year: int,
            to_year: int,
            weight: str,
            state: str | None,
    ) -> None:
        if level not in _LEVELS:
            raise ValueError(f'Invalid geography {level!r}: expected one of '
                             f'{", ".join(map(repr, _LEVELS))}')
        if {from_year, to_year} != {2010, 2020}:
            raise ValueError('Crosswalks are between 2010 and 2020 '
                             f'geographies, not {from_year} and {to_year}')
        if weight not in ('land', 'population'):
            raise ValueError(f"Invalid weight {weight!r}: expected 'land' or "
                             "'population'")
        if weight == 'population' and level not in _BLOCK_PREFIX:
            raise ValueError('Population weights are only for tracts and '
                             'block groups, which are made of whole blocks')
        self.folder, self.name = _LEVELS[level]
        if state is not None and self.folder == 'zcta520':
            raise ValueError('ZCTAs cross state lines, so there is no '
                             'state relationship file for them')
        self.level = level
        # What the crosswalk's targets are, for `apply_crosswalk`.
        self.attrs: dict[Any, Any] = {
            'level': LEVEL_ALIASES.get(level, level), 'vintage': to_year}
        self.weight = weight
        self.state = None if state is None else _state_code(state)
        self.src, self.dst = (('10', '20') if from_year == 2010
                              else ('20', '10'))
        self.from_year = from_year

    def level_url(self) -> str:
        if self.folder == 'zcta520':
            return f'{RELATIONSHIP_URL}zcta520/tab20_zcta510_zcta520_natl.txt'
        code = self.folder
        where = 'natl' if self.state is None else f'st{self.state}'
        return (f'{RELATIONSHIP_URL}{self.folder}/'
                f'tab20_{code}20_{code}10_{where}.txt')

    def block_urls(self) -> list[str]:
        states = (sorted(set(_STATE_FIPS.values())) if self.state is None
                  else [self.state])
        return [f'{RELATIONSHIP_URL}t10t20/TAB2010_TAB2020_ST{s}.zip'
                for s in states]


# ---------------------------------------------------------------------------
# Weights
# ---------------------------------------------------------------------------

def _shares(
        df: pd.DataFrame,
        by: str,
        parts: Sequence[str],
        totals: Sequence[str | None],
) -> pd.Series:
    """Each row's share of its `by` group: of the first of `parts` whose
    total is positive, over that total (a column, or the group's sum for
    None), or equal shares if none is.
    """
    shares = pd.Series(np.nan, index=df.index)
    groups = df.groupby(by, sort=False)
    for part, total in zip(parts, totals):
        denominator = (groups[part].transform('sum') if total is None
                       else df[total])
        shares = shares.fillna(df[part] / denominator.where(denominator > 0))
    return shares.fillna(1 / groups[by].transform('size'))


def _with_remainder(df: pd.DataFrame) -> pd.DataFrame:
    """Put the part of each source geography that the weights don't
    place in its row without a TO_GEOID, and drop rows that carry
    nothing.
    """
    placed = df.groupby('FROM_GEOID', sort=False)['WEIGHT'].sum()
    rest = 1 - placed[placed < 1 - _TOLERANCE]
    remainder = pd.DataFrame({'FROM_GEOID': rest.index, 'TO_GEOID': None,
                              'WEIGHT': rest.to_numpy()})
    columns = [c for c in ('AREALAND_PART', 'AREA_PART', 'POPULATION',
                           'HOUSING_UNITS', 'WEIGHT')
               if c in df]
    df = pd.concat([df, remainder], ignore_index=True).groupby(
        ['FROM_GEOID', 'TO_GEOID'], dropna=False, sort=False)[columns].sum(
        min_count=1).reset_index()
    df = df[df['WEIGHT'] > _TOLERANCE]
    return df.sort_values(['FROM_GEOID', 'TO_GEOID'],
                          na_position='last').reset_index(drop=True)


def _land_weights(raw: pd.DataFrame, request: _Request) -> pd.DataFrame:
    name, src, dst = request.name, request.src, request.dst
    raw = raw[raw[f'GEOID_{name}_{src}'] != '']
    df = pd.DataFrame({
        'FROM_GEOID': raw[f'GEOID_{name}_{src}'],
        'TO_GEOID': raw[f'GEOID_{name}_{dst}'].replace('', None),
        'AREALAND_PART': pd.to_numeric(raw['AREALAND_PART']),
        'AREAWATER_PART': pd.to_numeric(raw['AREAWATER_PART']),
        'AREALAND': pd.to_numeric(raw[f'AREALAND_{name}_{src}']),
        'AREAWATER': pd.to_numeric(raw[f'AREAWATER_{name}_{src}']),
    })
    if request.state is not None:
        df = df[df['FROM_GEOID'].str[:2] == request.state]
    df = df.groupby(['FROM_GEOID', 'TO_GEOID'], dropna=False, sort=False).agg(
        AREALAND_PART=('AREALAND_PART', 'sum'),
        AREAWATER_PART=('AREAWATER_PART', 'sum'),
        AREALAND=('AREALAND', 'first'),
        AREAWATER=('AREAWATER', 'first'),
    ).reset_index()
    # A geography that's all water is split by water.
    df['WEIGHT'] = _shares(df, 'FROM_GEOID',
                           ['AREALAND_PART', 'AREAWATER_PART'],
                           ['AREALAND', 'AREAWATER'])
    df = _with_remainder(df)[_COLUMNS]
    df.attrs = request.attrs.copy()
    return df


def _block_pieces(raws: list[pd.DataFrame], request: _Request) -> pd.DataFrame:
    """Each piece of a source block in a target block, from the block
    relationship files.
    """
    years = {'10': '2010', '20': '2020'}
    src, dst = years[request.src], years[request.dst]
    raw = pd.concat(raws, ignore_index=True)

    def block(year: str) -> pd.Series:
        return (raw[f'STATE_{year}'] + raw[f'COUNTY_{year}']
                + raw[f'TRACT_{year}'] + raw[f'BLK_{year}'])

    pieces = pd.DataFrame({
        'FROM_BLOCK': block(src),
        'TO_BLOCK': block(dst),
        'AREALAND_PART': pd.to_numeric(raw['AREALAND_INT']),
        'AREAWATER_PART': pd.to_numeric(raw['AREAWATER_INT']),
        'AREALAND': pd.to_numeric(raw[f'AREALAND_{src}']),
        'AREAWATER': pd.to_numeric(raw[f'AREAWATER_{src}']),
    })
    # A state's file has the pieces of its target-year blocks, some of
    # them in source-year blocks of another state, and the national
    # crosswalk reads every state's.
    pieces = pieces.drop_duplicates(['FROM_BLOCK', 'TO_BLOCK'])
    if request.state is not None:
        pieces = pieces[pieces['FROM_BLOCK'].str[:2] == request.state]
    return pieces.reset_index(drop=True)


def _counties(pieces: pd.DataFrame) -> list[tuple[str, str]]:
    """The (state, county) of every source block."""
    codes = pieces['FROM_BLOCK'].str[:5].drop_duplicates().sort_values()
    return [(c[:2], c[2:]) for c in codes]


def _population_params(year: int, county: tuple[str, str]) -> dict:
    _, variable = _POPULATION[year]
    return {'get': variable, 'for': 'block:*',
            'in': f'state:{county[0]} county:{county[1]}'}


def _block_population(response: httpx.Response) -> pd.Series:
    """A county's block populations, by block GEOID."""
    rows = response.json() if response.content else [[]]
    header, data = rows[0], rows[1:]
    df = pd.DataFrame(data, columns=header)
    if df.empty:
        return pd.Series(dtype=float)
    geoid = df['state'] + df['county'] + df['tract'] + df['block']
    return pd.Series(pd.to_numeric(df[header[0]]).to_numpy(),
                     index=geoid.to_numpy(), dtype=float)


def _population_weights(
        pieces: pd.DataFrame,
        population: pd.Series,
        request: _Request,
) -> pd.DataFrame:
    prefix = _BLOCK_PREFIX[request.level]
    # Split each block's people by the land in each piece (by water for
    # a block that's all water).
    share = _shares(pieces, 'FROM_BLOCK', ['AREALAND_PART', 'AREAWATER_PART'],
                    ['AREALAND', 'AREAWATER'])
    pieces = pieces.assign(
        POPULATION=pieces['FROM_BLOCK'].map(population).fillna(0) * share,
        FROM_GEOID=pieces['FROM_BLOCK'].str[:prefix],
        TO_GEOID=pieces['TO_BLOCK'].str[:prefix])
    df = pieces.groupby(['FROM_GEOID', 'TO_GEOID'], sort=False)[
        ['POPULATION', 'AREALAND_PART', 'AREAWATER_PART']].sum().reset_index()
    people = population.groupby(population.index.str[:prefix]).sum()
    df['FROM_POPULATION'] = df['FROM_GEOID'].map(people)
    # A geography without people is split by land, or water.
    df['WEIGHT'] = _shares(
        df, 'FROM_GEOID', ['POPULATION', 'AREALAND_PART', 'AREAWATER_PART'],
        ['FROM_POPULATION', None, None])
    df = _with_remainder(df)[['FROM_GEOID', 'TO_GEOID', 'AREALAND_PART',
                              'POPULATION', 'WEIGHT']]
    df.attrs = request.attrs.copy()
    return df


# ---------------------------------------------------------------------------
# Applying a crosswalk
# ---------------------------------------------------------------------------

def _by_columns(by: str | Sequence[str]) -> list[str]:
    return [by] if isinstance(by, str) else list(by)


def _codes(column: pd.Series) -> pd.Series:
    """Codes as strings, with blank ones missing.  Whole numbers that
    missing values made floating point are written without a decimal
    point.
    """
    # As objects first, since categories are not converted.
    codes = pd.Series(column.to_numpy(dtype=object)).convert_dtypes().astype(
        'string').str.strip()
    return codes.mask(codes == '').astype(object)


def assignment_crosswalk(
        assignments: pd.DataFrame,
        source: str,
        target: str,
        *,
        sources: Iterable[str] | None = None,
        missing: str | Iterable[str] = (),
) -> pd.DataFrame:
    """Make a crosswalk from a table that assigns each source geography
    to one target area.

    Many local areas are made of whole census geographies: New York
    City's Neighborhood Tabulation Areas, for example, are groups of
    census tracts.  Data for them is the sum of their parts, so each
    source goes wholly to its target.  For areas that divide tracts, as
    Houston's super neighborhoods do, use
    `uscensus.geo.population_weights` with their boundaries instead.

    The assignments must be of the same census's geographies as the
    data: tracts, for example, were redrawn for 2020 (see
    `uscensus.geo.census_geography`).

    Args:
        assignments: A table with a row for each source geography.
        source: The column of the sources' GEOIDs, as strings.
        target: The column of the targets' codes.  Sources whose code is
            missing or blank belong to no target.  Check whether the
            table uses some other code for that, and give it as
            `missing`.
        sources: The GEOIDs of all the sources in the data, e.g.
            `geoid(df)`.  Those without an assignment are listed as in no
            target, so that `apply_crosswalk` drops them, and logged as a
            warning: check that they are ones that you expect, since
            assignments of another census's geographies would leave out
            the ones that changed.  Without `sources`, `apply_crosswalk`
            passes them through unchanged, among the targets, so give
            it unless `assignments` lists every geography in the data.
        missing: The code or codes in `target` that mean "in no target",
            which would otherwise be a target of their own.  In
            `uscensus.lodes.get_lodes_crosswalk`, these are all nines,
            e.g. `'9999999'` for blocks outside every place.

    Returns:
        A crosswalk for `apply_crosswalk`: `FROM_GEOID`, `TO_GEOID` and
        `WEIGHT` (always 1), with no `TO_GEOID` for sources in no target.

    Raises:
        TypeError: The GEOIDs are not strings (as numbers, they lose
            their leading zeros), or `sources` is a single string.
        ValueError: A column is missing, a row has no source GEOID, a
            source is assigned to more than one target, or none of
            `sources` is in `assignments`.

    Example:
        ```python
        tracts = query_features(client, tracts_url, geometry=False)
        crosswalk = assignment_crosswalk(tracts, 'GEOID', 'NTA2020',
                                         sources=geoid(data))
        neighborhoods = apply_crosswalk(data, crosswalk,
                                        counts=['B01003_001E'],
                                        moes=['B01003_001M'])
        ```
    """
    absent = [c for c in (source, target) if c not in assignments.columns]
    if absent:
        raise ValueError(f'Columns missing from assignments: {absent}')
    geoids = assignments[source]
    if geoids.isna().any():
        raise ValueError(f'Some rows of assignments have no {source!r}')
    if isinstance(sources, str):
        raise TypeError('sources must be a collection of GEOIDs, not a string')
    listed = [] if sources is None else list(dict.fromkeys(sources))
    if not all(isinstance(g, str) for g in (*geoids, *listed)):
        raise TypeError('The GEOIDs of the sources must be strings: numbers '
                        'lose their leading zeros')
    codes = _codes(assignments[target])
    codes = codes.mask(codes.isin(
        [missing] if isinstance(missing, str) else list(missing)))
    crosswalk = pd.DataFrame({
        'FROM_GEOID': geoids.astype(object).str.strip().to_numpy(dtype=object),
        'TO_GEOID': codes.to_numpy(dtype=object),
    }).drop_duplicates()
    repeated = crosswalk.loc[crosswalk['FROM_GEOID'].duplicated(),
                             'FROM_GEOID'].unique()
    if len(repeated):
        raise ValueError(
            'Some sources are assigned to more than one target, e.g. '
            f'{sorted(repeated)[:3]}; a crosswalk that splits them needs '
            'weights, e.g. from population_weights')
    assigned = set(crosswalk['FROM_GEOID'])
    others = [g for g in listed if g not in assigned]
    if others and len(others) == len(listed):
        raise ValueError(
            f'None of the sources is in assignments: e.g. {others[0]!r}, where '
            f'assignments have {next(iter(crosswalk["FROM_GEOID"]), None)!r}')
    if others:
        _logger.warning('%d of %d sources have no assignment, so belong to no '
                        'target, e.g. %s', len(others), len(listed), others[:3])
    crosswalk = pd.concat([crosswalk, pd.DataFrame(
        {'FROM_GEOID': others, 'TO_GEOID': None}, dtype=object)],
        ignore_index=True)
    crosswalk['TO_GEOID'] = crosswalk['TO_GEOID'].where(
        crosswalk['TO_GEOID'].notna(), None)
    crosswalk['WEIGHT'] = 1.0
    return crosswalk


def _check_unique(df: pd.DataFrame, geoid: str, by: Sequence[str]) -> None:
    """Refuse data with several rows for a geography, e.g. one for each
    variable, which would be added up as if they were parts of it, unless
    the columns `by` tell them apart."""
    if geoid in by:
        raise ValueError(f'Leave {geoid!r} out of by: rows are always moved by '
                         'geography')
    missing = [column for column in by if column not in df.columns]
    if missing:
        raise ValueError(f'Columns in by missing from df: {missing}')
    known = df.loc[df[geoid].notna(), [geoid, *by]]
    repeated = known.loc[known.duplicated(), geoid].unique()
    if len(repeated):
        raise ValueError(
            'df has more than one row for some geographies, e.g. '
            f'{sorted(map(str, repeated))[:3]}.  If the rows are different '
            "variables, pass the column that tells them apart, e.g. "
            "by='VARIABLE'; if they are parts of the geography, add them "
            'up first')


def apply_crosswalk(
        df: pd.DataFrame,
        crosswalk: pd.DataFrame,
        *,
        geoid: str = 'GEOID',
        counts: Sequence[str] = (),
        moes: Sequence[str] = (),
        by: str | Sequence[str] = (),
        level: str | None = None,
        vintage: int | None = None,
) -> pd.DataFrame:
    """Move data to a crosswalk's target geographies.

    Each row's `counts` (as numbers) are split among its target
    geographies by the crosswalk's weights and added up for each
    target.  The part of a
    geography that goes to no target (e.g. outside every 2020 place) is
    dropped.  Rows whose geography isn't in the crosswalk pass through.

    Margins of error of counts (`moes`) are moved as the ACS handbook
    combines them for a sum (chapter 8, formula 1): each is multiplied by
    its weight, and a target's margin is the square root of the sum of
    their squares.  This treats the weights as exact and the source
    geographies' estimates as independent, so it understates the
    uncertainty somewhat; the Census Bureau publishes no better method
    for estimates moved between geographies.

    Only counts can be split and added up.  Recompute rates, shares and
    medians from moved counts, or leave them: the other columns are kept
    only for a target that's one whole source geography, and are missing
    otherwise.  The geography code columns (those in
    `df.attrs['geography']`) and `GEO_ID` or `ucgid` are kept only
    where the target has its source's GEOID.

    The result keeps `df.attrs`, except those describing the
    geographies: `level`, `geography` and `vintage` are set from
    `level` and `vintage`, or from the crosswalk's `attrs`, where the
    functions that make crosswalks record its targets'; and dropped if
    neither says, since the crosswalk may have changed them.
    `df.attrs['vintage']`, the year of the data, moves to `attrs['source_vintage']` (unless that is already
    set), for inflation adjustment (`uscensus.data.adjust_for_inflation`).
    With `level` and `vintage`, the result can go on to
    `uscensus.geo.with_geometry` or `uscensus.geo.harmonize`.

    Args:
        df: The data, one row per geography, or for each combination of
            geography and `by`, such as results from
            `uscensus.data.QueryBuilder.query`.
        crosswalk: From `get_crosswalk`, `assignment_crosswalk` or
            `uscensus.geo.county_crosswalk`, for example: `FROM_GEOID`, `TO_GEOID` and
            `WEIGHT`.
        geoid: The column of GEOIDs.  If `df` has no `GEOID` column, it
            is added, from `uscensus.geo.geoid`.
        counts: The columns of counts (people, households, dollars of
            aggregate income, ...) to split and add up.
        moes: The columns of the margins of error of counts, to move as
            described above.
        by: The column or columns that tell apart the rows for a
            geography, e.g. `'VARIABLE'` for a table from
            `uscensus.data.get_variance_replicates`.  Each value's rows
            are moved separately, and the columns are kept.  Include
            columns that describe the value to keep them too, e.g.
            `['VARIABLE', 'TITLE']`.
        level: The Census Data API level of the targets (e.g.
            `'tract'`), to record in `attrs['level']`; by default the one
            in `crosswalk.attrs`, if any.  Its geography
            code columns that `df` has (e.g. `state`, `county` and
            `tract`) are filled in from the targets' GEOIDs, and if `df`
            has all of them, they are recorded in `attrs['geography']`;
            otherwise `uscensus.geo.geoid` uses the GEOID column.
        vintage: The year of the targets' geographies, to record in
            `attrs['vintage']`; by default the one in `crosswalk.attrs`,
            if any.

    Returns:
        A DataFrame with a row per target geography in the data (for
        each value of `by`), with the same columns (and `GEOID`).

    Raises:
        ValueError: `df` has no GEOIDs, or more than one row for a
            geography (and value of `by`), a column is in more than one of `counts`, `moes` and
            `by`, a `by` column is missing or identifies the geography,
            or `level` is not a level
            whose GEOIDs can be split into codes.

    Example:
        ```python
        crosswalk = get_crosswalk(client, 'tract', 2010, 2020, state='RI')
        moved = apply_crosswalk(tracts_2010, crosswalk, counts=['P001001'])
        moved = apply_crosswalk(acs_tracts, crosswalk,
                                counts=['B01003_001E'],
                                moes=['B01003_001M'])
        ```
    """
    both = sorted(set(counts) & set(moes))
    if both:
        raise ValueError(f'Columns in both counts and moes: {both}')
    by = _by_columns(by)
    if level is not None:
        level = LEVEL_ALIASES.get(level, level)
    if level is not None and level not in GEOID_PARTS:
        raise ValueError(
            f'Cannot split GEOIDs of level {level!r} into codes: expected '
            f'one of {", ".join(map(repr, GEOID_PARTS))}')
    level = level or crosswalk.attrs.get('level')
    vintage = vintage if vintage is not None else crosswalk.attrs.get('vintage')
    df = _with_geoid(df, geoid)
    _check_unique(df, geoid, by)
    # A crosswalk's own level may have GEOIDs without parts (blocks).
    parts = [part for part, _ in GEOID_PARTS.get(level or '', ())]
    identifying = {*_IDENTIFIERS, *df.attrs.get('geography', ()), *parts}
    wrong = sorted({*by} & {*identifying, *counts, *moes})
    if wrong:
        raise ValueError(f'Columns in by that identify the geography, or are '
                         f'in counts or moes: {wrong}')
    merged = df.merge(crosswalk[['FROM_GEOID', 'TO_GEOID', 'WEIGHT']],
                      how='left', left_on=geoid, right_on='FROM_GEOID',
                      indicator=True)
    unmatched = merged['_merge'] == 'left_only'
    merged['TO_GEOID'] = merged['TO_GEOID'].mask(unmatched, merged[geoid])
    merged['WEIGHT'] = merged['WEIGHT'].mask(unmatched, 1.0)
    for column in counts:
        # Census Data API counts may be strings.
        merged[column] = pd.to_numeric(merged[column]) * merged['WEIGHT']
    for column in moes:
        merged[column] = (pd.to_numeric(merged[column])
                          * merged['WEIGHT']) ** 2
    # Parts with no target are dropped, but not rows with a missing value
    # in `by`.
    groups = merged[merged['TO_GEOID'].notna()].groupby(
        ['TO_GEOID', *by], sort=False, dropna=False)
    result = groups[list(counts)].sum(min_count=1)
    for column in moes:
        result[column] = groups[column].sum(min_count=1) ** 0.5
    # A target that's one whole source keeps the other columns, and the
    # identifying ones only if it also keeps the source's GEOID.
    whole = (groups.size() == 1) & (groups['WEIGHT'].first() == 1.0)
    sources = groups[geoid].first()
    same = whole & (sources == sources.index.get_level_values('TO_GEOID'))
    for column in df.columns:
        if column not in (geoid, *by, *counts, *moes):
            result[column] = groups[column].first().where(
                same if column in identifying else whole)
    out = result.reset_index().rename(columns={'TO_GEOID': geoid})[
        list(df.columns)]
    attrs = {key: value for key, value in df.attrs.items()
             if key not in _GEOGRAPHY_ATTRS}
    if df.attrs.get('vintage') is not None:
        attrs.setdefault('source_vintage', df.attrs['vintage'])
    if level is not None:
        attrs['level'] = level
        if parts:
            _fill_geography(out, geoid, level, insert=False)
        if parts and all(part in out.columns for part in parts):
            attrs['geography'] = parts
    if vintage is not None:
        attrs['vintage'] = vintage
    out.attrs = attrs
    return out


def _fill_geography(df: pd.DataFrame, geoid: str, level: str, *,
                    insert: bool) -> None:
    """Set `level`'s geography code columns from the GEOIDs, in place;
    with `insert`, add the missing ones first, in order.
    """
    ids = df[geoid].astype(str)
    start = 0
    for position, (part, width) in enumerate(GEOID_PARTS[level]):
        if part in df.columns:
            df[part] = ids.str[start:start + width]
        elif insert:
            df.insert(position, part, ids.str[start:start + width])
        start += width


def _chain(first: pd.DataFrame, second: pd.DataFrame) -> pd.DataFrame:
    """See `chain_crosswalks`."""
    second = second[['FROM_GEOID', 'TO_GEOID', 'WEIGHT']].rename(
        columns={'FROM_GEOID': 'MIDDLE', 'TO_GEOID': 'TARGET',
                 'WEIGHT': 'STEP'})
    merged = first[['FROM_GEOID', 'TO_GEOID', 'WEIGHT']].merge(
        second, how='left', left_on='TO_GEOID', right_on='MIDDLE',
        indicator=True)
    through = merged['_merge'] == 'both'
    merged['TO_GEOID'] = merged['TO_GEOID'].mask(through, merged['TARGET'])
    merged['WEIGHT'] = merged['WEIGHT'].mask(
        through, merged['WEIGHT'] * merged['STEP'])
    return merged.groupby(['FROM_GEOID', 'TO_GEOID'], dropna=False,
                          sort=False)['WEIGHT'].sum().reset_index()


def chain_crosswalks(
        first: pd.DataFrame,
        second: pd.DataFrame,
        *more: pd.DataFrame,
) -> pd.DataFrame:
    """Combine crosswalks that follow one another into one, e.g. from
    2010 tracts to 2020 tracts, and from those to congressional
    districts.

    Apply the result once, rather than each crosswalk in turn.  The
    counts are the same, but margins of error applied in turn are too
    small wherever one crosswalk splits a geography and a later one puts
    its parts back together, because the parts are not independent.

    A source's weight for a target is the sum, over the geographies
    between them, of the products of the weights.  As with
    `apply_crosswalk`, a geography that a crosswalk leads to and the next
    one does not list passes through unchanged, so each crosswalk should
    list every geography the one before it leads to.

    Args:
        first: The crosswalk to apply first, with `FROM_GEOID`,
            `TO_GEOID` and `WEIGHT`.
        second: The next, whose `FROM_GEOID`s are the first's
            `TO_GEOID`s.
        *more: Any others, in order.

    Returns:
        A crosswalk for `apply_crosswalk`, with `FROM_GEOID`, `TO_GEOID`
        and `WEIGHT`.  A row without a `TO_GEOID` is the part of a source
        in no target.  Its `attrs` are the last crosswalk's.

    Raises:
        ValueError: A crosswalk lacks one of the columns.

    Example:
        ```python
        to_2020 = get_crosswalk(client, 'tract', 2010, 2020,
                                weight='population', state='RI')
        to_districts = block_crosswalk(
            client, 'tract', 'congressional district', state='RI',
            to_plan=118)
        moved = apply_crosswalk(tracts_2010,
                                chain_crosswalks(to_2020, to_districts),
                                counts=['B01003_001E'],
                                moes=['B01003_001M'])
        ```
    """
    crosswalks = (first, second, *more)
    for number, crosswalk in enumerate(crosswalks, 1):
        absent = [c for c in ('FROM_GEOID', 'TO_GEOID', 'WEIGHT')
                  if c not in crosswalk.columns]
        if absent:
            raise ValueError(f'Columns missing from crosswalk {number}: '
                             f'{absent}')
    chained = reduce(_chain, crosswalks)
    chained.attrs = dict(crosswalks[-1].attrs)
    return chained


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def get_crosswalk(
        client: httpx.Client,
        level: str,
        from_year: int = 2010,
        to_year: int = 2020,
        *,
        weight: str = 'land',
        state: str | None = None,
) -> pd.DataFrame:
    """Return the weights from one census's geographies to the other's.

    Land weights are the share of each source geography's land in each
    target (of its water, for a geography that's all water).  Population
    weights are the share of its people: each source block's census
    population is split among the target blocks by land, and added up.

    Args:
        client: The client to download with.  Population weights query
            the Census Data API, so give it an API key.
        level: `'tract'`, `'block group'`, `'county subdivision'`,
            `'place'` or `'zip code tabulation area'` (or `'zcta'`).
        from_year: The census of the data's geographies, 2010 or 2020.
        to_year: The census to move it to, the other one.
        weight: `'land'` or `'population'` (tracts and block groups
            only; one Census Data API query per county, so pass a state
            or use `aget_crosswalk` for the whole country).
        state: Only this state's source geographies (FIPS code or postal
            abbreviation); not for ZCTAs.

    Returns:
        A DataFrame with `FROM_GEOID`, `TO_GEOID`, `AREALAND_PART` (the
        land in both, in square meters), `POPULATION` for population
        weights (the source census's people in both) and `WEIGHT`.  Each
        source geography's weights add up to 1; a row without a
        `TO_GEOID` is the part in no target geography (outside every
        place or ZCTA, or in another state when `state` is given).

    Raises:
        ValueError: For an invalid geography, years, weight or state.
    """
    request = _Request(level, from_year, to_year, weight, state)
    if weight == 'land':
        return _land_weights(_get_table(client, request.level_url()),
                             request)
    pieces = _block_pieces([_get_table(client, url)
                            for url in request.block_urls()], request)
    url, _ = _POPULATION[from_year]
    population = pd.concat([
        _block_population(fetch(client, url,
                                params=_population_params(from_year, c)))
        for c in _counties(pieces)])
    return _population_weights(pieces, population, request)


async def aget_crosswalk(
        client: httpx.AsyncClient,
        level: str,
        from_year: int = 2010,
        to_year: int = 2020,
        *,
        weight: str = 'land',
        state: str | None = None,
) -> pd.DataFrame:
    """See `get_crosswalk`."""
    request = _Request(level, from_year, to_year, weight, state)
    if weight == 'land':
        return _land_weights(
            await _aget_table(client, request.level_url()), request)
    tables = await asyncio.gather(*(_aget_table(client, url)
                                    for url in request.block_urls()))
    pieces = _block_pieces(list(tables), request)
    url, _ = _POPULATION[from_year]
    responses = await asyncio.gather(*(
        afetch(client, url, params=_population_params(from_year, c))
        for c in _counties(pieces)))
    population = pd.concat([_block_population(r) for r in responses])
    return _population_weights(pieces, population, request)
