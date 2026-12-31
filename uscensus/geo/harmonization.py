"""Joining Census Data API results across years: moving one result onto
another's geographies.

Data for different years can be on different geographies:

 * Tracts and block groups were redrawn for the 2020 census; the ACS
   uses 2010 tracts through 2019 and 2020 tracts from 2020, and 2010
   ZCTAs through 2020 and 2020 ZCTAs from 2021.
 * County codes change (see `uscensus.geo.counties`), and tract, block
   group and county subdivision GEOIDs start with them: Shannon County,
   South Dakota's tracts are 46113... through 2015 and 46102... from
   2016, and Connecticut's moved to its planning regions in 2022.

`harmonize` works out from a result's `attrs` (recorded by
`uscensus.data.QueryBuilder`) which geographies it's on, and moves it
onto another result's, or another year's, chaining the steps needed:
county code changes, Connecticut's planning regions, and the 2010-2020
crosswalks (`uscensus.geo.get_crosswalk`).

Places keep their codes from year to year, so their data passes through
unchanged, though their boundaries change; so do counties' and county
subdivisions' boundaries, except where their codes change.

Congressional and state legislative districts are redrawn after each
census, and some states redraw them between censuses; their numbers do
not carry over from one plan to another.  `district_plan` says which
plan a dataset's vintage uses, and data on one plan is moved onto
another by the 2020 census population of the blocks in each part
(`uscensus.geo.block_crosswalk`), for the plans on 2020 blocks: the
116th Congress and the 2018 legislatures onward.
"""
import asyncio
import re
from collections.abc import Sequence
from typing import Self

import httpx
import pandas as pd

from uscensus.geo.assignments import (
    _PLAN_ALIASES,
    CONGRESSIONAL,
    LOWER,
    PLANS,
    UPPER,
    ablock_crosswalk,
    block_crosswalk,
)
from uscensus.geo.codes import _aget_table, _get_table
from uscensus.geo.containment import GEOID_PARTS, LEVEL_ALIASES
from uscensus.geo.counties import county_changes, county_crosswalk
from uscensus.geo.crosswalk import (
    _IDENTIFIERS,
    _by_columns,
    _chain,
    _check_unique,
    _fill_geography,
    _shares,
    aget_crosswalk,
    apply_crosswalk,
    get_crosswalk,
)
from uscensus.geo.tigerweb import _has, _values
from uscensus.geo.tigerweb import geoid as _geoid

ZCTA = 'zip code tabulation area'

# Connecticut's 2020 county subdivisions, with their GEOIDs in the old
# counties and the planning regions.
CT_COUSUB_URL = ('https://www2.census.gov/geo/docs/reference/ct_change/'
                 'ct_cou_to_cousub_crosswalk.txt')
# The pieces of Connecticut's 2020 block groups in its 2022 county
# subdivisions, which carry the planning regions; tract and block group
# codes are unchanged.
CT_BLKGRP_URL = ('https://www2.census.gov/geo/docs/maps-data/data/rel2022/'
                 'acs22_cousub22_blkgrp20_st09.txt')
# Connecticut's 2022 tracts.  A 2020 block group with a sliver in
# another region's county subdivision would otherwise seem to make a
# tract that doesn't exist.
CT_TRACT_URL = ('https://www2.census.gov/geo/docs/maps-data/data/rel2022/'
                'acs22_cousub22_tract22_st09.txt')

# The first year of data on Connecticut's planning regions.
CT_REGIONS_YEAR = 2022

# The district levels, whose data is moved between plans.
_DISTRICTS = (CONGRESSIONAL, UPPER, LOWER)

# The geographies harmonize handles, with their GEOID's parts.
_LEVELS = {level: [part for part, _ in GEOID_PARTS[level]]
           for level in ('county', 'tract', 'block group',
                         'county subdivision', 'place', ZCTA, *_DISTRICTS)}

# The congressional and state legislative plans of each ACS vintage,
# as the Census Data API names its districts (e.g. "Congressional
# District 1 (118th Congress)", "State Senate District 1 (2022)"); the
# ACS 1-year estimates have no state legislative districts.
_ACS_PLANS = {
    2012: (113, 2012), 2013: (113, 2012), 2014: (114, 2014),
    2015: (114, 2014), 2016: (115, 2016), 2017: (115, 2016),
    2018: (116, 2018), 2019: (116, 2018), 2020: (116, 2018),
    2021: (116, 2018), 2022: (118, 2022), 2023: (118, 2022),
    2024: (119, 2024),
}

# The plans of the censuses' tables.
_CENSUS_PLANS = {2010: (111, 2010), 2020: (116, 2018)}

# A district plan in a district's name: the Congress or the year.
_PLAN_IN_NAME = {
    CONGRESSIONAL: re.compile(r'\((\d+)(?:st|nd|rd|th) Congress\)'),
    UPPER: re.compile(r'\((\d{4})\)'),
    LOWER: re.compile(r'\((\d{4})\)'),
}

# Above this many states, the national relationship file is fewer
# downloads than the states' files.
_MAX_STATE_FILES = 10


# ---------------------------------------------------------------------------
# Which geographies a result is on
# ---------------------------------------------------------------------------

def census_geography(dataset: str, vintage: int, level: str) -> int | None:
    """Return which census's tracts, block groups or ZCTAs a dataset's
    vintage uses: 2010 or 2020.

    Args:
        dataset: The dataset's path, e.g. `'acs/acs5'` or `'dec/pl'`, or
            `'lodes'`.
        vintage: Its year.
        level: The geography level, e.g. `'tract'` or `'zip code
            tabulation area'` (or `'zcta'`).

    Returns:
        2010 or 2020, or None for other geographies, which aren't tied
        to a census.

    Raises:
        ValueError: The dataset or vintage isn't one whose geography is
            known, e.g. the ACS before 2010 (on 2000 tracts).

    Example:
        ```python
        census_geography('acs/acs5', 2019, 'tract')                    # 2010
        census_geography('acs/acs5', 2020, 'tract')                    # 2020
        census_geography('acs/acs5', 2020, 'zip code tabulation area') # 2010
        ```
    """
    level = LEVEL_ALIASES.get(level, level)
    if level not in ('tract', 'block group', ZCTA):
        return None
    if dataset.startswith('dec/') and vintage in (2010, 2020):
        return vintage
    if dataset == 'lodes' and vintage >= 2020:
        return 2020
    if dataset.startswith('acs/'):
        # The 2020 ACS 5-year estimates are on 2020 tracts and 2010 ZCTAs.
        first_2020 = 2021 if level == ZCTA else 2020
        if vintage >= first_2020:
            return 2020
        if vintage >= 2010:
            return 2010
    raise ValueError(f"Don't know which census's {level} geographies "
                     f'{dataset!r} {vintage} uses')


def district_plan(dataset: str, vintage: int, level: str) -> int | None:
    """Return which district plan a dataset's vintage uses.

    Args:
        dataset: The dataset's path, e.g. `'acs/acs5'` or `'dec/pl'`.
        vintage: Its year.
        level: The geography level.

    Returns:
        For congressional districts, the Congress (e.g. 118); for state
        legislative districts, the plan's year (e.g. 2022), as the
        Census Data API names them; None for other geographies.

    Raises:
        ValueError: The dataset or vintage isn't one whose plans are
            known.

    Example:
        ```python
        district_plan('acs/acs1', 2021, 'congressional district')  # 116
        district_plan('acs/acs5', 2023,
                      'state legislative district (upper chamber)')  # 2022
        ```
    """
    if level not in _DISTRICTS:
        return None
    plans = None
    if dataset.startswith('acs/'):
        plans = _ACS_PLANS.get(vintage)
    elif dataset.startswith('dec/'):
        plans = _CENSUS_PLANS.get(vintage)
    if plans is None:
        raise ValueError(f"Don't know which {level} plan {dataset!r} "
                         f'{vintage} uses')
    return plans[0] if level == CONGRESSIONAL else plans[1]


def _plan_in_names(df: pd.DataFrame, level: str) -> int | None:
    """The one plan named in a result's NAME column, if any."""
    if 'NAME' not in df.columns:
        return None
    found = {int(m.group(1)) for name in df['NAME'].astype(str)
             if (m := _PLAN_IN_NAME[level].search(name))}
    return found.pop() if len(found) == 1 else None


class _Side:
    """The level, dataset, vintage and (for districts) plan of a
    result.
    """

    def __init__(self, level: str, dataset: str, vintage: int,
                 plan: int | None = None) -> None:
        level = LEVEL_ALIASES.get(level, level)
        if level not in _LEVELS:
            raise ValueError(f'Harmonizing {level!r} geographies is not '
                             'supported: expected one of '
                             f'{", ".join(map(repr, _LEVELS))}')
        self.level = level
        self.dataset = dataset
        self.vintage = vintage
        self.census = census_geography(dataset, vintage, level)
        self.plan = (plan if plan is not None
                     else district_plan(dataset, vintage, level))

    @classmethod
    def of(cls, df: pd.DataFrame, level: str | None, dataset: str | None,
           vintage: int | None) -> Self:
        level = level or df.attrs.get('level')
        dataset = dataset or df.attrs.get('dataset')
        vintage = vintage or df.attrs.get('vintage')
        if not (level and dataset and vintage):
            raise ValueError(
                'The level, dataset and vintage are not recorded in the '
                "DataFrame's attrs (QueryBuilder.query records them); pass "
                'level, dataset and vintage')
        plan = _plan_in_names(df, level) if level in _DISTRICTS else None
        return cls(level, dataset, int(vintage), plan)


# ---------------------------------------------------------------------------
# Steps
# ---------------------------------------------------------------------------

class _Plan:
    """The steps from one side to the other, and what they download."""

    def __init__(self, src: _Side, dst: _Side, weight: str | None,
                 states: list[str]) -> None:
        self.src, self.dst, self.level = src, dst, src.level
        if self.level in _DISTRICTS:
            if weight not in (None, 'population'):
                raise ValueError('Districts are moved by population; leave '
                                 'weight out')
            self.moves_plan = src.plan != dst.plan
            if self.moves_plan:
                for side in (src, dst):
                    _check_plan(self.level, side.plan)
        else:
            self.moves_plan = False
        self.weight = weight or ('population' if self.level in
                                 ('tract', 'block group', *_DISTRICTS)
                                 else 'land')
        self.states = states
        crosses_ct = (min(src.vintage, dst.vintage) < CT_REGIONS_YEAR
                      <= max(src.vintage, dst.vintage))
        self.ct = crosses_ct and '09' in states and self.level in (
            'tract', 'block group', 'county subdivision')
        self.census = (src.census is not None and src.census != dst.census)
        if self.level == 'county' and dst.vintage < src.vintage:
            raise ValueError('Moving county data to earlier counties is '
                             'not supported')

    def downloads(self) -> list[tuple]:
        """What the steps need: census crosswalks (by state, or
        national) and Connecticut's tables."""
        needs: list[tuple] = []
        if self.moves_plan:
            needs.extend(('districts', s) for s in self.states)
        if self.census:
            if self.level == ZCTA or len(self.states) > _MAX_STATE_FILES \
                    and self.weight == 'land':
                needs.append(('crosswalk', None))
            else:
                needs.extend(('crosswalk', s) for s in self.states)
        if self.ct and self.level == 'county subdivision':
            needs.append(('table', CT_COUSUB_URL))
        elif self.ct:
            needs += [('table', CT_BLKGRP_URL), ('table', CT_TRACT_URL)]
        return needs

    def district_args(self, state: str) -> dict:
        return {'from_level': self.level, 'to_level': self.level,
                'state': state, 'from_plan': self.src.plan,
                'to_plan': self.dst.plan}

    def crosswalk_args(self, state: str | None) -> dict:
        return {'level': self.level, 'from_year': self.src.census,
                'to_year': self.dst.census, 'weight': self.weight,
                'state': state}

    def steps(self, data: dict) -> 'list[pd.DataFrame | _Rules]':
        """The crosswalks to apply in order, from the downloads."""
        src, dst = self.src, self.dst
        if self.level in _DISTRICTS:
            frames = [data[n] for n in self.downloads()
                      if n[0] == 'districts']
            return [pd.concat(frames, ignore_index=True)] if frames else []
        if self.level == 'county':
            return [county_crosswalk(src.vintage, dst.vintage)]
        # Place codes don't change; and a place's or ZCTA's GEOID doesn't
        # start with a county's.
        if self.level == 'place' or (self.level == ZCTA and not self.census):
            return []
        if self.level == ZCTA:
            return [self._census(data)]
        # Tracts, block groups and county subdivisions: their GEOIDs
        # start with their county's.  Onto the codes of the source's
        # census, through it, and onto the target year's codes.
        steps: list[pd.DataFrame | _Rules] = []
        census = self._census(data) if self.census else None
        base = src.census or src.vintage
        target = dst.census or base
        if self.ct and src.vintage >= CT_REGIONS_YEAR:
            steps.append(self._ct(data, forward=False))
        valid = None if census is None else set(census['FROM_GEOID'])
        steps.append(_recode(src.vintage, base, valid))
        if census is not None:
            steps.append(census)
        steps.append(_recode(target, dst.vintage, None))
        if self.ct and dst.vintage >= CT_REGIONS_YEAR:
            steps.append(self._ct(data, forward=True))
        return [s for s in steps if not s.empty]

    def _census(self, data: dict) -> pd.DataFrame:
        return pd.concat([data[n] for n in self.downloads()
                          if n[0] == 'crosswalk'], ignore_index=True)

    def _ct(self, data: dict, forward: bool) -> pd.DataFrame:
        if self.level == 'county subdivision':
            raw = data['table', CT_COUSUB_URL]
            raw = raw[raw['NEW_COUSUB_GEOID'] != '']
            old, new = raw['OLD_COUSUB_GEOID'], raw['NEW_COUSUB_GEOID']
            return pd.DataFrame({'FROM_GEOID': old if forward else new,
                                 'TO_GEOID': new if forward else old,
                                 'WEIGHT': 1.0})
        return _ct_blocks(data['table', CT_BLKGRP_URL],
                          set(data['table', CT_TRACT_URL]['GEOID_TRACT_22']),
                          self.level, forward)


def _check_plan(level: str, plan: int | None) -> None:
    plans = PLANS[level]
    plan = _PLAN_ALIASES.get(level, {}).get(plan, plan) if plan else plan
    if plan not in plans:
        raise ValueError(
            f'Moving {level}s from or to plan {plan} is not supported: the '
            f'plans on 2020 census blocks are {list(plans)}')


def _ct_blocks(
        raw: pd.DataFrame,
        tracts: set[str],
        level: str,
        forward: bool,
) -> pd.DataFrame:
    """Connecticut's tracts or block groups from the old counties to the
    planning regions (or back), by land, onto the 2022 `tracts`."""
    width = 11 if level == 'tract' else 12
    old = raw['GEOID_BLKGRP_20']
    new = '09' + raw['GEOID_COUSUB_22'].str[2:5] + old.str[5:]
    real = new.str[:11].isin(tracts)
    old, new, raw = old[real], new[real], raw[real]
    df = pd.DataFrame({
        'FROM_GEOID': (old if forward else new).str[:width],
        'TO_GEOID': (new if forward else old).str[:width],
        'LAND': pd.to_numeric(raw['AREALAND_PART']),
        'WATER': pd.to_numeric(raw['AREAWATER_PART']),
    }).groupby(['FROM_GEOID', 'TO_GEOID'], as_index=False).sum()
    df['WEIGHT'] = _shares(df, 'FROM_GEOID', ['LAND', 'WATER'], [None, None])
    return df[['FROM_GEOID', 'TO_GEOID', 'WEIGHT']]


class _Rules:
    """County code changes for GEOIDs that start with a county's: each
    GEOID starting with an old county's code gets the new county's.
    With `valid`, only GEOIDs not in it whose recoded GEOIDs are.
    """

    def __init__(self, pairs: list[tuple[str, str]],
                 valid: set[str] | None) -> None:
        self.pairs = pairs
        self.valid = valid
        self.empty = not pairs

    def crosswalk(self, geoids: pd.Series) -> pd.DataFrame:
        frames = [pd.DataFrame(columns=['FROM_GEOID', 'TO_GEOID', 'WEIGHT'])]
        for old, new in self.pairs:
            matching = geoids[geoids.str[:5] == old].drop_duplicates()
            recoded = new + matching.str[5:]
            if self.valid is not None:
                # A merged county's GEOIDs recoded back: only those that
                # were the merged county's.
                keep = recoded.isin(self.valid) & ~matching.isin(self.valid)
                matching, recoded = matching[keep], recoded[keep]
            frames.append(pd.DataFrame({'FROM_GEOID': matching,
                                        'TO_GEOID': recoded, 'WEIGHT': 1.0}))
        return pd.concat(frames, ignore_index=True)


def _recode(from_year: int, to_year: int, valid: set[str] | None) -> _Rules:
    """The county code changes between two years: forward, the counties
    renamed or merged whole; backward, the renamed ones, and with
    `valid` (the GEOIDs the next step knows) the merged ones too.
    """
    changes = county_changes()
    lo, hi = sorted((from_year, to_year))
    kinds = (['renamed', 'merged'] if from_year <= to_year or valid
             is not None else ['renamed'])
    changes = changes[(changes['FIRST_YEAR'] > lo)
                      & (changes['FIRST_YEAR'] <= hi)
                      & changes['KIND'].isin(kinds)]
    pairs = list(zip(changes['FROM_GEOID'], changes['TO_GEOID']))
    if from_year > to_year:
        pairs = [(new, old) for old, new in pairs]
    return _Rules(pairs, valid if from_year > to_year else None)


def _expand(step: pd.DataFrame | _Rules, geoids: pd.Series) -> pd.DataFrame:
    """A crosswalk for `geoids`."""
    return step.crosswalk(geoids) if isinstance(step, _Rules) else step


# ---------------------------------------------------------------------------
# Applying the steps
# ---------------------------------------------------------------------------

def _prepare(
        df: pd.DataFrame,
        to: pd.DataFrame | int,
        level: str | None,
        dataset: str | None,
        vintage: int | None,
        weight: str | None,
        by: Sequence[str],
) -> tuple[_Plan, pd.DataFrame]:
    src = _Side.of(df, level, dataset, vintage)
    if isinstance(to, pd.DataFrame):
        dst = _Side.of(to, to.attrs.get('level') or src.level, None, None)
    else:
        dst = _Side(src.level, src.dataset, int(to))
    if src.level != dst.level:
        raise ValueError(f'Cannot move {src.level} data onto {dst.level} '
                         'geographies')
    names = _LEVELS[src.level]
    if df.empty:
        ids = pd.Series(dtype=str, name='GEOID')
    elif _has(df, 'GEOID') and not all(_has(df, name) for name in names):
        ids = _values(df, 'GEOID')
    elif src.level == ZCTA:
        ids = _values(df, ZCTA)
    else:
        ids = _geoid(df, names)
    geography = {*df.attrs.get('geography', []), *names}
    data = df.drop(columns=[c for c in df.columns
                            if c in geography]).assign(GEOID=ids)
    # GEOID may have been in the index as well.
    data = data.reset_index(drop=True)
    if src.level == ZCTA:
        # Before 2020, the ACS lists ZCTAs within states, so a ZCTA in two
        # states can be listed twice, with the same data.
        data = data.drop_duplicates(
            [c for c in data.columns
             if c not in ('state', 'NAME', *_IDENTIFIERS)])
    _check_unique(data, 'GEOID', by)
    states = [] if src.level == ZCTA else sorted(ids.str[:2].unique())
    return _Plan(src, dst, weight, states), data


def _finish(plan: _Plan, data: pd.DataFrame, data_downloads: dict,
            counts: Sequence[str], moes: Sequence[str],
            by: Sequence[str], keep_geoid: bool) -> pd.DataFrame:
    columns = ['GEOID', *[c for c in data.columns if c != 'GEOID']]
    data = data[columns]
    # The steps make one crosswalk, applied once, so that a geography
    # split by one step and put back together by another keeps its
    # whole margin of error.
    ids = data['GEOID'].drop_duplicates()
    walk = pd.DataFrame({'FROM_GEOID': ids, 'TO_GEOID': ids, 'WEIGHT': 1.0})
    for step in plan.steps(data_downloads):
        reached = walk['TO_GEOID'].dropna().drop_duplicates()
        walk = _chain(walk, _expand(step, reached))
    source = data.attrs.get('source_vintage', plan.src.vintage)
    data = apply_crosswalk(data, walk, counts=counts, moes=moes, by=by,
                           level=plan.level, vintage=plan.dst.vintage)
    _fill_geography(data, 'GEOID', plan.level, insert=True)
    if not keep_geoid:
        data = data.drop(columns='GEOID')
    data.attrs.update(dataset=plan.dst.dataset, source_vintage=source,
                      geography=_LEVELS[plan.level])
    # Each geography's rows keep their order.
    return data.sort_values(_LEVELS[plan.level], kind='stable',
                            ignore_index=True)


def harmonize(
        client: httpx.Client,
        df: pd.DataFrame,
        to: pd.DataFrame | int,
        *,
        counts: Sequence[str] = (),
        moes: Sequence[str] = (),
        by: str | Sequence[str] = (),
        weight: str | None = None,
        level: str | None = None,
        dataset: str | None = None,
        vintage: int | None = None,
) -> pd.DataFrame:
    """Move Census Data API results onto another result's geographies,
    or another year's, to join them.

    The steps are worked out from the results' `attrs`, which
    `uscensus.data.QueryBuilder.query` records: county code changes in
    GEOIDs (`uscensus.geo.county_changes`), Connecticut's planning
    regions, and the 2010-2020 census crosswalks
    (`uscensus.geo.get_crosswalk`), by population for tracts and block
    groups.  Only counts can be moved: split and added up, as
    `uscensus.geo.apply_crosswalk` does, with their margins of error.
    Other columns are kept only where a geography is one whole source
    geography.

    Args:
        client: The client to download crosswalks with; population
            weights query the Census Data API, so give it an API key.
        df: The results to move: counties, tracts, block groups, county
            subdivisions, places, ZCTAs, or congressional or state
            legislative districts.  One row per geography
            (and value of `by`), identified by
            the geography code columns, or without them by a `GEOID`
            column.
        to: The results to join to, or a year of the same dataset.
        counts: The columns of counts to split and add up.
        moes: The columns of the counts' margins of error, moved as
            `uscensus.geo.apply_crosswalk` moves them.
        by: The column or columns that tell apart the rows for a
            geography, e.g. `'VARIABLE'`, as for
            `uscensus.geo.apply_crosswalk`.
        weight: `'population'` (the default for tracts and block groups,
            and the only choice for districts) or `'land'` (the default,
            and only choice, for others).
        level: `df`'s geography level, if its attrs don't say.
        dataset: `df`'s dataset (e.g. `'acs/acs5'`), if its attrs don't
            say.
        vintage: `df`'s year, if its attrs don't say.

    Returns:
        A DataFrame on the target's geographies, with the geography code
        columns (e.g. state, county, tract) first, then `df`'s other
        columns (with the new GEOIDs in `GEOID`, if it has one), and the target's level, dataset and vintage in its
        attrs.  The year of the data itself stays in
        `attrs['source_vintage']`: use it, not `attrs['vintage']`, to
        adjust dollar amounts for inflation
        (`uscensus.data.adjust_for_inflation`).  Parts of geographies
        with no target (e.g. outside every 2020 ZCTA) are dropped.

    Raises:
        ValueError: The level, dataset or vintage is unknown or
            unsupported, the levels differ, `df` has more than one row
            for a geography (and value of `by`), a `by` column is missing
            or not allowed, or a district plan is not on 2020 census
            blocks.

    Example:
        ```python
        # 2019 ACS tract populations (2010 tracts) on 2022's tracts
        moved = harmonize(client, tracts_2019, tracts_2022,
                          counts=['B01003_001E'])
        joined = moved.merge(tracts_2022, on=['state', 'county', 'tract'])

        # 2021 congressional districts (116th Congress) on 2022's (118th)
        moved = harmonize(client, districts_2021, districts_2022,
                          counts=['B01003_001E'], moes=['B01003_001M'])
        ```
    """
    by = _by_columns(by)
    plan, data = _prepare(df, to, level, dataset, vintage, weight, by)
    downloads = {}
    for need in plan.downloads():
        if need[0] == 'crosswalk':
            downloads[need] = get_crosswalk(client,
                                            **plan.crosswalk_args(need[1]))
        elif need[0] == 'districts':
            downloads[need] = block_crosswalk(client,
                                              **plan.district_args(need[1]))
        else:
            downloads[need] = _get_table(client, need[1])
    return _finish(plan, data, downloads, counts, moes, by,
                   _has(df, 'GEOID'))


async def aharmonize(
        client: httpx.AsyncClient,
        df: pd.DataFrame,
        to: pd.DataFrame | int,
        *,
        counts: Sequence[str] = (),
        moes: Sequence[str] = (),
        by: str | Sequence[str] = (),
        weight: str | None = None,
        level: str | None = None,
        dataset: str | None = None,
        vintage: int | None = None,
) -> pd.DataFrame:
    """See `harmonize`."""
    by = _by_columns(by)
    plan, data = _prepare(df, to, level, dataset, vintage, weight, by)
    needs = plan.downloads()
    results = await asyncio.gather(*(
        aget_crosswalk(client, **plan.crosswalk_args(n[1]))
        if n[0] == 'crosswalk'
        else ablock_crosswalk(client, **plan.district_args(n[1]))
        if n[0] == 'districts' else _aget_table(client, n[1])
        for n in needs))
    return _finish(plan, data, dict(zip(needs, results)), counts, moes, by,
                   _has(df, 'GEOID'))
