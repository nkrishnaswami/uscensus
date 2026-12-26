"""The geographies of census blocks, and exact crosswalks built from
them.

Every block of the 2020 census lies wholly in one place (or none),
county subdivision, voting district, school district, and congressional
and state legislative district, so data for those geographies add up
from blocks.  The Census Bureau publishes which block is in which:

 * The block assignment files: the geographies in effect at the 2020
   census, including the districts of the 116th (and 117th) Congress
   and the state legislative districts of 2018 (the plans of the 2018
   elections, still in effect at the census).
 * The Redistricting Data Office's block equivalency files: each
   district plan drawn since, on the same blocks (the 118th, 119th and
   120th Congresses; state legislative plans for 2022, 2024 and 2026).
   Where a district boundary splits a block, the Census Bureau
   allocates the whole block to one district for its tables, and these
   files do too.

`get_block_assignments` reads them.  `block_crosswalk` combines them
with the blocks' 2020 census populations (or housing units) into exact
crosswalks for `uscensus.geo.apply_crosswalk`, between any two of these
geographies, counties, tracts and block groups: tracts to school
districts, or one congressional plan to the next.  District numbers do
not carry over from one plan to another, least of all where a state
gained or lost districts, so data must be moved, not relabeled.

The 2020 census's block populations carry the noise its disclosure
avoidance system adds; only state totals were held exact.  They are
still the right weights: there is no exact block population, the
weights add up many blocks (and errors shrink as blocks are added
together), and the Census Bureau tabulates districts and places from
these same counts.  Total housing units per block were held exact, so
`measure='housing units'` gives weights free of that noise, with
housing as a proxy for people.

Every download is cached for the client; each function has an
`a`-prefixed async twin.
"""
import asyncio
import io
import logging
import re
import zipfile

import httpx
import numpy as np
import pandas as pd

from uscensus.geo.crosswalk import _shares, _with_remainder
from uscensus.geo.tigerweb import (
    _STATE_FIPS,
    _state_code,
    afind_layer,
    aquery_features,
    find_layer,
    query_features,
)
from uscensus.util.webcache import afetch, fetch

_logger = logging.getLogger(__name__)

BAF_URL = 'https://www2.census.gov/geo/docs/maps-data/data/baf2020/'
BEF_URL = ('https://www2.census.gov/programs-surveys/decennial/rdo/'
           'mapping-files/')

CONGRESSIONAL = 'congressional district'
UPPER = 'state legislative district (upper chamber)'
LOWER = 'state legislative district (lower chamber)'

# Each geography in the block assignment files (by the Census Data API's
# name): the file's suffix, and the columns that follow the state code
# in its GEOID.
_ASSIGNED = {
    'place': ('INCPLACE_CDP', ('PLACEFP',)),
    'county subdivision': ('MCD', ('COUNTYFP', 'COUSUBFP')),
    'voting district': ('VTD', ('COUNTYFP', 'DISTRICT')),
    'school district (unified)': ('SDUNI', ('DISTRICT',)),
    'school district (elementary)': ('SDELM', ('DISTRICT',)),
    'school district (secondary)': ('SDSEC', ('DISTRICT',)),
    CONGRESSIONAL: ('CD', ('DISTRICT',)),
    UPPER: ('SLDU', ('DISTRICT',)),
    LOWER: ('SLDL', ('DISTRICT',)),
}

# The district plans of each kind: the block assignment files' (None),
# and the block equivalency file of each plan drawn since.  Congressional
# plans are named by Congress, state legislative plans by election year.
PLANS = {
    CONGRESSIONAL: {
        116: None,
        118: '2023/118-congressional-district-bef/cd118.zip',
        119: '2025/119-congressional-district-befs/cd119.zip',
        120: '2027/120-congressional-district-befs/cd120.zip',
    },
    UPPER: {
        2018: None,
        2022: '2023/2022-state-legislative-bef/sldu_2022.zip',
        2024: '2025/2024-state-legislative-bef/sldu24.zip',
        2026: '2027/2026-state-legislative-bef/sldu26.zip',
    },
    LOWER: {
        2018: None,
        2022: '2023/2022-state-legislative-bef/sldl_2022.zip',
        2024: '2025/2024-state-legislative-bef/sldl24.zip',
        2026: '2027/2026-state-legislative-bef/sldl26.zip',
    },
}

# Plans known by another name: the 117th Congress kept the 116th's
# districts, since the 2020 census's apportionment took effect in 2023.
_PLAN_ALIASES = {CONGRESSIONAL: {117: 116}}

# The geographies whose GEOIDs begin block GEOIDs, with their lengths.
_PREFIXES = {'state': 2, 'county': 5, 'tract': 11, 'block group': 12,
             'block': 15}

# What block crosswalks and population weights can weight by: TIGERweb's
# block field for each, and the column of the result that holds it.
MEASURES = {
    'population': ('POP100', 'POPULATION'),
    'housing units': ('HU100', 'HOUSING_UNITS'),
}

# Codes the files give blocks outside every such geography (water, for
# districts): blank, or all Zs.
_NONE = re.compile(r'Z*')

# The lengths of the GEOIDs of the control levels.
_CONTROL_LEVELS = {5: 'county', 10: 'county subdivision'}

_STATE_USPS = {fips: usps for usps, fips in _STATE_FIPS.items()}


# ---------------------------------------------------------------------------
# Arguments
# ---------------------------------------------------------------------------

class _Source:
    """Where one level's block assignments come from: a level made of
    GEOID prefixes, a block assignment file, or an equivalency file.
    """

    def __init__(self, level: str, plan: int | None) -> None:
        if level not in _PREFIXES and level not in _ASSIGNED:
            raise ValueError(
                f'Unsupported geography level {level!r}: expected one of '
                f'{", ".join(map(repr, [*_PREFIXES, *_ASSIGNED]))}')
        plans = PLANS.get(level)
        if plans is None:
            if plan is not None:
                raise ValueError(f'{level} has no plans; leave plan out')
        else:
            if plan is None:
                raise ValueError(f'Give the plan of {level}s: one of '
                                 f'{list(plans)}')
            plan = _PLAN_ALIASES.get(level, {}).get(plan, plan)
            if plan not in plans:
                raise ValueError(f'Unknown plan {plan} of {level}s: use one '
                                 f'of {list(plans)}')
        self.level = level
        self.plan = plan
        self.prefix = _PREFIXES.get(level)
        self.path = plans[plan] if plans is not None and plan else None

    def url(self, state: str) -> str | None:
        """The file to download, if any."""
        if self.prefix is not None:
            return None
        if self.path is not None:
            return BEF_URL + self.path
        return f'{BAF_URL}BlockAssign_ST{state}_{_STATE_USPS[state]}.zip'

    def read(self, content: bytes, state: str) -> pd.DataFrame:
        """Each block's GEOID in the level, None where it is in none."""
        with zipfile.ZipFile(io.BytesIO(content)) as zf:
            if self.path is None:
                suffix, parts = _ASSIGNED[self.level]
                raw = _read_member(zf, _baf_member(zf, suffix, state,
                                                   self.level), None)
                codes = raw[list(parts)].agg(''.join, axis=1)
                missing = raw[parts[-1]].str.fullmatch(_NONE.pattern)
            else:
                member = _bef_member(zf, state, self.level, self.plan)
                raw = _read_member(zf, member, state)
                codes = raw.iloc[:, -1]
                missing = codes.str.fullmatch(_NONE.pattern)
        blocks = raw.iloc[:, 0]
        if blocks.empty:
            raise ValueError(f'No {self.level}s for state {state} in plan '
                             f'{self.plan}')
        return pd.DataFrame({'BLOCK': blocks.to_numpy(),
                             'GEOID': (state + codes).mask(missing)
                             .to_numpy()})


def _state(state: str) -> str:
    code = _state_code(state)
    if code not in _STATE_USPS:
        raise ValueError(f'Invalid state {state!r}')
    return code


def _baf_member(zf: zipfile.ZipFile, suffix: str, state: str,
                level: str) -> str:
    for name in zf.namelist():
        if name.endswith(f'_{suffix}.txt'):
            return name
    raise ValueError(f'No {level}s for state {state}')


def _bef_member(zf: zipfile.ZipFile, state: str, level: str,
                plan: int | None) -> str:
    """The state's own file in an equivalency zip (named like
    `44_RI_CD118.txt` or `CD120_44.txt`), or else the national file.
    """
    names = zf.namelist()
    own = re.compile(rf'(^|/)({state}_[A-Z]{{2}}_[^/]*|[^/]*_{state})\.txt$')
    for name in names:
        if own.search(name):
            return name
    for name in names:
        if 'national' in name.lower():
            return name
    raise ValueError(f'No {level}s for state {state} in plan {plan}')


def _read_member(zf: zipfile.ZipFile, name: str,
                 state: str | None) -> pd.DataFrame:
    """A comma- or pipe-delimited file in a zip, as strings; with
    `state`, only the blocks of that state (national files have 8
    million rows).
    """
    with zf.open(name) as f:
        header = f.readline()
        if state is None:
            body = f.read()
        else:
            prefix = state.encode()
            body = b''.join(line for line in f if line.startswith(prefix))
    sep = '|' if b'|' in header else ','
    return pd.read_csv(io.BytesIO(header + body), sep=sep, dtype=str,
                       encoding='utf-8-sig', keep_default_na=False,
                       skipinitialspace=True)


# ---------------------------------------------------------------------------
# Controls
# ---------------------------------------------------------------------------

def _check_controls(controls: pd.Series | None) -> pd.Series | None:
    """Control totals, indexed by county or county subdivision GEOIDs
    (all one or the other).
    """
    if controls is None:
        return None
    if not isinstance(controls, pd.Series):
        raise TypeError('controls must be a Series of totals by county or '
                        f'county subdivision GEOID, not '
                        f'{type(controls).__name__}')
    index = controls.index.astype(str)
    lengths = {len(g) for g in index}
    if (len(lengths) != 1 or lengths - set(_CONTROL_LEVELS)
            or not all(g.isdigit() for g in index)):
        raise ValueError('controls must be indexed by 5-digit county or '
                         '10-digit county subdivision GEOIDs, not '
                         f'{list(index[:5])}')
    return pd.to_numeric(controls).set_axis(index)


def _control_level(controls: pd.Series | None) -> str | None:
    if controls is None or controls.empty:
        return None
    return _CONTROL_LEVELS[len(controls.index[0])]


def _scaled(keys: pd.Series, values: np.ndarray,
            controls: pd.Series) -> np.ndarray:
    """`values` scaled so that the blocks of each control geography (by
    `keys`, each block's GEOID at the control level) add up to its
    control total; geographies without one (or without people) as they
    are.
    """
    keys = keys.fillna('')
    census = pd.Series(values, index=keys.to_numpy()).groupby(
        level=0).sum()
    missing = sorted(set(census.index) - set(controls.index) - {''})
    if missing:
        _logger.warning('No control totals for %s; using their census '
                        'counts', missing)
    factor = (controls.reindex(census.index)
              / census.where(census > 0)).fillna(1.0)
    return values * keys.map(factor).to_numpy(float)


def _control_keys(blocks: pd.Series, level: str | None,
                  cousubs: pd.DataFrame | None) -> pd.Series:
    """Each block's GEOID at the control level."""
    if level == 'county' or cousubs is None:
        return blocks.str[:5]
    lookup = cousubs.set_index('BLOCK')['GEOID']
    return blocks.map(lookup)


# ---------------------------------------------------------------------------
# Crosswalks
# ---------------------------------------------------------------------------

class _Crosswalk:
    """A checked `block_crosswalk` request, and the crosswalk from what
    it downloads.
    """

    def __init__(self, from_level: str, to_level: str, state: str,
                 from_plan: int | None, to_plan: int | None, measure: str,
                 controls: pd.Series | None) -> None:
        if measure not in MEASURES:
            raise ValueError(f'Unknown measure {measure!r}: use one of '
                             f'{list(MEASURES)}')
        self.state = _state(state)
        self.src = _Source(from_level, from_plan)
        self.dst = _Source(to_level, to_plan)
        self.field, self.column = MEASURES[measure]
        self.controls = _check_controls(controls)
        self.control_level = _control_level(self.controls)

    def sources(self) -> list[_Source]:
        """The assignments to download: each side's, and the county
        subdivisions' for their controls.
        """
        needed = [self.src, self.dst]
        if self.control_level == 'county subdivision':
            needed.append(_Source('county subdivision', None))
        return needed

    def fields(self) -> tuple[str, ...]:
        return ('GEOID', self.field, 'AREALAND')

    def crosswalk(self, blocks: pd.DataFrame,
                  assignments: list[pd.DataFrame | None]) -> pd.DataFrame:
        block = blocks['GEOID'].astype(str)
        values = pd.to_numeric(blocks[self.field]).fillna(0).to_numpy(float)
        src_map, dst_map, *rest = assignments
        if self.controls is not None:
            values = _scaled(_control_keys(block, self.control_level,
                                           rest[0] if rest else None),
                             values, self.controls)
        df = pd.DataFrame({
            'FROM_GEOID': _geoids(block, self.src, src_map),
            'TO_GEOID': _geoids(block, self.dst, dst_map),
            self.column: values,
            'AREALAND_PART': pd.to_numeric(blocks['AREALAND']).fillna(0)
            .to_numpy(float),
        })
        df = df[df['FROM_GEOID'].notna()].groupby(
            ['FROM_GEOID', 'TO_GEOID'], dropna=False, sort=False)[
            [self.column, 'AREALAND_PART']].sum().reset_index()
        columns = ['FROM_GEOID', 'TO_GEOID', 'AREALAND_PART', self.column,
                   'WEIGHT']
        if df.empty:
            return pd.DataFrame(columns=columns)
        # By people (or housing units); for a source without any, by
        # land; for one without land either, equally.
        df['WEIGHT'] = _shares(df, 'FROM_GEOID',
                               [self.column, 'AREALAND_PART'], [None, None])
        return _with_remainder(df)[columns]


def _geoids(blocks: pd.Series, source: _Source,
            assignments: pd.DataFrame | None) -> np.ndarray:
    """Each block's GEOID in `source`'s level."""
    if assignments is None:
        return blocks.str[:source.prefix].to_numpy()
    return blocks.map(assignments.set_index('BLOCK')['GEOID']).to_numpy()


# ---------------------------------------------------------------------------
# Public functions
# ---------------------------------------------------------------------------

def get_block_assignments(
        client: httpx.Client,
        level: str,
        *,
        state: str,
        plan: int | None = None,
) -> pd.DataFrame:
    """Each 2020 census block's geography in a state.

    Args:
        client: The client to download the files with.
        level: `'place'`, `'county subdivision'`, `'voting district'`,
            `'school district (unified)'`, `'school district
            (elementary)'`, `'school district (secondary)'`,
            `'congressional district'`, `'state legislative district
            (upper chamber)'` or `'state legislative district (lower
            chamber)'`.
        state: The state's FIPS code or postal abbreviation.
        plan: For districts, which plan (see `PLANS`): a Congress (116,
            or 117, which kept its districts; 118, 119, 120), or a state
            legislative plan's first election year (2018, 2022, 2024,
            2026).
            Required for districts: no plan is right for every year.

    Returns:
        A DataFrame with each block's GEOID (`BLOCK`) and the GEOID of
        its geography (`GEOID`, as in TIGERweb and the Census Data API),
        which is missing for a block in none (e.g. outside every place,
        or water outside every district).

    Raises:
        ValueError: The level, state or plan is unknown, a district
            level has no plan, or the state has no such geographies
            (e.g. Nebraska has no lower chamber).
        uscensus.util.CensusError: A file could not be downloaded.

    Example:
        ```python
        districts = get_block_assignments(client, 'congressional district',
                                          state='WV', plan=118)
        ```
    """
    source = _Source(level, plan)
    code = _state(state)
    url = source.url(code)
    if url is None:
        raise ValueError(f'{level} GEOIDs begin block GEOIDs; no file needed')
    return source.read(fetch(client, url).content, code)


async def aget_block_assignments(
        client: httpx.AsyncClient,
        level: str,
        *,
        state: str,
        plan: int | None = None,
) -> pd.DataFrame:
    """See `get_block_assignments`."""
    source = _Source(level, plan)
    code = _state(state)
    url = source.url(code)
    if url is None:
        raise ValueError(f'{level} GEOIDs begin block GEOIDs; no file needed')
    return source.read((await afetch(client, url)).content, code)


def block_crosswalk(
        client: httpx.Client,
        from_level: str,
        to_level: str,
        *,
        state: str,
        from_plan: int | None = None,
        to_plan: int | None = None,
        measure: str = 'population',
        controls: pd.Series | None = None,
) -> pd.DataFrame:
    """An exact crosswalk between two geographies made of 2020 census
    blocks, by the census population (or housing units) of the blocks
    in each part.

    The levels are those of `get_block_assignments`, or `'county'`,
    `'tract'`, `'block group'` and `'block'`.  A source with no people
    is split by land area.  Use it for data on 2020 census geographies
    (e.g. the ACS from 2020 for tracts, from 2022 for congressional
    districts); for 2010 geographies, chain `uscensus.geo.get_crosswalk`
    first.

    For a year between censuses, `controls` scales the blocks of each
    county (or county subdivision) to the Population Estimates
    Program's estimate for it, as `uscensus.geo.population_weights`
    does.  County subdivision estimates also capture growth that
    differs within a county, so they change the weights of sources
    inside one county too.

    Args:
        client: The client to download the files and query TIGERweb
            with.
        from_level: The geography to move data from.
        to_level: The geography to move data to.
        state: The state's FIPS code or postal abbreviation; both
            geographies must be in it.
        from_plan: For district levels, the plan of `from_level`.
        to_plan: For district levels, the plan of `to_level`.
        measure: `'population'` or `'housing units'`.
        controls: Optional totals for the data's year, indexed by
            5-digit county or 10-digit county subdivision GEOIDs.
            Geographies without one (logged as a warning) keep their
            census counts.

    Returns:
        A crosswalk for `uscensus.geo.apply_crosswalk`: `FROM_GEOID`,
        `TO_GEOID`, `AREALAND_PART`, `POPULATION` (or `HOUSING_UNITS`),
        and `WEIGHT`, with a row without `TO_GEOID` for the part of a
        source in no target (e.g. outside every place).

    Raises:
        TypeError: `controls` is not a Series.
        ValueError: A level, state, plan or measure is unknown, a
            district level has no plan, or `controls` is not indexed by
            county or county subdivision GEOIDs.
        uscensus.util.CensusError: A download or TIGERweb query failed.

    Example:
        ```python
        # West Virginia's three districts of the 116th Congress onto the
        # two of the 118th
        crosswalk = block_crosswalk(client, 'congressional district',
                                    'congressional district', state='WV',
                                    from_plan=116, to_plan=118)
        moved = apply_crosswalk(districts_2021, crosswalk,
                                counts=['B01003_001E'],
                                moes=['B01003_001M'])
        ```
    """
    request = _Crosswalk(from_level, to_level, state, from_plan, to_plan,
                         measure, controls)
    assignments = []
    for source in request.sources():
        url = source.url(request.state)
        assignments.append(None if url is None else source.read(
            fetch(client, url).content, request.state))
    layer = find_layer(client, 'Census Blocks', vintage=2020)
    blocks = query_features(client, layer, state=request.state,
                            fields=request.fields(), geometry=False)
    return request.crosswalk(blocks, assignments)


async def ablock_crosswalk(
        client: httpx.AsyncClient,
        from_level: str,
        to_level: str,
        *,
        state: str,
        from_plan: int | None = None,
        to_plan: int | None = None,
        measure: str = 'population',
        controls: pd.Series | None = None,
) -> pd.DataFrame:
    """See `block_crosswalk`."""
    request = _Crosswalk(from_level, to_level, state, from_plan, to_plan,
                         measure, controls)

    async def assignments(source: _Source) -> pd.DataFrame | None:
        url = source.url(request.state)
        if url is None:
            return None
        return source.read((await afetch(client, url)).content,
                           request.state)

    async def blocks() -> pd.DataFrame:
        layer = await afind_layer(client, 'Census Blocks', vintage=2020)
        return await aquery_features(client, layer, state=request.state,
                                     fields=request.fields(),
                                     geometry=False)

    found, block_values = await asyncio.gather(
        asyncio.gather(*(assignments(s) for s in request.sources())),
        blocks())
    return request.crosswalk(block_values, list(found))
