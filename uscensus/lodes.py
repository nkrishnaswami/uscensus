"""The LEHD Origin-Destination Employment Statistics (LODES): jobs by
where people work and where they live, for every census block, from
the Census Bureau's Longitudinal Employer-Household Dynamics program.

`get_lodes` reads one of the three kinds of LODES file, for a state
and year (2002 on, as far as each state's data goes):

- `'wac'` (workplace area characteristics): jobs by workplace block.
- `'rac'` (residence area characteristics): jobs by the workers' home
  blocks.
- `'od'` (origin-destination): jobs by home and workplace block
  together.  The `'main'` part has the jobs whose homes and workplaces
  are both in the state; the `'aux'` part, those whose workplaces are
  in the state and homes are in another.

Counts are by job type (`JOB_TYPES`, e.g. `'JT01'` for primary jobs)
and, in `'wac'` and `'rac'` files, by segment (`SEGMENTS`, e.g. jobs
paying $1,250 a month or less); each file has columns for age,
earnings and industry (and in `'wac'` and `'rac'` files, race,
ethnicity, education and sex; in `'wac'` files, firm age and size).
The LODES technical document defines them
(https://lehd.ces.census.gov/data/lodes/LODES8/LODESTechDoc8.5.pdf).

Blocks add up to block groups, tracts, counties and states by their
GEOIDs, and to places, county subdivisions, ZCTAs, CBSAs and
congressional and state legislative districts by each state's LODES
crosswalk (`get_lodes_crosswalk`):

```python
# Jobs in each Rhode Island tract, and flows between its places.
jobs = get_lodes(client, 'wac', 'RI', 2023, level='tract')
flows = get_lodes(client, 'od', 'RI', 2023, level='place')
```

Files are read in chunks of `CHUNK_ROWS` rows, each filtered and added
up before the next, so files much larger than memory (California's
origin-destination file is a gigabyte uncompressed) can be added up or
filtered with `within`, `home_within` or `work_within`.  Crosswalks
are read with only the columns needed, and with pyarrow's faster
parser if it is installed (`pip install uscensus[lodes]`), which
matters most for origin-destination files' homes in other states,
whose crosswalks are each read.

The blocks are the 2020 census's (LODES version 8), so results at
block, block group, tract, county and state level record
`attrs['vintage']` 2020.  The crosswalks' geographies are more recent:
results at those levels record `CROSSWALK_VINTAGE`.  The data's year is
in `attrs['source_vintage']`.  Results can go on to
`uscensus.geo.with_geometry` and, at the levels it handles other than
districts, `uscensus.geo.harmonize`.
"""
import asyncio
import importlib.util
import io
import re
from collections.abc import Generator, Iterable
from concurrent.futures import ThreadPoolExecutor
from typing import Literal

import httpx
import pandas as pd

from uscensus.geo.containment import LEVEL_ALIASES
from uscensus.geo.tigerweb import _STATE_FIPS, _state_code
from uscensus.util.errors import CensusHTTPError
from uscensus.util.webcache import _concurrency_limit, afetch, fetch

LODES_URL = 'https://lehd.ces.census.gov/data/lodes/LODES8/'

# The first year of LODES data; states joined in later years, and the
# federal job types (JT04, JT05) start in 2010.
FIRST_YEAR = 2002

# The census whose blocks LODES version 8 uses.
BLOCK_VINTAGE = 2020

# The year of the other geographies in the crosswalks: LODES 8.5 is based
# on the 2025 TIGER/Line files (the technical document's "Geography
# Vintage").  Update it for each release; a live test checks the release.
CROSSWALK_VINTAGE = 2025

# How many rows to read at a time: a few hundred megabytes of strings
# at most, however large the file.
CHUNK_ROWS = 1_000_000

# The most crosswalks to download at once: LEHD's server is shared, as
# TIGERweb is (`uscensus.geo.tigerweb.MAX_CONCURRENT_PAGES`).
MAX_CONCURRENT_DOWNLOADS = 4

KINDS = ('od', 'rac', 'wac')

# The parts of origin-destination files: homes in the state, or not.
PARTS = ('main', 'aux')

JOB_TYPES = {
    'JT00': 'All jobs',
    'JT01': 'Primary jobs',
    'JT02': 'All private jobs',
    'JT03': 'Private primary jobs',
    'JT04': 'All federal jobs',
    'JT05': 'Federal primary jobs',
}

SEGMENTS = {
    'S000': 'All workers',
    'SA01': 'Workers age 29 or younger',
    'SA02': 'Workers age 30 to 54',
    'SA03': 'Workers age 55 or older',
    'SE01': 'Jobs paying $1,250 a month or less',
    'SE02': 'Jobs paying $1,251 to $3,333 a month',
    'SE03': 'Jobs paying more than $3,333 a month',
    'SI01': 'Goods-producing industries',
    'SI02': 'Trade, transportation and utilities',
    'SI03': 'All other services',
}

# Levels that blocks add up to by the start of their GEOIDs, and how
# much of it.
_PREFIX_LEVELS = {
    'block': 15,
    'block group': 12,
    'tract': 11,
    'county': 5,
    'state': 2,
}

# Levels that blocks add up to through the crosswalk: its column of
# their GEOIDs, as a regular expression, since the congressional
# district column is named after the Congress (e.g. stcd119).
_CROSSWALK_LEVELS = {
    'place': r'stplc',
    'county subdivision': r'ctycsub',
    'zip code tabulation area': r'zcta',
    'metropolitan statistical area/micropolitan statistical area': r'cbsa',
    'congressional district': r'stcd\d+',
    'state legislative district (upper chamber)': r'stsldu',
    'state legislative district (lower chamber)': r'stsldl',
}

# A crosswalk code of all nines means the block is in no such
# geography (e.g. outside every place).
_NONE = re.compile(r'9+')

_STATE_USPS = {fips: usps for usps, fips in _STATE_FIPS.items()}


# ---------------------------------------------------------------------------
# Reading files
# ---------------------------------------------------------------------------

def _header(content: bytes) -> list[str]:
    """The column names of a gzipped CSV file."""
    with pd.read_csv(io.BytesIO(content), compression='gzip', dtype=str,
                     chunksize=1) as reader:
        return [str(c) for c in next(reader).columns]


def _crosswalk_column(content: bytes, level: str) -> str:
    pattern = re.compile(_CROSSWALK_LEVELS[level])
    found = [c for c in _header(content) if pattern.fullmatch(c)]
    if not found:
        raise ValueError(f'No {level!r} column in the LODES crosswalk')
    return found[0]


def _read_crosswalk(content: bytes,
                    usecols: list[str] | None = None) -> pd.DataFrame:
    """Read a crosswalk, all strings, with pyarrow's multithreaded
    parser if it is installed (the `lodes` extra): about three times as
    fast as pandas' own, which splits all 41 columns of every line even
    to keep two.  The results are the same.
    """
    engine: Literal['pyarrow', 'c'] = (
        'pyarrow' if importlib.util.find_spec('pyarrow') else 'c')
    return pd.read_csv(io.BytesIO(content), compression='gzip',
                       usecols=usecols, dtype=str, keep_default_na=False,
                       engine=engine)


def _mapping(content: bytes, level: str,
             blocks: set[str] | None = None) -> pd.Series:
    """Each block's GEOID at `level` from a state's crosswalk (None
    where it is in no such geography), reading only the two columns,
    and keeping only `blocks` if given.
    """
    column = _crosswalk_column(content, level)
    df = _read_crosswalk(content, ['tabblk2020', column])
    if blocks is not None:
        df = df[df['tabblk2020'].isin(blocks)]
    codes = df[column].where(~df[column].str.fullmatch(_NONE.pattern))
    return pd.Series(codes.to_numpy(), index=df['tabblk2020'].to_numpy())


def _prefixes(within: str | Iterable[str] | None, name: str) -> tuple[str, ...]:
    if within is None:
        return ()
    values = (within,) if isinstance(within, str) else tuple(within)
    bad = [v for v in values if not re.fullmatch(r'\d{1,15}', v)]
    if bad or not values:
        raise ValueError(f'{name} must be GEOID prefixes (e.g. a county\'s '
                         f'"44007"), not {bad or list(values)}')
    return values


# ---------------------------------------------------------------------------
# Requests
# ---------------------------------------------------------------------------

class _Request:
    """A checked `get_lodes` request."""

    def __init__(self, kind: str, state: str, year: int, job_type: str,
                 segment: str, part: str, level: str,
                 within: str | Iterable[str] | None,
                 home_within: str | Iterable[str] | None,
                 work_within: str | Iterable[str] | None) -> None:
        if kind not in KINDS:
            raise ValueError(f'Unknown kind {kind!r}: expected one of '
                             f'{", ".join(map(repr, KINDS))}')
        if job_type not in JOB_TYPES:
            raise ValueError(f'Unknown job type {job_type!r}: expected one '
                             f'of {", ".join(JOB_TYPES)}')
        if segment not in SEGMENTS:
            raise ValueError(f'Unknown segment {segment!r}: expected one of '
                             f'{", ".join(SEGMENTS)}')
        if part not in PARTS:
            raise ValueError(f'Unknown part {part!r}: expected one of '
                             f'{", ".join(map(repr, PARTS))}')
        level = LEVEL_ALIASES.get(level, level)
        if level not in _PREFIX_LEVELS and level not in _CROSSWALK_LEVELS:
            raise ValueError(
                f'Cannot add up LODES blocks to {level!r}: expected one of '
                f'{", ".join(map(repr, [*_PREFIX_LEVELS, *_CROSSWALK_LEVELS]))}')
        year = int(year)
        if year < FIRST_YEAR:
            raise ValueError(f'LODES starts in {FIRST_YEAR}, not {year}')
        if kind == 'od':
            if segment != 'S000':
                raise ValueError('Origin-destination files have a column '
                                 'for each segment; segment is for rac and '
                                 'wac files')
            if within is not None:
                raise ValueError('Use home_within or work_within for '
                                 'origin-destination files')
        else:
            if part != 'main':
                raise ValueError('part is for origin-destination files')
            if home_within is not None or work_within is not None:
                raise ValueError('home_within and work_within are for '
                                 'origin-destination files; use within')
        code = _state_code(state)
        if code not in _STATE_USPS:
            raise ValueError(f'No LODES files for state {state!r}')
        self.kind = kind
        self.state = _STATE_USPS[code].lower()
        self.year = year
        self.level = level
        self.name = (f'{self.state}_od_{part}_{job_type}_{year}' if kind == 'od'
                     else f'{self.state}_{kind}_{segment}_{job_type}_{year}')
        # Each block column, its result column, and the prefixes to keep.
        if kind == 'od':
            self.columns = {
                'w_geocode': ('WORK_GEOID', _prefixes(work_within,
                                                      'work_within')),
                'h_geocode': ('HOME_GEOID', _prefixes(home_within,
                                                      'home_within'))}
        else:
            block = 'w_geocode' if kind == 'wac' else 'h_geocode'
            self.columns = {block: ('GEOID', _prefixes(within, 'within'))}

    def _crosswalk_url(self, state: str) -> str:
        usps = _STATE_USPS[state].lower()
        return f'{LODES_URL}{usps}/{usps}_xwalk.csv.gz'

    def steps(self) -> Generator[list[str], list[bytes], pd.DataFrame]:
        """Yield lists of URLs to download (the file, then the
        crosswalks its blocks need, as they are found), receiving their
        content.
        """
        content, = yield [
            f'{LODES_URL}{self.state}/{self.kind}/{self.name}.csv.gz']
        own = _state_code(self.state)
        # Each state's blocks and their GEOIDs at the level: all of the
        # file's own state's, but only the blocks seen of the others'
        # (an auxiliary file's homes are in almost every state).
        mappings: dict[str, pd.Series] = {}
        frames = []
        with pd.read_csv(io.BytesIO(content), compression='gzip',
                         dtype={c: str for c in self.columns},
                         chunksize=CHUNK_ROWS) as reader:
            for chunk in reader:
                chunk = chunk.drop(columns='createdate', errors='ignore')
                for column, (_, prefixes) in self.columns.items():
                    if prefixes:
                        chunk = chunk[chunk[column].str.startswith(prefixes)]
                mapping = pd.Series(dtype=object)
                if self.level in _CROSSWALK_LEVELS:
                    needed = self._needed(chunk, mappings, own)
                    found = yield [self._crosswalk_url(state)
                                   for state in needed]
                    for (state, blocks), part in zip(needed.items(), found,
                                                     strict=True):
                        if blocks is not None and state in mappings:
                            blocks |= set(mappings[state].index)
                        mappings[state] = _mapping(part, self.level, blocks)
                    if mappings:
                        mapping = pd.concat(list(mappings.values()))
                frames.append(self._add_up(chunk, mapping))
        result = pd.concat(frames, ignore_index=True)
        if self.level != 'block':
            # Geographies split across chunks: add up their parts.
            keys = [name for name, _ in self.columns.values()]
            result = result.groupby(keys, sort=True).sum().reset_index()
        result.attrs = {
            'level': self.level,
            'dataset': 'lodes',
            'vintage': (BLOCK_VINTAGE if self.level in _PREFIX_LEVELS
                        else CROSSWALK_VINTAGE),
            'source_vintage': self.year,
        }
        return result

    def _needed(self, chunk: pd.DataFrame, mappings: dict[str, pd.Series],
                own: str) -> dict[str, set[str] | None]:
        """The states whose crosswalks a chunk needs read, with the
        blocks to keep (None: all, for the file's own state): those not
        read yet, and others with blocks not kept.  States without a
        crosswalk (e.g. homes abroad) stay unmapped, so their blocks
        are dropped.
        """
        blocks = pd.unique(pd.concat([chunk[c] for c in self.columns]))
        by_state: dict[str, set[str]] = {}
        for block in blocks:
            by_state.setdefault(block[:2], set()).add(block)
        needed: dict[str, set[str] | None] = {}
        for state, found in sorted(by_state.items()):
            if state not in _STATE_USPS:
                continue
            if state == own:
                if state not in mappings:
                    needed[state] = None
            elif state not in mappings or not found <= set(mappings[state].index):
                needed[state] = found
        return needed

    def _add_up(self, chunk: pd.DataFrame,
                mapping: pd.Series) -> pd.DataFrame:
        """Replace a chunk's block columns with the level's GEOIDs and
        add up its counts (except at block level).
        """
        renamed = {}
        for column, (name, _) in self.columns.items():
            if self.level in _CROSSWALK_LEVELS:
                renamed[name] = chunk[column].map(mapping)
            else:
                renamed[name] = chunk[column].str[:_PREFIX_LEVELS[self.level]]
        chunk = pd.concat([pd.DataFrame(renamed, index=chunk.index),
                           chunk.drop(columns=list(self.columns))], axis=1)
        if self.level == 'block':
            return chunk.reset_index(drop=True)
        keys = list(renamed)
        return chunk.groupby(keys, sort=False).sum().reset_index()


def _crosswalk_steps(state: str,
                     columns: Iterable[str] | None
                     ) -> Generator[list[str], list[bytes], pd.DataFrame]:
    code = _state_code(state)
    if code not in _STATE_USPS:
        raise ValueError(f'No LODES files for state {state!r}')
    usps = _STATE_USPS[code].lower()
    content, = yield [f'{LODES_URL}{usps}/{usps}_xwalk.csv.gz']
    usecols = None
    if columns is not None:
        header = _header(content)
        wanted = ['tabblk2020', *(c for c in columns if c != 'tabblk2020')]
        if missing := [c for c in wanted if c not in header]:
            raise ValueError(f'No such crosswalk columns: {missing}')
        usecols = wanted
    df = _read_crosswalk(content, usecols)
    for column in ('blklatdd', 'blklondd'):
        if column in df.columns:
            df[column] = pd.to_numeric(df[column])
    return df


def _missing(error: CensusHTTPError, url: str) -> ValueError | None:
    if error.status_code != 404:
        return None
    return ValueError(
        f'No LODES file {url.rsplit("/", 1)[-1]}: not every state has '
        'every year, and the federal job types start in 2010')


def _get(client: httpx.Client, url: str) -> bytes:
    try:
        return fetch(client, url).content
    except CensusHTTPError as e:
        if (missing := _missing(e, url)) is not None:
            raise missing from e
        raise


def _run(client: httpx.Client,
         steps: Generator[list[str], list[bytes], pd.DataFrame]
         ) -> pd.DataFrame:
    try:
        urls = next(steps)
        while True:
            # httpx clients and the cache are thread-safe.
            with ThreadPoolExecutor(MAX_CONCURRENT_DOWNLOADS) as pool:
                urls = steps.send(list(pool.map(
                    lambda url: _get(client, url), urls)))
    except StopIteration as done:
        return done.value


async def _arun(client: httpx.AsyncClient,
                steps: Generator[list[str], list[bytes], pd.DataFrame]
                ) -> pd.DataFrame:
    limit = _concurrency_limit(client, 'lodes', MAX_CONCURRENT_DOWNLOADS)

    async def get(url: str) -> bytes:
        async with limit:
            try:
                return (await afetch(client, url)).content
            except CensusHTTPError as e:
                if (missing := _missing(e, url)) is not None:
                    raise missing from e
                raise

    try:
        urls = next(steps)
        while True:
            urls = steps.send(list(await asyncio.gather(*map(get, urls))))
    except StopIteration as done:
        return done.value


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def get_lodes(
        client: httpx.Client,
        kind: str,
        state: str,
        year: int,
        *,
        job_type: str = 'JT00',
        segment: str = 'S000',
        part: str = 'main',
        level: str = 'block',
        within: str | Iterable[str] | None = None,
        home_within: str | Iterable[str] | None = None,
        work_within: str | Iterable[str] | None = None,
) -> pd.DataFrame:
    """Return a LODES file's jobs, optionally filtered and added up to
    larger geographies.

    Args:
        client: The client to download with.
        kind: `'wac'` (by workplace), `'rac'` (by home) or `'od'` (by
            home and workplace).
        state: The state (FIPS code or postal abbreviation): for `'od'`
            files, the workplaces' state.
        year: The year of the jobs, 2002 or later.
        job_type: A key of `JOB_TYPES`.
        segment: For `'wac'` and `'rac'` files, a key of `SEGMENTS`.
            (`'od'` files have a column for each segment.)
        part: For `'od'` files: `'main'`, homes in the state, or
            `'aux'`, homes in other states.
        level: The geographies to add the blocks up to: `'block'` (the
            default: no adding up), `'block group'`, `'tract'`,
            `'county'`, `'state'`, `'place'`, `'county subdivision'`,
            `'zip code tabulation area'` (or `'zcta'`),
            `'metropolitan statistical area/micropolitan statistical
            area'`, `'congressional district'` or a state legislative
            district level.  For the last ones, from `'place'`, blocks
            in no such geography (e.g. outside every place) are
            dropped, and the geographies are those of the LODES
            release (e.g. the congressional districts in effect when
            it was published), whatever the year of the jobs.
        within: For `'wac'` and `'rac'` files, keep only blocks whose
            GEOIDs begin with this, or one of these (e.g. a county's
            `'44007'`).
        home_within: For `'od'` files, likewise for homes.
        work_within: For `'od'` files, likewise for workplaces.

    Returns:
        A DataFrame with a row per geography (`'wac'`, `'rac'`), or
        pair of geographies (`'od'`), and the file's count columns
        (e.g. `C000`, all jobs, and `CNS01`-`CNS20`, jobs by industry;
        `S000` and its segments in `'od'` files).  The geographies'
        GEOIDs are in `GEOID` (`'wac'`, `'rac'`), or `WORK_GEOID` and
        `HOME_GEOID` (`'od'`).  `attrs` record the `level`, the year
        of the jobs (`source_vintage`) and the year of the geographies
        (`vintage`: 2020 for blocks, block groups, tracts, counties and
        states, and `CROSSWALK_VINTAGE` for others).

    Raises:
        ValueError: An unknown kind, job type, segment, part or level,
            arguments for another kind of file, invalid GEOID prefixes,
            or a file LODES does not have (not every state has every
            year).

    Example:
        ```python
        # Where people who work in Providence (city) live, by county.
        commutes = get_lodes(client, 'od', 'RI', 2023, level='county',
                             work_within='44007')
        commutes.sort_values('S000', ascending=False).head()
        ```
    """
    request = _Request(kind, state, year, job_type, segment, part, level,
                       within, home_within, work_within)
    return _run(client, request.steps())


async def aget_lodes(
        client: httpx.AsyncClient,
        kind: str,
        state: str,
        year: int,
        *,
        job_type: str = 'JT00',
        segment: str = 'S000',
        part: str = 'main',
        level: str = 'block',
        within: str | Iterable[str] | None = None,
        home_within: str | Iterable[str] | None = None,
        work_within: str | Iterable[str] | None = None,
) -> pd.DataFrame:
    """See `get_lodes`."""
    request = _Request(kind, state, year, job_type, segment, part, level,
                       within, home_within, work_within)
    return await _arun(client, request.steps())


def get_lodes_crosswalk(
        client: httpx.Client,
        state: str,
        *,
        columns: Iterable[str] | None = None,
) -> pd.DataFrame:
    """Return a state's LODES crosswalk: each 2020 block's geographies.

    Args:
        client: The client to download with.
        state: The state (FIPS code or postal abbreviation).
        columns: Only these columns (and `tabblk2020`, the block's
            GEOID), to save memory: California's crosswalk takes over a
            gigabyte with all of them.

    Returns:
        A DataFrame with a row per block: `tabblk2020`, then codes and
        names of its county (`cty`, `ctyname`), tract, block group,
        CBSA, ZCTA, place (`stplc`), county subdivision, congressional
        district (e.g. `stcd119`), state legislative districts, school
        district, tribal areas, military installation and workforce
        investment board, as of the LODES release, and its internal
        point (`blklatdd`, `blklondd`).  Codes of all nines mean no
        such geography.

    Raises:
        ValueError: An invalid state, or columns the crosswalk does not
            have.

    Example:
        ```python
        blocks = get_lodes_crosswalk(client, 'RI', columns=['stplc'])
        ```
    """
    return _run(client, _crosswalk_steps(state, columns))


async def aget_lodes_crosswalk(
        client: httpx.AsyncClient,
        state: str,
        *,
        columns: Iterable[str] | None = None,
) -> pd.DataFrame:
    """See `get_lodes_crosswalk`."""
    return await _arun(client, _crosswalk_steps(state, columns))
