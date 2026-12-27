"""The Census Bureau's Gazetteer files: the land and water area and
internal point of every geography of a level, for a year.

`get_gazetteer` reads them for the 2010 census and for every year from
2012, for states (from 2024), counties, county subdivisions, places,
tracts, ZCTAs, congressional and state legislative districts, school
districts, metropolitan and micropolitan statistical areas (CBSAs),
urban areas, and American Indian, Alaska Native and Native Hawaiian
areas.  Areas are in square meters (`ALAND`, `AWATER`) and square
miles (`ALAND_SQMI`, `AWATER_SQMI`), so densities need no boundaries:

```python
counties = get_gazetteer(client, 'county', 2023, state='RI')
population = (QueryBuilder(acs).set_fields('B01003_001E')
              .set_geo_for('county', '*').add_geo_in('state', '44').query())
joined = population.assign(GEOID=geoid(population)).merge(counties, on='GEOID')
joined['density'] = joined['B01003_001E'] / joined['ALAND_SQMI']
```

The internal point (`INTPTLAT`, `INTPTLONG`) is inside the geography,
unlike a centroid, which can fall outside an irregular one.  The 2010
files also have the census population and housing units (`POP10`,
`HU10`).

Results record their level and year in `attrs['level']` and
`attrs['vintage']`, as Census Data API results do, so
`uscensus.geo.with_geometry` can add boundaries to them.

Each year's files are found from its directory listing, since their
names vary (e.g. congressional districts are named after the Congress:
`2023_Gaz_118CDs_national.zip`).  Columns keep the files' names; codes
stay strings, with their leading zeros.
"""
import io
import re
import zipfile
from collections.abc import Generator

import httpx
import pandas as pd

from uscensus.geo.containment import LEVEL_ALIASES
from uscensus.geo.tigerweb import _state_code
from uscensus.util.webcache import afetch, fetch

GAZETTEER_URL = 'https://www2.census.gov/geo/docs/maps-data/data/gazetteer/'

# The 2010 census's files are at the top level; each year's from 2012 is
# in its own directory.  There are no 2011 files.
FIRST_YEAR = 2012
CENSUS_YEAR = 2010

# The file names of each Census Data API level, after the year's prefix
# (`2023_Gaz_`, or `Gaz_` for 2010), as regular expressions: they vary
# between years (`place` and `places`, `ua` with and without
# `_national`, congressional districts by Congress, `112CDs` or `cd111`).
_FILES = {
    'state': r'state_national',
    'county': r'counties_national',
    'county subdivision': r'cousubs_national',
    'place': r'places?_national',
    'tract': r'tracts_national',
    'zip code tabulation area': r'zcta5?_national',
    'congressional district': r'(?:\d+CDs|cd\d+)_national',
    'state legislative district (upper chamber)': r'sldu_national',
    'state legislative district (lower chamber)': r'sldl_national',
    'school district (unified)': r'unsd_national',
    'school district (elementary)': r'elsd_national',
    'school district (secondary)': r'scsd_national',
    'metropolitan statistical area/micropolitan statistical area':
        r'cbsa_national',
    'urban area': r'ua(?:_national)?',
    'american indian area/alaska native area/hawaiian home land':
        r'aiannh(?:_national)?',
}

# The levels with a file per state too (from 2012), much smaller than
# the national file for tracts: their names in those files.
_STATE_FILES = {
    'county': 'counties',
    'county subdivision': 'cousubs',
    'place': 'place',
    'tract': 'tracts',
}

# The levels whose GEOIDs begin with the state's code, so that `state`
# can select them.
_IN_STATES = {
    'state', 'county', 'county subdivision', 'place', 'tract',
    'congressional district',
    'state legislative district (upper chamber)',
    'state legislative district (lower chamber)',
    'school district (unified)', 'school district (elementary)',
    'school district (secondary)',
}

# The numeric columns; the others (codes, names, flags) stay strings.
_NUMERIC = ('ALAND', 'AWATER', 'ALAND_SQMI', 'AWATER_SQMI', 'INTPTLAT',
            'INTPTLONG', 'POP10', 'HU10')


# ---------------------------------------------------------------------------
# Finding and reading the files
# ---------------------------------------------------------------------------

def _directory(year: int) -> str:
    return (GAZETTEER_URL if year == CENSUS_YEAR
            else f'{GAZETTEER_URL}{year}_Gazetteer/')


def _find(listing: bytes, level: str, year: int,
          state: str | None) -> str | None:
    """The name of the file to read from a directory listing: the
    state's own file if there is one, else the national one.
    """
    names = re.findall(r'href="([^"?/]+)"', listing.decode('latin-1'))
    if state is not None and level in _STATE_FILES and year != CENSUS_YEAR:
        own = re.compile(rf'{year}_gaz_{_STATE_FILES[level]}_{state}\.txt',
                         re.IGNORECASE)
        found = [n for n in names if own.fullmatch(n)]
        if found:
            return found[0]
    prefix = 'Gaz_' if year == CENSUS_YEAR else f'{year}_Gaz_'
    national = re.compile(rf'{prefix}(?:{_FILES[level]})\.zip',
                          re.IGNORECASE)
    found = [n for n in names if national.fullmatch(n)]
    return found[0] if found else None


def _read(content: bytes) -> pd.DataFrame:
    """Read a Gazetteer file, or the one in a zip: tab-delimited and
    padded with spaces through 2024 (Latin-1 in 2010 and 2012), and
    pipe-delimited from 2025.
    """
    if content[:2] == b'PK':
        with zipfile.ZipFile(io.BytesIO(content)) as zf:
            name = next(n for n in zf.namelist() if n.endswith('.txt'))
            content = zf.read(name)
    try:
        text = content.decode('utf-8-sig')
    except UnicodeDecodeError:
        text = content.decode('latin-1')
    header = text.split('\n', 1)[0]
    df = pd.read_csv(io.StringIO(text), sep='|' if '|' in header else '\t',
                     dtype=str, keep_default_na=False)
    df.columns = [str(c).strip() for c in df.columns]
    df = df.loc[:, [c for c in df.columns
                    if c and not c.startswith('Unnamed')]]
    df = df.apply(lambda column: column.str.strip()).replace('', None)
    for column in _NUMERIC:
        if column in df.columns:
            df[column] = pd.to_numeric(df[column])
    return df


class _Request:
    """A checked `get_gazetteer` request."""

    def __init__(self, level: str, year: int, state: str | None) -> None:
        level = LEVEL_ALIASES.get(level, level)
        if level not in _FILES:
            raise ValueError(
                f'No Gazetteer file for level {level!r}: expected one of '
                f'{", ".join(map(repr, _FILES))}')
        year = int(year)
        if year != CENSUS_YEAR and year < FIRST_YEAR:
            raise ValueError(f'No Gazetteer files for {year}: they are for '
                             f'{CENSUS_YEAR} and from {FIRST_YEAR}')
        if state is not None and level not in _IN_STATES:
            raise ValueError(f'{level!r} geographies are not within '
                             'states, so state cannot select them')
        self.level = level
        self.year = year
        self.state = None if state is None else _state_code(state)

    def steps(self) -> Generator[str, bytes, pd.DataFrame]:
        """Yield the URLs to download, receiving their content."""
        directory = _directory(self.year)
        listing = yield directory
        name = _find(listing, self.level, self.year, self.state)
        if name is None:
            raise ValueError(f'No Gazetteer file for {self.level!r} in '
                             f'{self.year}')
        df = _read((yield f'{directory}{name}'))
        if self.state is not None:
            df = df[df['GEOID'].str[:2] == self.state]
        df = df.reset_index(drop=True)
        df.attrs = {'level': self.level, 'vintage': self.year}
        return df


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def get_gazetteer(
        client: httpx.Client,
        level: str,
        year: int,
        *,
        state: str | None = None,
) -> pd.DataFrame:
    """Return the Gazetteer file of a geography level for a year: each
    geography's land and water area and internal point.

    Args:
        client: The client to download with.
        level: A Census Data API geography level: `'state'` (from
            2024), `'county'`, `'county subdivision'`, `'place'`,
            `'tract'`, `'zip code tabulation area'` (or `'zcta'`),
            `'congressional district'`, the state legislative and
            school district levels,
            `'metropolitan statistical area/micropolitan statistical
            area'`, `'urban area'`, or
            `'american indian area/alaska native area/hawaiian home
            land'`.
        year: The year of the geographies: 2010, or 2012 or later.  Not
            every level has a file every year (e.g. there is none for
            CBSAs in 2022).
        state: Only this state's geographies (FIPS code or postal
            abbreviation), for levels within states.  Counties, county
            subdivisions, places and tracts then come from the state's
            own, smaller file.

    Returns:
        A DataFrame with the file's columns: typically `USPS` (the
        state's postal abbreviation), `GEOID`, `ANSICODE` (the GNIS
        ID), `NAME`, `ALAND` and `AWATER` (square meters),
        `ALAND_SQMI` and `AWATER_SQMI` (square miles), and `INTPTLAT`
        and `INTPTLONG` (the internal point).  Some levels have more
        (e.g. places' `LSAD` and `FUNCSTAT`, CBSAs' `CSAFP` and
        `CBSA_TYPE`), some fewer (tracts and districts have no names),
        and files from 2025 add `GEOIDFQ` (e.g. `'0500000US44001'`).
        `attrs['level']` and `attrs['vintage']` record the level and
        year, as for Census Data API results, so the result can go to
        `uscensus.geo.with_geometry`.

    Raises:
        ValueError: For an unknown level, a year without Gazetteer
            files, a level without a file that year, or `state` for a
            level not within states.

    Example:
        ```python
        tracts = get_gazetteer(client, 'tract', 2023, state='RI')
        tracts[['GEOID', 'ALAND_SQMI', 'INTPTLAT', 'INTPTLONG']]
        ```
    """
    steps = _Request(level, year, state).steps()
    try:
        url = next(steps)
        while True:
            url = steps.send(fetch(client, url).content)
    except StopIteration as done:
        return done.value


async def aget_gazetteer(
        client: httpx.AsyncClient,
        level: str,
        year: int,
        *,
        state: str | None = None,
) -> pd.DataFrame:
    """See `get_gazetteer`."""
    steps = _Request(level, year, state).steps()
    try:
        url = next(steps)
        while True:
            url = steps.send((await afetch(client, url)).content)
    except StopIteration as done:
        return done.value
