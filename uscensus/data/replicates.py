"""The ACS Variance Replicate Tables: exact margins of error for sums and
ratios of ACS 5-year estimates.

The approximations in `uscensus.data.moe` ignore the covariance between
the estimates combined, and get worse as there are more of them.  The
[Variance Replicate Tables](https://www.census.gov/programs-surveys/acs/data/variance-tables.html)
have 80 replicate estimates for each published one, so a sum or ratio
can be computed 80 more times, and its margin of error found from how
much the results vary, as the Census Bureau does for its own tables.

1. `get_variance_replicates` gets a table for a level and year.
2. `combine_replicates` adds up its estimates, over geographies, lines
   of the table, or both.
3. `replicate_ratio` divides two of the results.

There are tables for 5-year estimates from 2010-2014 on, for `LEVELS`,
and for about 130 of the detailed tables, all of counts or aggregate
amounts (there are none of medians).  The files are large: a table for
one state's tracts is often tens of megabytes.

To move a table to another vintage's geographies, move the replicates as
counts, and the exact margins of error can be found afterwards, by
`combine_replicates` for larger areas, or `replicate_moe` for the moved
geographies themselves:

```python
moved = harmonize(client, tracts_2018, 2023, by='VARIABLE',
                  counts=['ESTIMATE', *REPLICATE_COLUMNS], moes=['MOE'])
moved['MOE'] = replicate_moe(moved['ESTIMATE'], moved[REPLICATE_COLUMNS])
```

Where the replicates do not vary, that margin is 0, which is right only for
controlled estimates: keep the `MOE` that `harmonize` gives there.

For any other statistic, compute it from the estimates and from each of
the `Var_Rep` columns, and give the results to
`uscensus.data.moe.replicate_moe`.

Example:
    The poverty rates of Providence, RI, and the rest of its county, from
    their tracts:

    ```python
    tracts = get_variance_replicates(client, 'B17001', 'tract', 2023,
                                     state='RI')
    tracts = tracts[tracts['GEOID'].str.startswith('44007')]
    city = contained_within(client, 'tract', 'place', '4459000', vintage=2023)
    areas = tracts['GEOID'].isin(city['GEOID']).map(
        {True: 'Providence', False: 'Rest of county'})
    sums = {line: combine_replicates(rows, 'AREA').set_index('AREA')
            for line, rows in tracts.assign(AREA=areas).groupby('VARIABLE')}
    replicate_ratio(sums['B17001_002E'], sums['B17001_001E'])
    ```
"""
import gzip
import io
import re
import zipfile
from collections.abc import Iterable, Sequence
from typing import IO

import httpx
import numpy as np
import pandas as pd

from uscensus.data.microdata import replicate_names
from uscensus.data.moe import replicate_moe, standard_error
from uscensus.geo.containment import AIANNH, GEOID_PARTS, LEVEL_ALIASES
from uscensus.geo.tigerweb import _state_code
from uscensus.util.errors import CensusHTTPError
from uscensus.util.webcache import afetch, fetch

REPLICATES_URL = ('https://www2.census.gov/programs-surveys/acs/'
                  'replicate_estimates/')

# The last year of the first 5-year period with replicate tables.
FIRST_YEAR = 2014

# The first year whose files are zipped rather than gzipped.
_FIRST_ZIP_YEAR = 2019

# The summary level code, which names the directory, of each geography
# level with replicate tables.
LEVELS = {
    'us': '010',
    'state': '040',
    'county': '050',
    'county subdivision': '060',
    'tract': '140',
    'block group': '150',
    'place': '160',
    AIANNH: '250',
    'metropolitan statistical area/micropolitan statistical area': '310',
    'congressional district': '500',
    'zip code tabulation area': '860',
}

# The levels with a file for each state, rather than one for the nation.
_STATE_FILES = {'tract', 'block group'}

# How many rows to read at a time: each has 80 replicates, so this is
# about 70 megabytes.
CHUNK_ROWS = 100_000

# The replicate estimates' columns, Var_Rep1 to Var_Rep80.
REPLICATE_COLUMNS = replicate_names('Var_Rep')

# The columns `combine_replicates` and `replicate_ratio` compute.
_STATISTICS = ['ESTIMATE', 'MOE', 'SE', 'CONTROLLED', *REPLICATE_COLUMNS]


# ---------------------------------------------------------------------------
# Getting the tables
# ---------------------------------------------------------------------------

class _Request:
    """A checked `get_variance_replicates` request."""

    def __init__(self, table: str, level: str, year: int, state: str | None,
                 variables: Iterable[str] | None) -> None:
        table = table.upper()
        if not re.fullmatch(r'[BC]\d{5}[A-Z]*', table):
            raise ValueError(f'Invalid table {table!r}: expected the ID of a '
                             "detailed table, e.g. 'B17001'")
        level = LEVEL_ALIASES.get(level, level)
        if level not in LEVELS:
            raise ValueError(
                f'No variance replicate tables for level {level!r}: expected '
                f'one of {", ".join(map(repr, LEVELS))}')
        year = int(year)
        if year < FIRST_YEAR:
            raise ValueError(
                f'Variance replicate tables start in {FIRST_YEAR} (2010-2014), '
                f'not {year}')
        self.state = None if state is None else _state_code(state)
        if level in _STATE_FILES and self.state is None:
            raise ValueError(f'Give a state for {level} replicates')
        if self.state is not None and (
                level == 'us' or GEOID_PARTS[level][0][0] != 'state'):
            raise ValueError(f'{level!r} geographies are not within states')
        if isinstance(variables, str):
            raise TypeError('variables must be a collection of names')
        self.lines = None if variables is None else {
            self._line(table, variable) for variable in variables}
        self.table = table
        self.level = level
        self.year = year
        name = f'{table}_{self.state}' if level in _STATE_FILES else table
        suffix = 'zip' if year >= _FIRST_ZIP_YEAR else 'gz'
        self.url = (f'{REPLICATES_URL}{year}/data/5-year/{LEVELS[level]}/'
                    f'{name}.csv.{suffix}')

    @staticmethod
    def _line(table: str, variable: str) -> int:
        match = re.fullmatch(rf'{table}_(\d{{3}})E', variable.upper())
        if not match:
            raise ValueError(f'{variable!r} is not an estimate in {table}, '
                             f'e.g. {table + "_001E"!r}')
        return int(match[1])

    def missing(self, error: CensusHTTPError) -> ValueError | None:
        """The error to raise for a file that does not exist."""
        if error.status_code != 404:
            return None
        return ValueError(
            f'No variance replicates of {self.table} for {self.level} in '
            f'{self.year}: only some detailed tables have them (see '
            'https://www.census.gov/programs-surveys/acs/data/'
            'variance-tables.html)')

    def read(self, content: bytes) -> pd.DataFrame:
        if self.year >= _FIRST_ZIP_YEAR:
            with zipfile.ZipFile(io.BytesIO(content)) as zf, zf.open(
                    zf.namelist()[0]) as file:
                return self._read(file)
        with gzip.open(io.BytesIO(content)) as file:
            return self._read(file)

    def _read(self, file: IO[bytes] | gzip.GzipFile) -> pd.DataFrame:
        text = {name: str for name in ('TBLID', 'GEOID', 'NAME', 'TITLE', 'CME')}
        frames = []
        with pd.read_csv(file, dtype=text, encoding='latin-1',
                         chunksize=CHUNK_ROWS) as reader:
            for chunk in reader:
                # Some years have 'estimate' and 'moe'.
                chunk = chunk.rename(columns={'estimate': 'ESTIMATE',
                                              'moe': 'MOE'})
                # The table's title and universe are rows of their own.
                keep = chunk['GEOID'].notna()
                if self.lines is not None:
                    keep &= chunk['ORDER'].isin(self.lines)
                if self.state is not None:
                    keep &= chunk['GEOID'].str.contains(f'US{self.state}')
                frames.append(chunk[keep])
        df = pd.concat(frames, ignore_index=True)
        controlled = df['CME'] == '*****'
        geoids = df['GEOID'].str.split('US', n=1).str[1]
        out = pd.concat([pd.DataFrame({
            # The nation has no code there; the Census Data API's is 1.
            'GEOID': geoids.mask(geoids == '', '1'),
            'NAME': df['NAME'],
            'VARIABLE': [f'{self.table}_{int(order):03}E'
                         for order in df['ORDER']],
            'TITLE': df['TITLE'],
            'ESTIMATE': df['ESTIMATE'],
            # Blank for controlled estimates in some years.
            'MOE': df['MOE'].mask(controlled, 0),
            'SE': df['SE'],
            'CONTROLLED': controlled,
        }), df[REPLICATE_COLUMNS]], axis=1)
        out.attrs = {'level': self.level, 'vintage': self.year,
                     'dataset': 'acs/acs5'}
        return out


def get_variance_replicates(
        client: httpx.Client,
        table: str,
        level: str,
        year: int,
        *,
        state: str | None = None,
        variables: Iterable[str] | None = None,
) -> pd.DataFrame:
    """Get an ACS 5-year table with its variance replicate estimates.

    Args:
        client: A sync client from `uscensus.util.make_client`.
        table: The detailed table's ID, e.g. `'B17001'`.  Only some have
            replicates; the Census Bureau
            [lists them](https://www.census.gov/programs-surveys/acs/data/variance-tables.html).
        level: The geography level, one of `LEVELS` (or `'zcta'`).
        year: The last year of the 5-year period, 2014 or later.
        state: A state to limit the geographies to, by FIPS code or
            postal abbreviation; required for tracts and block groups.
        variables: The estimates to keep, e.g. `['B17001_002E']`, by
            default all of the table's.  The whole file is downloaded
            anyway, but the result is much smaller.

    Returns:
        A row for each geography and estimate: `GEOID`, `NAME`,
        `VARIABLE` (its Census Data API name, e.g. `'B17001_002E'`),
        `TITLE` (the line's label), `ESTIMATE`, its published `MOE` and
        `SE`, `CONTROLLED` (whether it is controlled to an independent
        estimate, so that its margin of error is 0), and the replicates,
        `Var_Rep1` to `Var_Rep80`.  `attrs` records the level, vintage
        and dataset, as `QueryBuilder.query` does.

    Raises:
        ValueError: The table, level, year, state or a variable is
            invalid, or there are no replicates of the table.

    Example:
        ```python
        get_variance_replicates(client, 'B25003', 'county', 2023, state='RI')
        ```
    """
    request = _Request(table, level, year, state, variables)
    try:
        content = fetch(client, request.url).content
    except CensusHTTPError as e:
        if (missing := request.missing(e)) is not None:
            raise missing from e
        raise
    return request.read(content)


async def aget_variance_replicates(
        client: httpx.AsyncClient,
        table: str,
        level: str,
        year: int,
        *,
        state: str | None = None,
        variables: Iterable[str] | None = None,
) -> pd.DataFrame:
    """See `get_variance_replicates`."""
    request = _Request(table, level, year, state, variables)
    try:
        content = (await afetch(client, request.url)).content
    except CensusHTTPError as e:
        if (missing := request.missing(e)) is not None:
            raise missing from e
        raise
    return request.read(content)


# ---------------------------------------------------------------------------
# Combining estimates
# ---------------------------------------------------------------------------

def combine_replicates(data: pd.DataFrame, by: str | Sequence[str]
                       ) -> pd.DataFrame:
    """Add up estimates, with exact margins of error.

    The estimates of a group must not overlap: leave out a table's
    totals and subtotals when adding up its lines.

    Where every replicate of a sum equals it, their variation says
    nothing about its error.  The margin is then 0 if all of the
    estimates added are controlled, and otherwise (as for sums of
    estimates of 0) the largest of their published margins, as the
    tables' documentation suggests.  A sum of one estimate keeps its
    published margin.

    Args:
        data: From `get_variance_replicates`, or this function.
        by: The column or columns that identify the sums, e.g.
            `'VARIABLE'` to combine all of the geographies, `'GEOID'` to
            combine lines of the table, or columns you add.

    Returns:
        A row for each group, sorted: the `by` columns, `ESTIMATE`,
        `MOE`, `SE`, `CONTROLLED` and the replicates.  Rows with a
        missing `by` value are left out.  `attrs` keeps the dataset and
        vintage, and the level if `by` includes `'GEOID'` with GEOIDs of
        that level, so that `uscensus.geo.with_geometry` can use the
        result.

    Example:
        The counties' estimates, from their tracts:

        ```python
        tracts['COUNTY'] = tracts['GEOID'].str[:5]
        combine_replicates(tracts, ['COUNTY', 'VARIABLE'])
        ```
    """
    keys = [by] if isinstance(by, str) else list(by)
    groups = data.groupby(keys, sort=True)
    # A missing estimate makes the sum missing.
    sums = groups[['ESTIMATE', *REPLICATE_COLUMNS]].sum(skipna=False)
    published = groups['MOE'].max()
    controlled = _controlled(data).groupby(
        [data[key] for key in keys], sort=True).all()
    moe = replicate_moe(sums['ESTIMATE'], sums[REPLICATE_COLUMNS])
    moe = moe.mask((moe == 0) | (groups.size() == 1), published)
    out = _result(sums, moe.mask(controlled, 0), controlled).reset_index()
    out.attrs = dict(data.attrs)
    if not ('GEOID' in keys and _on_level(out['GEOID'], data.attrs.get('level'))):
        out.attrs.pop('level', None)
    return out


def _controlled(data: pd.DataFrame) -> pd.Series:
    """Which estimates are known to be controlled: `harmonize` leaves
    `CONTROLLED` missing for geographies that were split or merged."""
    return data['CONTROLLED'].eq(True).fillna(False).astype(np.bool_)


def _on_level(geoids: pd.Series, level: str | None) -> bool:
    """Whether GEOIDs have the length of a level's, e.g. not if tracts'
    were shortened to add them up to counties."""
    if level not in GEOID_PARTS:
        return False
    length = sum(size for _, size in GEOID_PARTS[level])
    return bool((geoids.str.len() == length).all())


def replicate_ratio(numerator: pd.DataFrame, denominator: pd.DataFrame
                    ) -> pd.DataFrame:
    """Divide estimates, with exact margins of error: for proportions,
    where the denominator includes the numerator, and other ratios.

    Args:
        numerator: Estimates from `get_variance_replicates` or
            `combine_replicates`.
        denominator: The estimates to divide them by, with the same
            index.

    Returns:
        `numerator`'s other columns, and the ratios' `ESTIMATE`, `MOE`,
        `SE`, `CONTROLLED` (whether both estimates are) and replicates,
        with the `attrs` they share.  Multiply by 100 for percentages.

        Where every replicate equals the ratio, the margin is 0 if both
        estimates are controlled; for a ratio of 0, the numerator's
        margin divided by the denominator; and otherwise, as for a
        proportion of 1, missing, since the replicates cannot give it.
        The tables' documentation has a formula for that case.

    Raises:
        ValueError: The indexes differ, or have duplicates.

    Example:
        Each county's share of housing units that are rented:

        ```python
        units = get_variance_replicates(client, 'B25003', 'county', 2023)
        lines = {line: rows.set_index('GEOID')
                 for line, rows in units.groupby('VARIABLE')}
        replicate_ratio(lines['B25003_003E'], lines['B25003_001E'])
        ```
    """
    if (not numerator.index.is_unique
            or not numerator.index.equals(denominator.index)):
        raise ValueError('numerator and denominator must have the same index, '
                         'without duplicates')
    columns = ['ESTIMATE', *REPLICATE_COLUMNS]
    below = denominator[columns].astype(float)
    ratios = numerator[columns] / below.mask(below == 0)
    # A replicate with a denominator of 0 counts as 0, as the tables'
    # documentation directs, unless the ratio itself is undefined.
    ratios[REPLICATE_COLUMNS] = ratios[REPLICATE_COLUMNS].mask(
        below[REPLICATE_COLUMNS] == 0, 0)
    controlled = _controlled(numerator) & _controlled(denominator)
    moe = replicate_moe(ratios['ESTIMATE'], ratios[REPLICATE_COLUMNS])
    fallback = (numerator['MOE'] / below['ESTIMATE']).where(
        ratios['ESTIMATE'] == 0)
    moe = moe.mask(moe == 0, fallback).mask(
        controlled & ratios['ESTIMATE'].notna(), 0)
    labels = numerator.drop(columns=_STATISTICS)
    out = pd.concat([labels, _result(ratios, moe, controlled)], axis=1)
    out.attrs = {key: value for key, value in numerator.attrs.items()
                 if denominator.attrs.get(key) == value}
    return out


def _result(estimates: pd.DataFrame, moe: pd.Series, controlled: pd.Series
            ) -> pd.DataFrame:
    """Estimates and replicates with their margins of error."""
    return pd.concat([
        pd.DataFrame({'ESTIMATE': estimates['ESTIMATE'], 'MOE': moe,
                      'SE': standard_error(moe),
                      'CONTROLLED': controlled.astype(np.bool_)}),
        estimates[REPLICATE_COLUMNS]], axis=1)
