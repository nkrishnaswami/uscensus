"""Which counties make up each metropolitan and micropolitan statistical
area (CBSA), metropolitan division and combined statistical area (CSA).

The Office of Management and Budget defines these areas from whole
counties, and revises them every few years; each revision is a
delineation (see `metro_delineation`).  The Census Bureau publishes
each delineation's counties as a spreadsheet, the delineation file; the Census Data API has no county-in-CBSA level, so these are the
only source.  `get_delineation` reads one:

```python
delineation = metro_delineation('acs/acs5', 2023)  # '2023-07'
counties = get_delineation(client, delineation)
counties[counties.CBSA == '39300'][['GEOID', 'COUNTY_NAME',
                                    'CENTRAL_OUTLYING']]
```

`metro_crosswalk` turns a revision into a crosswalk from counties to
CBSAs, metropolitan divisions or CSAs, for
`uscensus.geo.apply_crosswalk`, so county data (e.g. from another
source, or a table the Census Data API has only for counties) can be
added up for metropolitan areas:

```python
crosswalk = metro_crosswalk(client, delineation)
metros = apply_crosswalk(counties_data, crosswalk, counts=['B01003_001E'],
                         moes=['B01003_001M'], level=CBSA, vintage=2023)
```

Each ACS vintage and census uses one revision, which
`metro_delineation` gives; data
from different revisions should be compared only for areas whose
counties did not change.

Reading the spreadsheets (old `.xls` and newer `.xlsx` files) needs
python-calamine: `pip install uscensus[metro]`.
"""
import asyncio
import io

import httpx
import pandas as pd

from uscensus.geo.gazetteer import aget_gazetteer, get_gazetteer
from uscensus.util.webcache import afetch, fetch

DELINEATION_URL = ('https://www2.census.gov/programs-surveys/metro-micro/'
                   'geographies/reference-files/')

# The Census Data API's names of the levels.
CBSA = 'metropolitan statistical area/micropolitan statistical area'
METRO_DIVISION = 'metropolitan division'
CSA = 'combined statistical area'

# Each revision's delineation file, by the month OMB issued it (its
# bulletin): 13-01 (February 2013), 15-01 (July 2015), 17-01 (August
# 2017), 18-03 (April 2018), 18-04 (September 2018), 20-01 (March 2020)
# and 23-01 (July 2023).  The 2017 revision only renamed areas.
DELINEATIONS = {
    '2013-02': '2013/delineation-files/list1.xls',
    '2015-07': '2015/delineation-files/list1.xls',
    '2017-08': '2017/delineation-files/list1.xls',
    '2018-04': '2018/delineation-files/list1.xls',
    '2018-09': '2018/delineation-files/list1_Sep_2018.xls',
    '2020-03': '2020/delineation-files/list1_2020.xls',
    '2023-07': '2023/delineation-files/list1_2023.xlsx',
}

# The revision each ACS vintage (1-year and 5-year alike) uses, from
# the first vintage to use it: checked against the CBSA codes and names
# in the Census Data API for 2013-2024 (the 2017 revision's codes and
# names match the 2015 one's, which these vintages use).  Earlier
# vintages use the December 2009 revision, which has no file here.
_ACS_DELINEATIONS = {
    2013: '2013-02',
    2016: '2015-07',
    2019: '2018-09',
    2020: '2020-03',
    2023: '2023-07',
}

# The revision each census uses, checked likewise against the 2020
# census's (`dec/pl` and `dec/dhc`).  The 2010 census uses December
# 2009's.
_CENSUS_DELINEATIONS = {2020: '2020-03'}

# The spreadsheets' column headings, and the names given them here.
# The 2013 file says "Metro Division Code".
_COLUMNS = {
    'CBSA Code': 'CBSA',
    'Metropolitan Division Code': 'METRO_DIVISION',
    'Metro Division Code': 'METRO_DIVISION',
    'CSA Code': 'CSA',
    'CBSA Title': 'CBSA_TITLE',
    'Metropolitan/Micropolitan Statistical Area': 'CBSA_TYPE',
    'Metropolitan Division Title': 'METRO_DIVISION_TITLE',
    'CSA Title': 'CSA_TITLE',
    'County/County Equivalent': 'COUNTY_NAME',
    'State Name': 'STATE_NAME',
    'FIPS State Code': 'STATE',
    'FIPS County Code': 'COUNTY',
    'Central/Outlying County': 'CENTRAL_OUTLYING',
}
_ORDER = ['GEOID', 'STATE', 'COUNTY', 'COUNTY_NAME', 'STATE_NAME',
          'CBSA', 'CBSA_TITLE', 'CBSA_TYPE', 'METRO_DIVISION',
          'METRO_DIVISION_TITLE', 'CSA', 'CSA_TITLE', 'CENTRAL_OUTLYING']


# ---------------------------------------------------------------------------
# Revisions
# ---------------------------------------------------------------------------

def metro_delineation(dataset: str, vintage: int) -> str:
    """Return which delineation a dataset's vintage uses for its
    metropolitan areas.

    A delineation is the Office of Management and Budget's definition
    of these areas at one time: which counties make up each CBSA,
    metropolitan division and CSA, and their codes and titles.  OMB
    issues a new delineation in a bulletin every few years (after each
    census, and between censuses as population estimates change), and
    each Census Bureau product adopts one, usually some years after it
    is issued.  Data tabulated with different delineations can have
    different areas under the same code or title.

    Args:
        dataset: The dataset's path, e.g. `'acs/acs5'` or `'dec/dhc'`.
        vintage: Its year: 2013 or later for the ACS (its last year,
            for 5-year estimates; vintages after 2024 are assumed to use
            the latest revision here), or 2020 for the census.

    Returns:
        A key of `DELINEATIONS`, e.g. `'2023-07'`.

    Raises:
        ValueError: A dataset or vintage whose delineation is not
            available, such as the 2010 census or ACS vintages before
            2013, which use the December 2009 revision.

    Example:
        ```python
        metro_delineation('acs/acs5', 2023)  # '2023-07'
        metro_delineation('dec/dhc', 2020)  # '2020-03'
        ```
    """
    vintage = int(vintage)
    if dataset.startswith('acs/') and vintage >= min(_ACS_DELINEATIONS):
        return _ACS_DELINEATIONS[max(y for y in _ACS_DELINEATIONS
                                     if y <= vintage)]
    if dataset.startswith('dec/') and vintage in _CENSUS_DELINEATIONS:
        return _CENSUS_DELINEATIONS[vintage]
    raise ValueError(f"Don't know which delineation {dataset!r} {vintage} "
                     'uses: the ACS from 2013 and the 2020 census are known '
                     '(earlier data uses the December 2009 revision, which '
                     'is not available)')


def _url(delineation: str) -> str:
    if delineation not in DELINEATIONS:
        raise ValueError(
            f'Unknown delineation {delineation!r}: expected one of '
            f'{", ".join(map(repr, DELINEATIONS))}')
    return DELINEATION_URL + DELINEATIONS[delineation]


def _read(content: bytes, delineation: str) -> pd.DataFrame:
    """Read a delineation file: a title, a heading row beginning "CBSA
    Code", a row per county, then notes.
    """
    try:
        sheet = pd.read_excel(io.BytesIO(content), header=None, dtype=str,
                              engine='calamine')
    except ImportError as e:
        raise ImportError('Reading delineation files needs python-calamine: '
                          'install uscensus[metro]') from e
    first = sheet[0].str.strip()
    heading = first.index[first == 'CBSA Code']
    if heading.empty:
        raise ValueError('No "CBSA Code" heading in the delineation file')
    df = sheet.loc[heading[0] + 1:]
    df.columns = [str(c).strip() for c in sheet.loc[heading[0]]]
    df = df.rename(columns=_COLUMNS)
    df = df.apply(lambda column: column.str.strip()).replace('', None)
    df = df[df['CBSA'].str.fullmatch(r'\d{5}', na=False)].copy()
    df['CBSA_TYPE'] = df['CBSA_TYPE'].str.replace(' Statistical Area', '')
    df['GEOID'] = df['STATE'] + df['COUNTY']
    df = df[_ORDER].reset_index(drop=True)
    df.attrs = {'delineation': delineation}
    return df


# ---------------------------------------------------------------------------
# Crosswalks
# ---------------------------------------------------------------------------

def _crosswalk(delineation: pd.DataFrame, counties: pd.DataFrame,
               level: str) -> pd.DataFrame:
    """Join a delineation's counties to all the counties of its year,
    so that those in no target have a row without one.
    """
    if level == CBSA:
        targets = delineation['CBSA']
    elif level == METRO_DIVISION:
        targets = delineation['CBSA'] + delineation['METRO_DIVISION']
    else:
        targets = delineation['CSA']
    to = dict(zip(delineation['GEOID'], targets))
    crosswalk = pd.DataFrame({'FROM_GEOID': counties['GEOID']})
    crosswalk['TO_GEOID'] = crosswalk['FROM_GEOID'].map(to)
    crosswalk['WEIGHT'] = 1.0
    crosswalk.attrs = {'delineation': delineation.attrs.get('delineation'),
                       'level': level}
    return crosswalk


def _check_level(level: str) -> None:
    if level not in (CBSA, METRO_DIVISION, CSA):
        raise ValueError(f'Unknown level {level!r}: expected {CBSA!r}, '
                         f'{METRO_DIVISION!r} or {CSA!r}')


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def get_delineation(client: httpx.Client, delineation: str) -> pd.DataFrame:
    """Return the counties of every CBSA in a delineation, with their
    metropolitan divisions and CSAs.

    Args:
        client: The client to download with.
        delineation: A key of `DELINEATIONS`, the year and month of the
            revision (e.g. `'2023-07'`); `metro_delineation` gives a
            dataset's.

    Returns:
        A DataFrame with a row per county in a CBSA: `GEOID` (the
        county's), `STATE`, `COUNTY`, `COUNTY_NAME`, `STATE_NAME`,
        `CBSA`, `CBSA_TITLE`, `CBSA_TYPE` (`'Metropolitan'` or
        `'Micropolitan'`), `METRO_DIVISION` and `METRO_DIVISION_TITLE`
        (for the CBSAs divided into them), `CSA` and `CSA_TITLE` (for
        the CBSAs in one), and `CENTRAL_OUTLYING` (`'Central'` or
        `'Outlying'`).  Codes are strings, as the Census Data API gives
        them; `attrs['delineation']` records the revision.

    Raises:
        ValueError: An unknown delineation.
        ImportError: python-calamine is not installed.

    Example:
        ```python
        counties = get_delineation(client, '2023-07')
        counties.groupby('CBSA_TYPE').CBSA.nunique()
        ```
    """
    url = _url(delineation)
    return _read(fetch(client, url).content, delineation)


async def aget_delineation(
        client: httpx.AsyncClient,
        delineation: str,
) -> pd.DataFrame:
    """See `get_delineation`."""
    url = _url(delineation)
    return _read((await afetch(client, url)).content, delineation)


def metro_crosswalk(
        client: httpx.Client,
        delineation: str,
        level: str = CBSA,
) -> pd.DataFrame:
    """Return a crosswalk from counties to CBSAs, metropolitan divisions
    or CSAs, for `uscensus.geo.apply_crosswalk`.

    Every county of the delineation's year (from that year's Gazetteer
    file) has a row, with no `TO_GEOID` if it is in no target, so that
    `apply_crosswalk` drops it rather than passing it through.

    Args:
        client: The client to download with.
        delineation: A key of `DELINEATIONS`, e.g. from
            `metro_delineation`.
        level: `CBSA` (the default), `METRO_DIVISION` or `CSA`.
            Metropolitan division GEOIDs are the CBSA's code followed by
            the division's, as the Census Data API and TIGERweb give
            them.

    Returns:
        A DataFrame with `FROM_GEOID` (a county), `TO_GEOID` and
        `WEIGHT` (always 1, since the areas are made of whole
        counties).

    Raises:
        ValueError: An unknown delineation or level.
        ImportError: python-calamine is not installed.

    Example:
        ```python
        delineation = metro_delineation('acs/acs5', 2023)
        crosswalk = metro_crosswalk(client, delineation)
        metros = apply_crosswalk(counties_data, crosswalk,
                                 counts=['B01003_001E'],
                                 moes=['B01003_001M'],
                                 level=CBSA, vintage=2023)
        ```
    """
    _check_level(level)
    delineated = get_delineation(client, delineation)
    counties = get_gazetteer(client, 'county', int(delineation[:4]))
    return _crosswalk(delineated, counties, level)


async def ametro_crosswalk(
        client: httpx.AsyncClient,
        delineation: str,
        level: str = CBSA,
) -> pd.DataFrame:
    """See `metro_crosswalk`."""
    _check_level(level)
    delineated, counties = await asyncio.gather(
        aget_delineation(client, delineation),
        aget_gazetteer(client, 'county', int(delineation[:4])))
    return _crosswalk(delineated, counties, level)
