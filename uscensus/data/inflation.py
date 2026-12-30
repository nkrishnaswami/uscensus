"""Inflation adjustment of dollar-denominated ACS estimates (income,
rent, home value, energy costs), by chapter 10 of the Census Bureau's
ACS handbook,
[Using Dollar-Denominated Data](https://www.census.gov/content/dam/Census/library/publications/2020/acs/acs_general_handbook_2020_ch10.pdf).

ACS estimates are in the dollars of their vintage: a 1-year estimate in
that year's, a multiyear estimate in its last year's (e.g. 2017-2021
estimates in 2021 dollars).  To compare estimates of different
vintages, multiply the earlier one, and its margin of error, by the
ratio of a price index's annual averages for the two vintages
(`adjust_for_inflation`).  A query result's vintage is in
`df.attrs['vintage']`.  `uscensus.geo.harmonize` and
`uscensus.geo.apply_crosswalk` change that to the year of the
geographies the data moved to, and keep the data's own year in
`df.attrs['source_vintage']`: take the year from there when it is set.
Adjusting before or after moving the data gives the same result, since
both scale counts linearly; but medians and other non-counts are kept
only for geographies that did not change.

The handbook recommends the All Items CPI-U-RS (now named R-CPI-U-RS),
the Bureau of Labor Statistics' consumer price index for urban
consumers recomputed with current methods for every year since 1978.
`get_cpi` gets it, or any series from the BLS API, as annual averages
by year; `adjust_for_inflation` also takes any other index, as a
mapping from years to annual averages.  Use the same index, from the
same release, for both years: the R-CPI-U-RS applies current methods
to every past year, so the BLS revises its past values when methods
change, and adjustments made with an earlier release (such as the
handbook's examples) can differ slightly.

The adjustment uses a national index, so it does not reflect
differences in inflation between areas, nor between kinds of spending
such as housing and energy.

Example:
    Median household income in 2012-2016, in 2021 dollars, to compare
    with 2017-2021:

    ```python
    cpi = get_cpi(client, email='analyst@example.org')
    earlier_2021_dollars = adjust_for_inflation(
        earlier['B19013_001E'], cpi,
        from_year=earlier.attrs.get('source_vintage',
                                    earlier.attrs['vintage']),
        to_year=later.attrs['vintage'])
    ```

    The standard CPI-U from the BLS API instead:

    ```python
    cpi_u = get_cpi(client, CPI_U, registration_key=bls_key)
    ```
"""
import datetime
import io
from collections.abc import Iterator, Mapping
from importlib.metadata import PackageNotFoundError, version
from typing import Any

import httpx
import pandas as pd

from uscensus.util import CensusError, CensusHTTPError, afetch, fetch

# ----------------------------------------------------------------------
# Series

# The name `get_cpi` gives the series the handbook recommends, which the
# BLS publishes as a spreadsheet rather than through its API.
R_CPI_U_RS = 'R-CPI-U-RS'

# The BLS API series ID of the CPI for all urban consumers, all items,
# U.S. city average, not seasonally adjusted.
CPI_U = 'CUUR0000SA0'

# The BLS API series ID of the chained CPI for all urban consumers, all
# items, U.S. city average, not seasonally adjusted.
C_CPI_U = 'SUUR0000SA0'

# The R-CPI-U-RS spreadsheet: monthly indexes and annual averages
# (December 1977 = 100), linked from
# https://www.bls.gov/cpi/research-series/r-cpi-u-rs-home.htm.
R_CPI_U_RS_URL = ('https://www.bls.gov/cpi/research-series/'
                  'r-cpi-u-rs-allitems.xlsx')

# The BLS Public Data API, version 2.
BLS_API_URL = 'https://api.bls.gov/publicAPI/v2/timeseries/data/'

# The default first year of a series from the BLS API: the first year
# of ACS estimates.
FIRST_ACS_YEAR = 2005

# The most years the BLS API returns in one request, without and with a
# registration key (https://www.bls.gov/developers/api_faqs.htm).
_YEARS_PER_REQUEST = 10
_YEARS_PER_REQUEST_REGISTERED = 20

# The BLS API's period code for an annual average.
_ANNUAL_AVERAGE = 'M13'


class BLSError(CensusError):
    """The Bureau of Labor Statistics refused a request, or returned
    data that could not be read.
    """


# ----------------------------------------------------------------------
# Getting a series


def _check_email(email: str | None) -> str:
    if email is None:
        raise ValueError(
            f'The {R_CPI_U_RS} spreadsheet needs an email address: the '
            'BLS blocks automated downloads that do not identify a '
            'contact.  Pass email=..., or use a series from the BLS API '
            f'(e.g. {CPI_U!r}).')
    if '@' not in email or any(c.isspace() for c in email):
        raise ValueError(f'Not an email address: {email!r}')
    return email


def _spreadsheet_headers(email: str) -> dict[str, str]:
    # The BLS asks automated clients to identify a contact.  The
    # package's version is unknown when it is imported from a source
    # tree that was never installed.
    try:
        release = version('uscensus')
    except PackageNotFoundError:
        release = 'unknown'
    return {'User-Agent': f'uscensus/{release} ({email})'}


def _spreadsheet_error(error: CensusHTTPError) -> BLSError:
    return BLSError(
        f'The BLS refused the {R_CPI_U_RS} spreadsheet download '
        f'(status {error.status_code}).  It blocks clients it considers '
        'excessive or that do not identify a contact.')


def _cell_text(value: Any) -> str:
    return str(value).strip().upper() if pd.notna(value) else ''


def _parse_spreadsheet(content: bytes) -> pd.Series:
    """The annual averages in the R-CPI-U-RS spreadsheet: the column
    headed AVG (or ANNUAL) of the rows below the row headed YEAR.
    """
    try:
        sheet = pd.read_excel(io.BytesIO(content), header=None,
                              engine='calamine')
    except ImportError as e:
        raise ImportError(
            f'Reading the {R_CPI_U_RS} spreadsheet needs python-calamine: '
            'install uscensus[inflation]') from e
    for row, values in sheet.iterrows():
        cells = [_cell_text(value) for value in values]
        if 'YEAR' in cells:
            average = next((column for column, text in enumerate(cells)
                            if text.startswith(('AVG', 'ANNUAL'))), None)
            if average is not None:
                break
    else:
        raise BLSError(f'No YEAR and AVG columns in the {R_CPI_U_RS} '
                       'spreadsheet: has its layout changed?')
    year_column = cells.index('YEAR')
    rows = sheet.loc[row:].iloc[1:]
    years = pd.to_numeric(rows[year_column], errors='coerce')
    averages = pd.to_numeric(rows[average], errors='coerce')
    found = years.notna() & averages.notna()
    if not found.any():
        raise BLSError(f'No annual averages in the {R_CPI_U_RS} spreadsheet')
    return pd.Series(averages[found].to_numpy(dtype=float),
                     index=pd.Index(years[found].astype(int), name='year'),
                     name=R_CPI_U_RS)


def _api_requests(
        series: str,
        start_year: int,
        end_year: int,
        registration_key: str | None,
) -> Iterator[dict[str, Any]]:
    """The JSON bodies of the BLS API requests for `series` from
    `start_year` to `end_year`.  The key goes in the body rather than
    the URL, so it is neither logged nor cached.
    """
    step = (_YEARS_PER_REQUEST_REGISTERED if registration_key
            else _YEARS_PER_REQUEST)
    for first in range(start_year, end_year + 1, step):
        body: dict[str, Any] = {
            'seriesid': [series],
            'startyear': str(first),
            'endyear': str(min(first + step - 1, end_year)),
            'annualaverage': True,
        }
        if registration_key:
            body['registrationkey'] = registration_key
        yield body


def _parse_api(response: httpx.Response,
               series: str) -> tuple[dict[int, float], list[str]]:
    """The annual averages in a BLS API response: the published ones
    (period M13), or else the mean of a year's 12 monthly values; and
    the API's messages, which explain a series without data (e.g. one
    that does not exist), although the request succeeded.
    """
    try:
        payload = response.json()
        status = payload['status']
    except (ValueError, KeyError, TypeError) as e:
        raise BLSError('Unreadable BLS API response') from e
    messages = list(payload.get('message') or [])
    if status != 'REQUEST_SUCCEEDED':
        raise BLSError(
            f'BLS API request failed: {status}: {"; ".join(messages)}')
    annual: dict[int, float] = {}
    monthly: dict[int, list[float]] = {}
    for found in payload['Results']['series']:
        for point in found['data']:
            try:
                year, value = int(point['year']), float(point['value'])
            except ValueError:
                continue  # e.g. '-' for a value not available
            period = point['period']
            if period == _ANNUAL_AVERAGE:
                annual[year] = value
            elif period.startswith('M'):
                monthly.setdefault(year, []).append(value)
    for year, values in monthly.items():
        if year not in annual and len(values) == 12:
            annual[year] = round(sum(values) / 12, 3)
    return annual, messages


def _api_series(series: str, annual: dict[int, float],
                messages: list[str]) -> pd.Series:
    if not annual:
        reason = f': {"; ".join(dict.fromkeys(messages))}' if messages else ''
        raise BLSError(f'No annual averages for BLS series {series!r}{reason}')
    result = pd.Series(annual, name=series, dtype=float).sort_index()
    result.index.name = 'year'
    return result


def _check_years(start_year: int | None,
                 end_year: int | None) -> tuple[int, int]:
    start = FIRST_ACS_YEAR if start_year is None else start_year
    end = datetime.date.today().year if end_year is None else end_year
    if start > end:
        raise ValueError(f'start_year {start} is after end_year {end}')
    return start, end


def _select_years(cpi: pd.Series, start_year: int | None,
                  end_year: int | None) -> pd.Series:
    if start_year is not None:
        cpi = cpi[cpi.index >= start_year]
    if end_year is not None:
        cpi = cpi[cpi.index <= end_year]
    return cpi


def get_cpi(
        client: httpx.Client,
        series: str = R_CPI_U_RS,
        *,
        start_year: int | None = None,
        end_year: int | None = None,
        email: str | None = None,
        registration_key: str | None = None,
) -> pd.Series:
    """A price index's annual averages, for `adjust_for_inflation`.

    `R_CPI_U_RS`, the default, is the index the handbook recommends.
    The BLS publishes it only as a spreadsheet on bls.gov, which blocks
    automated downloads that do not identify a contact, so it needs an
    email address, sent in the request's User-Agent header.  Reading
    the spreadsheet needs python-calamine (`pip install
    uscensus[inflation]`).
    The client caches it like other downloads.

    Any other `series` is a BLS API series ID, such as `CPI_U`,
    `C_CPI_U` or a regional index (see
    https://www.bls.gov/cpi/factsheets/cpi-series-ids.htm).  The API
    works without a registration key, for fewer requests a day and
    fewer years a request; the key, if given, is sent in the body of a
    POST request, so it is neither logged nor cached.

    Args:
        client: An `httpx.Client`, usually from `make_client`.
        series: `R_CPI_U_RS` or a BLS API series ID.
        start_year: The first year to return.  From the BLS API, it
            defaults to 2005, the first year of ACS estimates; from the
            spreadsheet, to its first year with an annual average
            (1978).
        end_year: The last year to return; by default the latest one
            with an annual average.
        email: A contact email address, which the `R_CPI_U_RS`
            spreadsheet needs.
        registration_key: A BLS API registration key, if you have one
            (https://data.bls.gov/registrationEngine/).

    Returns:
        The annual averages as published, indexed by year and named
        after `series`.  A year with a month missing (e.g. October
        2025, during the 2025 lapse in appropriations) may still have
        one.

    Raises:
        ValueError: `R_CPI_U_RS` without an email address, or
            `start_year` after `end_year`.
        ImportError: Reading the spreadsheet needs python-calamine.
        BLSError: The BLS refused the request (e.g. the API's daily
            limit), or returned no annual averages.
        uscensus.util.CensusConnectionError: A connection failure,
            after the retries.

    Example:
        ```python
        cpi = get_cpi(client, email='analyst@example.org')
        cpi_u = get_cpi(client, CPI_U, start_year=2010)
        ```
    """
    if series == R_CPI_U_RS:
        headers = _spreadsheet_headers(_check_email(email))
        try:
            response = fetch(client, R_CPI_U_RS_URL, headers=headers)
        except CensusHTTPError as e:
            raise _spreadsheet_error(e) from e
        return _select_years(_parse_spreadsheet(response.content),
                             start_year, end_year)
    start, end = _check_years(start_year, end_year)
    annual: dict[int, float] = {}
    messages: list[str] = []
    for body in _api_requests(series, start, end, registration_key):
        response = fetch(client, BLS_API_URL, method='POST', json=body)
        found, said = _parse_api(response, series)
        annual |= found
        messages += said
    return _api_series(series, annual, messages)


async def aget_cpi(
        client: httpx.AsyncClient,
        series: str = R_CPI_U_RS,
        *,
        start_year: int | None = None,
        end_year: int | None = None,
        email: str | None = None,
        registration_key: str | None = None,
) -> pd.Series:
    """See `get_cpi`."""
    if series == R_CPI_U_RS:
        headers = _spreadsheet_headers(_check_email(email))
        try:
            response = await afetch(client, R_CPI_U_RS_URL, headers=headers)
        except CensusHTTPError as e:
            raise _spreadsheet_error(e) from e
        return _select_years(_parse_spreadsheet(response.content),
                             start_year, end_year)
    start, end = _check_years(start_year, end_year)
    annual: dict[int, float] = {}
    messages: list[str] = []
    for body in _api_requests(series, start, end, registration_key):
        response = await afetch(client, BLS_API_URL, method='POST', json=body)
        found, said = _parse_api(response, series)
        annual |= found
        messages += said
    return _api_series(series, annual, messages)


# ----------------------------------------------------------------------
# Adjusting estimates


def inflation_factor(
        cpi: Mapping[int, float] | pd.Series,
        *,
        from_year: int,
        to_year: int,
) -> float:
    """The factor converting dollars of one year to another's: the
    ratio of the index's annual averages (handbook chapter 10,
    formulas 1 and 2).

    Args:
        cpi: A price index's annual averages by year, e.g. from
            `get_cpi`.
        from_year: The year of the dollars to convert: an estimate's
            vintage (for a multiyear estimate, its last year).
        to_year: The year to convert them to.

    Returns:
        `cpi[to_year] / cpi[from_year]`.

    Raises:
        ValueError: The index has no annual average for one of the
            years.

    Example:
        ```python
        inflation_factor({2014: 348.3, 2015: 348.9},
                         from_year=2014, to_year=2015)  # 1.0017
        ```
    """
    missing = [year for year in (from_year, to_year) if year not in cpi]
    if missing:
        # A Series iterates over its values, so take its index.
        keys = cpi.index if isinstance(cpi, pd.Series) else cpi
        years = sorted(int(year) for year in keys)
        span = f'{years[0]}-{years[-1]}' if years else 'none'
        raise ValueError(f'No annual average for {missing} in the index '
                         f'(years: {span})')
    return float(cpi[to_year]) / float(cpi[from_year])


def adjust_for_inflation(
        values: Any,
        cpi: Mapping[int, float] | pd.Series,
        *,
        from_year: int,
        to_year: int,
) -> Any:
    """Dollar amounts converted from one year's dollars to another's
    (handbook chapter 10, formulas 1 and 2).

    Convert an estimate's margin of error the same way.

    Args:
        values: Dollar estimates or their margins of error: a number,
            NumPy array or pandas Series.
        cpi: A price index's annual averages by year, e.g. from
            `get_cpi`.
        from_year: The year of the dollars to convert: the estimates'
            vintage (for multiyear estimates, their last year).
        to_year: The year to convert them to.

    Returns:
        The amounts in `to_year` dollars.

    Raises:
        ValueError: The index has no annual average for one of the
            years.

    Example:
        ```python
        adjust_for_inflation(38400, {2014: 348.3, 2015: 348.9},
                             from_year=2014, to_year=2015)  # 38466
        ```
    """
    return values * inflation_factor(cpi, from_year=from_year,
                                     to_year=to_year)
