"""Inflation adjustment, checked against the worked examples in chapter
10 of the ACS handbook (2020), and getting price indexes from fake BLS
servers."""
import configparser
import datetime
import io
import json
from collections.abc import Iterator
from importlib.metadata import PackageNotFoundError
from pathlib import Path

import httpx
import openpyxl
import pandas as pd
import pytest

from uscensus.data import (
    CPI_U,
    R_CPI_U_RS,
    BLSError,
    adjust_for_inflation,
    aget_cpi,
    get_cpi,
    inflation,
    inflation_factor,
)
from uscensus.util import CensusConnectionError, make_client, webcache

EMAIL = 'analyst@example.org'

# ----------------------------------------------------------------------
# Adjusting estimates

# The CPI-U-RS annual averages in the handbook's examples.
HANDBOOK_CPI = {2009: 315.2, 2014: 348.3, 2015: 348.9, 2016: 353.4,
                2017: 361.0, 2018: 369.8}


def test_adjust_single_year_estimate() -> None:
    """Median value of owner-occupied mobile homes, 2014 in 2015 dollars."""
    adjusted = adjust_for_inflation(38400, HANDBOOK_CPI,
                                    from_year=2014, to_year=2015)
    assert round(adjusted) == 38466


def test_adjust_multiyear_estimate() -> None:
    """2005-2009 median value in 2014 dollars, for 2010-2014."""
    adjusted = adjust_for_inflation(40800, HANDBOOK_CPI,
                                    from_year=2009, to_year=2014)
    assert round(adjusted) == 45085


def test_adjust_series() -> None:
    """Table 10.1: incomes of each year in 2018 dollars."""
    incomes = pd.Series({2017: 30000, 2016: 25000, 2015: 20000, 2014: 15000})
    adjusted = {year: round(adjust_for_inflation(
        income, pd.Series(HANDBOOK_CPI), from_year=year, to_year=2018))
        for year, income in incomes.items()}
    assert adjusted == {2017: 30731, 2016: 26160, 2015: 21198, 2014: 15926}
    moes = adjust_for_inflation(pd.Series([1000, 2000], index=['a', 'b']),
                                HANDBOOK_CPI, from_year=2014, to_year=2015)
    assert moes.to_dict() == pytest.approx({'a': 1001.72, 'b': 2003.45},
                                           abs=0.01)


def test_inflation_factor() -> None:
    assert inflation_factor(HANDBOOK_CPI, from_year=2014,
                            to_year=2014) == 1
    assert inflation_factor(HANDBOOK_CPI, from_year=2018,
                            to_year=2014) == pytest.approx(348.3 / 369.8)


@pytest.mark.parametrize('cpi', [HANDBOOK_CPI, pd.Series(HANDBOOK_CPI)])
def test_inflation_factor_missing_year(cpi) -> None:
    with pytest.raises(ValueError, match=r'No annual average for \[2024\] '
                       r'in the index \(years: 2009-2018\)'):
        inflation_factor(cpi, from_year=2014, to_year=2024)


def test_inflation_factor_empty_index() -> None:
    with pytest.raises(ValueError, match=r'years: none'):
        inflation_factor({}, from_year=2014, to_year=2015)


# ----------------------------------------------------------------------
# Fake BLS servers


def _api_response(series: str, points: list[tuple[int, str, str]],
                  status: str = 'REQUEST_SUCCEEDED',
                  message: list[str] | None = None) -> dict:
    return {
        'status': status,
        'message': message or [],
        'Results': {'series': [{
            'seriesID': series,
            'data': [{'year': str(year), 'period': period, 'value': value}
                     for year, period, value in points],
        }]},
    }


def _spreadsheet(rows: list[list]) -> bytes:
    book = openpyxl.Workbook()
    sheet = book.active
    for row in rows:
        sheet.append(row)
    buffer = io.BytesIO()
    book.save(buffer)
    return buffer.getvalue()


MONTHS = ['JAN', 'FEB', 'MAR', 'APR', 'MAY', 'JUNE',
          'JULY', 'AUG', 'SEP', 'OCT', 'NOV', 'DEC']

# A spreadsheet laid out like the BLS's (checked against the December
# 2026 file): titles, a header row, a first year with no average, a
# row per year (one with a month unavailable), and a note.
SPREADSHEET = _spreadsheet([
    ['Consumer Price Index Retroactive Series (R-CPI-U-RS)'],
    ['U.S. city average'],
    ['All items'],
    ['Not Seasonally Adjusted'],
    ['December 1977=100'],
    ['YEAR', *MONTHS, 'AVG'],
    [2013, *([None] * 11), 340.0, None],
    [2014, *([348.0] * 12), 348.3],
    [2015, *([349.0] * 12), 348.9],
    [2016, *([353.0] * 9), '-', 353.0, 353.0, 353.4],
    [],
    ['Note: The Oct 2016 data values are not available.'],
])


class FakeBLS:
    """Serves the BLS API from `series` (year to period to value) and
    the spreadsheet, recording the requests."""

    def __init__(self, series: dict[str, list[tuple[int, str, str]]],
                 spreadsheet: bytes = SPREADSHEET,
                 spreadsheet_status: int = 200,
                 api_status: str = 'REQUEST_SUCCEEDED') -> None:
        self.series = series
        self.spreadsheet = spreadsheet
        self.spreadsheet_status = spreadsheet_status
        self.api_status = api_status
        self.requests: list[httpx.Request] = []

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if str(request.url) == inflation.R_CPI_U_RS_URL:
            if self.spreadsheet_status != 200:
                return httpx.Response(self.spreadsheet_status, text='Denied')
            return httpx.Response(200, content=self.spreadsheet)
        assert str(request.url) == inflation.BLS_API_URL
        assert request.method == 'POST'
        body = json.loads(request.content)
        (series,) = body['seriesid']
        first, last = int(body['startyear']), int(body['endyear'])
        points = [point for point in self.series.get(series, [])
                  if first <= point[0] <= last]
        if self.api_status != 'REQUEST_SUCCEEDED':
            message = ['Daily threshold reached']
        elif series not in self.series:
            # As the BLS API answers, with status REQUEST_SUCCEEDED.
            message = [f'Series does not exist for Series {series}']
        else:
            message = None
        return httpx.Response(200, json=_api_response(
            series, points, self.api_status, message))

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        return self.handle_request(request)


class FakeBLSSync(FakeBLS, httpx.BaseTransport):
    pass


class FakeBLSAsync(FakeBLS, httpx.AsyncBaseTransport):
    pass


# Annual averages for 2005-2024 (M13), monthly values for 2025 (no
# M13: the mean is used), an unavailable month in 2026, a partial 2027,
# and semiannual averages.
CPI_U_POINTS = (
    [(year, 'M13', f'{200 + year - 2005:.3f}') for year in range(2005, 2025)]
    + [(2025, f'M{month:02d}', str(300 + month)) for month in range(1, 13)]
    + [(2026, f'M{month:02d}', '-' if month == 6 else '310')
       for month in range(1, 13)]
    + [(2027, 'M01', '320')]
    # Semiannual averages, as regional series have, are ignored.
    + [(2024, 'S01', '999'), (2025, 'S01', '999')]
)


@pytest.fixture
def bls() -> FakeBLSSync:
    return FakeBLSSync({CPI_U: CPI_U_POINTS})


@pytest.fixture
def client(bls) -> Iterator[httpx.Client]:
    with make_client(cache=':memory:', transport=bls, sync=True) as client:
        yield client


# ----------------------------------------------------------------------
# The BLS API


def test_get_cpi_from_api(client, bls) -> None:
    cpi = get_cpi(client, CPI_U, end_year=2027)
    assert cpi.name == CPI_U
    assert cpi.index.name == 'year'
    assert list(cpi.index) == list(range(2005, 2026))
    assert cpi[2005] == 200
    assert cpi[2024] == 219
    assert cpi[2025] == 306.5
    bodies = [json.loads(request.content) for request in bls.requests]
    assert [(b['startyear'], b['endyear']) for b in bodies] == [
        ('2005', '2014'), ('2015', '2024'), ('2025', '2027')]
    assert all(b['annualaverage'] for b in bodies)
    assert not any('registrationkey' in b for b in bodies)


def test_get_cpi_registration_key(client, bls) -> None:
    get_cpi(client, CPI_U, start_year=2000, end_year=2025,
            registration_key='secret')
    bodies = [json.loads(request.content) for request in bls.requests]
    assert [(b['startyear'], b['endyear']) for b in bodies] == [
        ('2000', '2019'), ('2020', '2025')]
    assert all(b['registrationkey'] == 'secret' for b in bodies)
    # The key is in the body only, never the URL.
    assert all('secret' not in str(request.url) for request in bls.requests)


def test_get_cpi_api_not_cached(client, bls) -> None:
    get_cpi(client, CPI_U, start_year=2010, end_year=2012)
    get_cpi(client, CPI_U, start_year=2010, end_year=2012)
    assert len(bls.requests) == 2


def test_get_cpi_default_years(client, bls) -> None:
    get_cpi(client, CPI_U)
    bodies = [json.loads(request.content) for request in bls.requests]
    assert bodies[0]['startyear'] == '2005'
    assert bodies[-1]['endyear'] == str(datetime.date.today().year)


def test_get_cpi_api_refused() -> None:
    bls = FakeBLSSync({CPI_U: CPI_U_POINTS}, api_status='REQUEST_NOT_PROCESSED')
    client = make_client(transport=bls, sync=True)
    with pytest.raises(BLSError, match='REQUEST_NOT_PROCESSED: Daily threshold'):
        get_cpi(client, CPI_U, start_year=2010, end_year=2012)


def test_get_cpi_unknown_series(client) -> None:
    # The API's explanation is kept, once, although each of the two
    # requests (20 years each) repeats it.
    with pytest.raises(BLSError, match="No annual averages for BLS series 'X': "
                                       'Series does not exist for Series X$'):
        get_cpi(client, 'X', start_year=1990, end_year=2025)


def test_get_cpi_unreadable_response() -> None:
    transport = httpx.MockTransport(lambda request: httpx.Response(200, text='<html>'))
    client = make_client(transport=transport, sync=True)
    with pytest.raises(BLSError, match='Unreadable BLS API response'):
        get_cpi(client, CPI_U, start_year=2010, end_year=2012)


def test_get_cpi_invalid_years(client) -> None:
    with pytest.raises(ValueError, match='start_year 2020 is after end_year 2010'):
        get_cpi(client, CPI_U, start_year=2020, end_year=2010)


# ----------------------------------------------------------------------
# The R-CPI-U-RS spreadsheet


def test_spreadsheet_user_agent_without_package_metadata(monkeypatch) -> None:
    # Imported from a source tree that was never installed.
    def missing(name: str) -> str:
        raise PackageNotFoundError(name)

    monkeypatch.setattr(webcache, 'version', missing)
    assert inflation._spreadsheet_headers(EMAIL) == {
        'User-Agent': f'uscensus/unknown ({EMAIL})'}


def test_get_cpi_from_spreadsheet(client, bls) -> None:
    cpi = get_cpi(client, email=EMAIL)
    assert cpi.name == R_CPI_U_RS
    assert cpi.to_dict() == {2014: 348.3, 2015: 348.9, 2016: 353.4}
    (request,) = bls.requests
    assert request.method == 'GET'
    assert EMAIL in request.headers['User-Agent']
    assert request.headers['User-Agent'].startswith('uscensus/')
    # Cached like other downloads.
    get_cpi(client, email=EMAIL)
    assert len(bls.requests) == 1


def test_get_cpi_spreadsheet_years(client) -> None:
    cpi = get_cpi(client, R_CPI_U_RS, start_year=2015, end_year=2015,
                  email=EMAIL)
    assert cpi.to_dict() == {2015: 348.9}


def test_get_cpi_spreadsheet_annual_column() -> None:
    bls = FakeBLSSync({}, spreadsheet=_spreadsheet([
        ['Year', *MONTHS, 'Annual average'],
        ['2020', *([1.0] * 12), '258.811'],
    ]))
    client = make_client(transport=bls, sync=True)
    assert get_cpi(client, email=EMAIL).to_dict() == {2020: 258.811}


@pytest.mark.parametrize('email', [None, 'not-an-address', 'a b@example.org'])
def test_get_cpi_spreadsheet_needs_email(client, bls, email) -> None:
    with pytest.raises(ValueError, match='email'):
        get_cpi(client, email=email)
    assert not bls.requests


def test_get_cpi_spreadsheet_refused() -> None:
    bls = FakeBLSSync({}, spreadsheet_status=403)
    client = make_client(transport=bls, sync=True)
    with pytest.raises(BLSError, match=r'refused .* \(status 403\)'):
        get_cpi(client, email=EMAIL)


@pytest.mark.parametrize(('rows', 'message'), [
    ([['Year', 'Value'], [2020, 1.0]], 'No YEAR and AVG columns'),
    ([['Title'], ['YEAR', 'AVG'], ['note', None]], 'No annual averages'),
])
def test_get_cpi_spreadsheet_layout(rows, message) -> None:
    bls = FakeBLSSync({}, spreadsheet=_spreadsheet(rows))
    client = make_client(transport=bls, sync=True)
    with pytest.raises(BLSError, match=message):
        get_cpi(client, email=EMAIL)


def test_get_cpi_spreadsheet_needs_calamine(client, monkeypatch) -> None:
    def read_excel(*args, **kwargs):
        raise ImportError("Missing optional dependency 'python-calamine'")
    monkeypatch.setattr(pd, 'read_excel', read_excel)
    with pytest.raises(ImportError, match=r'uscensus\[inflation\]'):
        get_cpi(client, email=EMAIL)


# ----------------------------------------------------------------------
# Async


@pytest.mark.asyncio
async def test_aget_cpi_matches_sync(client) -> None:
    abls = FakeBLSAsync({CPI_U: CPI_U_POINTS})
    aclient = make_client(transport=abls, sync=False)
    for kwargs in ({'series': CPI_U, 'start_year': 2010, 'end_year': 2027,
                    'registration_key': 'secret'},
                   {'email': EMAIL, 'start_year': 2015}):
        expected = get_cpi(client, **kwargs)
        pd.testing.assert_series_equal(await aget_cpi(aclient, **kwargs),
                                       expected)


@pytest.mark.asyncio
async def test_aget_cpi_spreadsheet_refused() -> None:
    aclient = make_client(transport=FakeBLSAsync({}, spreadsheet_status=403),
                          sync=False)
    with pytest.raises(BLSError, match='status 403'):
        await aget_cpi(aclient, email=EMAIL)


# ----------------------------------------------------------------------
# Live tests


def _bls_setting(name: str) -> str | None:
    config = configparser.ConfigParser()
    config.read(Path('~/.census').expanduser())
    return config.get('bls', name, fallback=None)


@pytest.mark.network
def test_live_r_cpi_u_rs() -> None:
    """Needs a contact email in ~/.census ([bls] email = ...)."""
    email = _bls_setting('email')
    if not email:
        pytest.skip('No [bls] email in ~/.census')
    cpi = get_cpi(make_client(sync=True), email=email)
    assert cpi.index[0] == 1978
    assert cpi[1978] == 104.4
    assert cpi.index[-1] >= 2025


@pytest.mark.network
def test_live_cpi_u() -> None:
    """Uses the registration key in ~/.census ([bls] api_key = ...), if
    any, for its higher daily limit."""
    try:
        cpi = get_cpi(make_client(sync=True), CPI_U, start_year=2022,
                      end_year=2024,
                      registration_key=_bls_setting('api_key'))
    except (BLSError, CensusConnectionError) as e:  # e.g. the daily limit
        pytest.skip(f'BLS API unavailable: {e}')
    assert cpi.to_dict() == {2022: 292.655, 2023: 304.702, 2024: 313.689}
