import io
import zipfile

import httpx
import openpyxl
import pandas as pd
import pytest

from uscensus.geo import apply_crosswalk
from uscensus.geo.gazetteer import GAZETTEER_URL
from uscensus.geo.metro import (
    CBSA,
    CSA,
    DELINEATION_URL,
    DELINEATIONS,
    METRO_DIVISION,
    aget_delineation,
    ametro_crosswalk,
    get_delineation,
    metro_crosswalk,
    metro_delineation,
)
from uscensus.util.webcache import make_client

# ---------------------------------------------------------------------------
# A fake server of delineation files and Gazetteer counties
# ---------------------------------------------------------------------------

HEADINGS = ['CBSA Code', 'Metropolitan Division Code', 'CSA Code',
            'CBSA Title', 'Metropolitan/Micropolitan Statistical Area',
            'Metropolitan Division Title', 'CSA Title',
            'County/County Equivalent', 'State Name', 'FIPS State Code',
            'FIPS County Code', 'Central/Outlying County']
# Rows as in the 2023 file: a micropolitan area in no CSA, a
# metropolitan area in a CSA, and one divided into metropolitan
# divisions.  Codes are text in the files, so they keep leading zeros.
ROWS = [
    ['10100', None, None, 'Aberdeen, SD',
     'Micropolitan Statistical Area', None, None, 'Brown County',
     'South Dakota', '46', '013', 'Central'],
    ['39300', None, '148', 'Providence-Warwick, RI-MA',
     'Metropolitan Statistical Area', None,
     'Boston-Worcester-Providence, MA-RI-NH', 'Bristol County',
     'Rhode Island', '44', '001', 'Central'],
    ['39300', None, '148', 'Providence-Warwick, RI-MA',
     'Metropolitan Statistical Area', None,
     'Boston-Worcester-Providence, MA-RI-NH', 'Washington County',
     'Rhode Island', '44', '009', 'Outlying'],
    ['14460', '14454', '148', 'Boston-Cambridge-Newton, MA-NH',
     'Metropolitan Statistical Area', 'Boston, MA',
     'Boston-Worcester-Providence, MA-RI-NH', 'Suffolk County ',
     'Massachusetts', '25', '025', 'Central'],
]


TITLE = ('List 1. CORE BASED STATISTICAL AREAS (CBSAs), METROPOLITAN '
         'DIVISIONS, AND COMBINED STATISTICAL AREAS')


def _spreadsheet(headings: list[str], rows: list[list]) -> bytes:
    """A delineation file: two title rows, the headings, the counties,
    a blank row and notes.
    """
    book = openpyxl.Workbook()
    sheet = book.active
    sheet.append([TITLE])
    sheet.append([])
    sheet.append(headings)
    for row in rows:
        sheet.append(row)
    sheet.append([])
    sheet.append(['Note: The 2020 Census counts are used.'])
    sheet.append(['Source: File prepared by U.S. Census Bureau.'])
    buffer = io.BytesIO()
    book.save(buffer)
    return buffer.getvalue()


# Every county of the year, in and out of CBSAs (Kent County, RI, is
# in none here).
COUNTIES = (
    'USPS\tGEOID\tANSICODE\tNAME\tALAND\tAWATER\tALAND_SQMI\tAWATER_SQMI\t'
    'INTPTLAT\tINTPTLONG\n'
    'MA\t25025\t00606939\tSuffolk County\t1\t1\t1\t1\t42.3\t-71.0\n'
    'RI\t44001\t01219777\tBristol County\t1\t1\t1\t1\t41.7\t-71.2\n'
    'RI\t44003\t01219778\tKent County\t1\t1\t1\t1\t41.6\t-71.5\n'
    'RI\t44009\t01219781\tWashington County\t1\t1\t1\t1\t41.3\t-71.6\n'
    'SD\t46013\t01265772\tBrown County\t1\t1\t1\t1\t45.5\t-98.3\n'
)


def _zip(name: str, text: str) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, 'w') as zf:
        zf.writestr(f'{name}.txt', text)
    return buffer.getvalue()


Y2023 = f'{GAZETTEER_URL}2023_Gazetteer/'
FILES = {
    # Served under the real names, .xls ones included: calamine reads by
    # content, not name.
    DELINEATION_URL + DELINEATIONS['2023-07']: _spreadsheet(HEADINGS, ROWS),
    # The 2013 file's heading for division codes differs.
    DELINEATION_URL + DELINEATIONS['2013-02']: _spreadsheet(
        [h.replace('Metropolitan Division Code', 'Metro Division Code')
         for h in HEADINGS], ROWS[:1]),
    DELINEATION_URL + DELINEATIONS['2020-03']: _spreadsheet(
        ['Something else'], []),
    Y2023: b'<a href="2023_Gaz_counties_national.zip">counties</a>',
    f'{Y2023}2023_Gaz_counties_national.zip':
        _zip('2023_Gaz_counties_national', COUNTIES),
}


class FakeServer:
    def handle_request(self, request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url in FILES:
            return httpx.Response(200, content=FILES[url])
        return httpx.Response(404, text='Not Found')

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        return self.handle_request(request)


class FakeServerSync(FakeServer, httpx.BaseTransport):
    pass


class FakeServerAsync(FakeServer, httpx.AsyncBaseTransport):
    pass


@pytest.fixture
def client() -> httpx.Client:
    return make_client(transport=FakeServerSync(), sync=True)


@pytest.fixture
def aclient() -> httpx.AsyncClient:
    return make_client(transport=FakeServerAsync(), sync=False)


# ---------------------------------------------------------------------------
# Offline tests
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('dataset,vintage,delineation', [
    ('acs/acs5', 2013, '2013-02'), ('acs/acs1', 2015, '2013-02'),
    ('acs/acs5', 2016, '2015-07'), ('acs/acs5', 2018, '2015-07'),
    ('acs/acs5', 2019, '2018-09'), ('acs/acs1', 2020, '2020-03'),
    ('acs/acs5', 2022, '2020-03'), ('acs/acs5', 2023, '2023-07'),
    ('acs/acs1', '2024', '2023-07'), ('acs/acs5', 2030, '2023-07'),
    ('dec/dhc', 2020, '2020-03'), ('dec/pl', '2020', '2020-03'),
])
def test_metro_delineation(dataset, vintage, delineation):
    assert metro_delineation(dataset, vintage) == delineation


@pytest.mark.parametrize('dataset,vintage', [
    ('acs/acs5', 2012), ('dec/sf1', 2010), ('pep/charv', 2023),
])
def test_metro_delineation_unknown(dataset, vintage):
    with pytest.raises(ValueError, match='December 2009'):
        metro_delineation(dataset, vintage)


def test_get_delineation(client):
    df = get_delineation(client, '2023-07')
    assert list(df.columns) == [
        'GEOID', 'STATE', 'COUNTY', 'COUNTY_NAME', 'STATE_NAME', 'CBSA',
        'CBSA_TITLE', 'CBSA_TYPE', 'METRO_DIVISION', 'METRO_DIVISION_TITLE',
        'CSA', 'CSA_TITLE', 'CENTRAL_OUTLYING']
    # The titles and notes are gone.
    assert df.GEOID.tolist() == ['46013', '44001', '44009', '25025']
    assert df.CBSA_TYPE.tolist() == ['Micropolitan'] + ['Metropolitan'] * 3
    assert df.CSA.isna().tolist() == [True, False, False, False]
    assert df.METRO_DIVISION.tolist()[-1] == '14454'
    # Names are stripped.
    assert df.COUNTY_NAME.tolist()[-1] == 'Suffolk County'
    assert df.CENTRAL_OUTLYING.tolist()[2] == 'Outlying'
    assert df.attrs == {'delineation': '2023-07'}


def test_2013_heading(client):
    df = get_delineation(client, '2013-02')
    assert df.CBSA.tolist() == ['10100']
    assert df.METRO_DIVISION.isna().all()


def test_unknown_delineation(client):
    with pytest.raises(ValueError, match="Unknown delineation '2019-01'"):
        get_delineation(client, '2019-01')


def test_no_heading(client):
    with pytest.raises(ValueError, match='No "CBSA Code" heading'):
        get_delineation(client, '2020-03')


def test_needs_calamine(client, monkeypatch):
    def read_excel(*args, **kwargs):
        raise ImportError("Missing optional dependency 'python-calamine'")
    monkeypatch.setattr(pd, 'read_excel', read_excel)
    with pytest.raises(ImportError, match=r'uscensus\[metro\]'):
        get_delineation(client, '2023-07')


@pytest.mark.parametrize('level,targets', [
    (CBSA, {'25025': '14460', '44001': '39300', '44009': '39300',
            '46013': '10100'}),
    (METRO_DIVISION, {'25025': '1446014454'}),
    (CSA, {'25025': '148', '44001': '148', '44009': '148'}),
])
def test_metro_crosswalk(client, level, targets):
    crosswalk = metro_crosswalk(client, '2023-07', level)
    assert list(crosswalk.columns) == ['FROM_GEOID', 'TO_GEOID', 'WEIGHT']
    # Every county has a row; those in no target have no TO_GEOID.
    assert crosswalk.FROM_GEOID.tolist() == [
        '25025', '44001', '44003', '44009', '46013']
    assert crosswalk.dropna().set_index('FROM_GEOID').TO_GEOID.to_dict() == (
        targets)
    assert (crosswalk.WEIGHT == 1).all()
    assert crosswalk.attrs == {'delineation': '2023-07', 'level': level}


def test_apply_metro_crosswalk(client):
    counties = pd.DataFrame({
        'GEOID': ['25025', '44001', '44003', '44009', '46013'],
        'POP': [800, 50, 170, 130, 40],
        'POP_MOE': [0.0, 3.0, 0.0, 4.0, 0.0]})
    crosswalk = metro_crosswalk(client, '2023-07', CSA)
    csas = apply_crosswalk(counties, crosswalk, counts=['POP'],
                           moes=['POP_MOE'], level=CSA, vintage=2023)
    # Counties outside every CSA are dropped, not passed through.
    assert csas.GEOID.tolist() == ['148']
    assert csas.POP.tolist() == [980]
    assert csas.POP_MOE.tolist() == [5.0]
    assert csas.attrs == {'level': CSA, 'vintage': 2023}


def test_unknown_level(client):
    with pytest.raises(ValueError, match="Unknown level 'county'"):
        metro_crosswalk(client, '2023-07', 'county')


@pytest.mark.asyncio
async def test_async_matches_sync(client, aclient):
    pd.testing.assert_frame_equal(await aget_delineation(aclient, '2023-07'),
                                  get_delineation(client, '2023-07'))
    for level in (CBSA, METRO_DIVISION, CSA):
        pd.testing.assert_frame_equal(
            await ametro_crosswalk(aclient, '2023-07', level),
            metro_crosswalk(client, '2023-07', level))
    with pytest.raises(ValueError, match='Unknown level'):
        await ametro_crosswalk(aclient, '2023-07', 'county')


# ---------------------------------------------------------------------------
# Live test
# ---------------------------------------------------------------------------

@pytest.mark.network
def test_live_delineations():
    client = make_client(sync=True)
    # An old .xls file and the newest .xlsx one.
    old = get_delineation(client, '2013-02')
    assert old.CBSA.nunique() == 929
    crosswalk = metro_crosswalk(client, '2023-07')
    providence = crosswalk[crosswalk.TO_GEOID == '39300']
    assert set(providence.FROM_GEOID) == {
        '25005', '44001', '44003', '44005', '44007', '44009'}
