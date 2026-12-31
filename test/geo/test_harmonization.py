import pandas as pd
import pytest

from test.geo.test_crosswalk import _api_key
from uscensus.data import Catalog, QueryBuilder
from uscensus.geo import harmonization as harmonize_module
from uscensus.geo.harmonization import (
    CT_BLKGRP_URL,
    CT_COUSUB_URL,
    CT_TRACT_URL,
    aharmonize,
    census_geography,
    district_plan,
    harmonize,
)
from uscensus.util.webcache import make_client

# ---------------------------------------------------------------------------
# Fake downloads
# ---------------------------------------------------------------------------

# A 2010-2020 tract crosswalk by state: Shannon County's tract (2010
# codes) became Oglala Lakota's and split; Bedford city's tract is in
# Bedford County by 2020.
CROSSWALKS = {
    (2010, 2020, '46'): [('46113940500', '46102940500', 0.75),
                         ('46113940500', '46102940900', 0.25),
                         ('46005957600', '46005957600', 1.0)],
    (2010, 2020, '51'): [('51515050100', '51019050100', 1.0),
                         ('51019020100', '51019020100', 0.6),
                         ('51019020100', '51019020200', 0.4)],
    (2010, 2020, '09'): [('09001010101', '09001010101', 1.0)],
    (2020, 2010, '09'): [('09001010101', '09001010101', 0.9),
                         ('09001010101', '25013813102', 0.1)],
    (2010, 2020, None): [('02134', '02134', 0.8), ('02134', '02135', 0.2),
                         ('11351', None, 1.0)],
}


def _crosswalk(rows):
    return pd.DataFrame(rows, columns=['FROM_GEOID', 'TO_GEOID', 'WEIGHT'])


def _table(columns, rows):
    return pd.DataFrame(rows, columns=columns)


TABLES = {
    # 09001010101's block groups: 1 in the Greater Bridgeport region
    # (120), 2 mostly there with a sliver in Western Connecticut (190),
    # which has no tract 010101.
    CT_BLKGRP_URL: _table(
        ['GEOID_COUSUB_22', 'GEOID_BLKGRP_20', 'AREALAND_PART',
         'AREAWATER_PART'],
        [('0912008070', '090010101011', '300', '0'),
         ('0912008070', '090010101012', '600', '0'),
         ('0919004720', '090010101012', '5', '0'),
         ('0914000000', '090090102001', '100', '0')]),
    CT_TRACT_URL: _table(['GEOID_TRACT_22'], [('09120010101',),
                                              ('09140010200',)]),
    CT_COUSUB_URL: _table(
        ['OLD_COUSUB_GEOID', 'NEW_COUSUB_GEOID'],
        [('0900108070', '0912008070'), ('0900104720', '0919004720'),
         ('', '')]),
}


# West Virginia's districts from the 116th Congress's three to the
# 118th's two, and its state senate districts from 2018's plan to 2022's.
CD = 'congressional district'
LOWER = 'state legislative district (lower chamber)'
DISTRICTS = {
    (CD, 116, 118): pd.DataFrame({
        'FROM_GEOID': ['5401', '5401', '5402', '5402', '5403'],
        'TO_GEOID': ['5401', '5402', '5401', '5402', '5401'],
        'WEIGHT': [0.25, 0.75, 0.5, 0.5, 1.0]}),
    (CD, 119, 120): pd.DataFrame({'FROM_GEOID': ['5401', '5402'],
                                  'TO_GEOID': ['5402', '5401'],
                                  'WEIGHT': [1.0, 1.0]}),
    (LOWER, 2018, 2022): pd.DataFrame({'FROM_GEOID': ['54001'],
                                       'TO_GEOID': ['54002'],
                                       'WEIGHT': [1.0]}),
}


@pytest.fixture
def downloads(monkeypatch):
    calls = []

    def get_crosswalk(client, level, from_year, to_year, weight, state):
        calls.append((level, from_year, to_year, weight, state))
        return _crosswalk(CROSSWALKS[from_year, to_year, state])

    def get_table(client, url):
        calls.append(url)
        return TABLES[url]

    async def aget_crosswalk(client, **kwargs):
        return get_crosswalk(client, **kwargs)

    async def aget_table(client, url):
        return get_table(client, url)

    def block_crosswalk(client, from_level, to_level, state, from_plan,
                        to_plan):
        calls.append((from_level, to_level, state, from_plan, to_plan))
        return DISTRICTS[from_level, from_plan, to_plan]

    async def ablock_crosswalk(client, **kwargs):
        return block_crosswalk(client, **kwargs)

    monkeypatch.setattr(harmonize_module, 'get_crosswalk', get_crosswalk)
    monkeypatch.setattr(harmonize_module, '_get_table', get_table)
    monkeypatch.setattr(harmonize_module, 'aget_crosswalk', aget_crosswalk)
    monkeypatch.setattr(harmonize_module, '_aget_table', aget_table)
    monkeypatch.setattr(harmonize_module, 'block_crosswalk', block_crosswalk)
    monkeypatch.setattr(harmonize_module, 'ablock_crosswalk',
                        ablock_crosswalk)
    return calls


def _result(rows, level, vintage, dataset='acs/acs5', columns=None):
    """A DataFrame like a QueryBuilder result."""
    geography = harmonize_module._LEVELS[level]
    columns = columns or ['pop', 'median', *geography]
    df = pd.DataFrame(rows, columns=columns)
    df.attrs = {'geography': geography, 'level': level,
                'dataset': dataset, 'vintage': vintage}
    return df


def _pops(df):
    geography = df.attrs['geography']
    ids = df[geography].astype(str).agg(''.join, axis=1)
    return dict(zip(ids, df['pop'].round(6)))


# ---------------------------------------------------------------------------
# Which geographies
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('dataset,vintage,level,expected', [
    ('acs/acs5', 2010, 'tract', 2010),
    ('acs/acs5', 2019, 'block group', 2010),
    ('acs/acs5', 2020, 'tract', 2020),
    ('acs/acs1', 2023, 'tract', 2020),
    ('acs/acs5', 2020, 'zip code tabulation area', 2010),
    ('acs/acs5', 2021, 'zip code tabulation area', 2020),
    ('acs/acs5', 2020, 'zcta', 2010),
    ('lodes', 2020, 'tract', 2020),
    ('lodes', 2025, 'zip code tabulation area', 2020),
    ('dec/pl', 2010, 'tract', 2010),
    ('dec/dhc', 2020, 'tract', 2020),
    ('acs/acs5', 2019, 'county', None),
    ('timeseries/poverty', 1990, 'place', None),
])
def test_census_geography(dataset, vintage, level, expected):
    assert census_geography(dataset, vintage, level) == expected


@pytest.mark.parametrize('dataset,vintage', [
    ('acs/acs5', 2009), ('dec/sf1', 2000), ('cbp', 2020)])
def test_census_geography_unknown(dataset, vintage):
    with pytest.raises(ValueError, match="Don't know which census"):
        census_geography(dataset, vintage, 'tract')


# ---------------------------------------------------------------------------
# Tracts across censuses
# ---------------------------------------------------------------------------

def test_tracts_across_censuses_restore_renamed_counties(downloads):
    # 2019 data has 2010 tracts with Oglala Lakota's 2016 code.
    df = _result([(100.0, 30.0, '46', '102', '940500'),
                  (50.0, 40.0, '46', '005', '957600')], 'tract', 2019)
    to = _result([], 'tract', 2022)
    moved = harmonize(None, df, to, counts=['pop'])
    assert _pops(moved) == {'46102940500': 75.0, '46102940900': 25.0,
                            '46005957600': 50.0}
    assert list(moved.columns) == ['state', 'county', 'tract', 'pop',
                                   'median']
    # Medians survive only where a tract is one whole source tract.
    assert moved['median'].isna().tolist() == [False, True, True]
    assert moved.attrs == {'geography': ['state', 'county', 'tract'],
                           'level': 'tract', 'dataset': 'acs/acs5',
                           'vintage': 2022, 'source_vintage': 2019}
    assert downloads == [('tract', 2010, 2020, 'population', '46')]


def test_tracts_restore_merged_county_only_where_known(downloads):
    # In 2015 data Bedford city's old tract is in Bedford County.
    df = _result([(10.0, 1.0, '51', '019', '050100'),
                  (20.0, 2.0, '51', '019', '020100')], 'tract', 2015)
    moved = harmonize(None, df, 2022, counts=['pop'], weight='land')
    assert _pops(moved) == {'51019050100': 10.0, '51019020100': 12.0,
                            '51019020200': 8.0}
    assert downloads == [('tract', 2010, 2020, 'land', '51')]


def test_many_states_use_the_national_file(downloads, monkeypatch):
    monkeypatch.setitem(CROSSWALKS, (2010, 2020, None),
                        CROSSWALKS[2010, 2020, '46'])
    states = ['01', '02', '04', '05', '06', '08', '10', '11', '12', '13',
              '15', '16']
    rows = [(1.0, 1.0, s, '001', '000100') for s in states]
    harmonize(None, _result(rows, 'tract', 2019), 2022, weight='land')
    assert downloads == [('tract', 2010, 2020, 'land', None)]


# ---------------------------------------------------------------------------
# County codes within a census
# ---------------------------------------------------------------------------

def test_renamed_county_forward_without_downloads(downloads):
    df = _result([(5.0, 1.0, '46', '113', '940500')], 'tract', 2014)
    assert _pops(harmonize(None, df, 2019)) == {'46102940500': 5.0}
    assert downloads == []


def test_backward_reverses_renames_not_merges(downloads):
    df = _result([(5.0, 1.0, '46', '102', '940500'),
                  (7.0, 1.0, '51', '019', '050100')], 'tract', 2019)
    assert _pops(harmonize(None, df, 2012)) == {'46113940500': 5.0,
                                                '51019050100': 7.0}


def test_county_subdivisions_follow_county_codes(downloads):
    df = _result([(5.0, 1.0, '46', '113', '90000')], 'county subdivision',
                 2014)
    assert _pops(harmonize(None, df, 2016)) == {'4610290000': 5.0}


def test_places_and_zctas_never_recoded(downloads):
    # Their GEOIDs can start like a county's (46113).
    place = _result([(5.0, 1.0, '46', '11300')], 'place', 2014)
    assert _pops(harmonize(None, place, 2019)) == {'4611300': 5.0}
    zcta = _result([(5.0, 1.0, '46113')], 'zip code tabulation area', 2021)
    assert _pops(harmonize(None, zcta, 2023)) == {'46113': 5.0}
    assert downloads == []


# ---------------------------------------------------------------------------
# Connecticut
# ---------------------------------------------------------------------------

def test_connecticut_tracts_to_planning_regions_and_back(downloads):
    df = _result([(905.0, 1.0, '09', '001', '010101')], 'tract', 2021)
    moved = harmonize(None, df, 2022, counts=['pop'])
    # The sliver in a region without that tract is dropped.
    assert _pops(moved) == {'09120010101': 905.0}
    assert downloads == [CT_BLKGRP_URL, CT_TRACT_URL]
    back = harmonize(None, moved, 2021, counts=['pop'])
    assert _pops(back) == {'09001010101': 905.0}


def test_connecticut_block_groups(downloads):
    df = _result([(1.0, 1.0, '09', '001', '010101', '2')], 'block group',
                 2021)
    assert _pops(harmonize(None, df, 2023)) == {'091200101012': 1.0}


def test_connecticut_across_censuses(downloads):
    df = _result([(10.0, 1.0, '09', '120', '010101')], 'tract', 2023)
    moved = harmonize(None, df, 2019, counts=['pop'])
    # Back to the old county, then to 2010 tracts, partly in
    # Massachusetts.
    assert _pops(moved) == {'09001010101': 9.0, '25013813102': 1.0}
    assert downloads[:2] == [('tract', 2020, 2010, 'population', '09'),
                             CT_BLKGRP_URL]


def test_margins_of_error(downloads):
    geography = harmonize_module._LEVELS['tract']
    df = _result([(10.0, 4.0, '09', '120', '010101')], 'tract', 2023,
                 columns=['pop', 'pop_moe', *geography])
    moved = harmonize(None, df, 2019, counts=['pop'], moes=['pop_moe'])
    margins = dict(zip(moved['state'] + moved['county'] + moved['tract'],
                       moved['pop_moe'].round(6)))
    assert margins == {'09001010101': 3.6, '25013813102': 0.4}


def test_connecticut_county_subdivisions(downloads):
    df = _result([(5.0, 1.0, '09', '001', '08070'),
                  (6.0, 1.0, '09', '001', '04720')], 'county subdivision',
                 2020)
    moved = harmonize(None, df, 2022)
    assert _pops(moved) == {'0912008070': 5.0, '0919004720': 6.0}
    # Renamed one to one, so everything is kept.
    assert moved['median'].notna().all()
    assert downloads == [CT_COUSUB_URL]
    assert _pops(harmonize(None, moved, 2021)) == _pops(df)


def test_counties(downloads):
    df = _result([(100.0, 1.0, '46', '113'), (10.0, 1.0, '09', '007')],
                 'county', 2015)
    moved = harmonize(None, df, 2022, counts=['pop'])
    assert _pops(moved) == {'46102': 100.0, '09130': 10.0}
    with pytest.raises(ValueError, match='earlier counties'):
        harmonize(None, moved, 2015)


# ---------------------------------------------------------------------------
# ZCTAs
# ---------------------------------------------------------------------------

def test_zctas_across_censuses(downloads):
    df = _result([(100.0, 1.0, '02134'), (5.0, 1.0, '11351')],
                 'zip code tabulation area', 2020)
    moved = harmonize(None, df, 2021, counts=['pop'])
    # 11351 is in no 2020 ZCTA.
    assert _pops(moved) == {'02134': 80.0, '02135': 20.0}
    assert downloads == [('zip code tabulation area', 2010, 2020, 'land',
                          None)]


def test_zctas_listed_within_states_counted_once(downloads):
    # Before 2020 the ACS lists ZCTAs within states.
    df = _result([(100.0, 1.0, '25', '02134'), (100.0, 1.0, '33', '02134')],
                 'zip code tabulation area', 2019,
                 columns=['pop', 'median', 'state',
                          'zip code tabulation area'])
    df.attrs['geography'] = ['state', 'zip code tabulation area']
    assert _pops(harmonize(None, df, 2022, counts=['pop'])) == {
        '02134': 80.0, '02135': 20.0}


# ---------------------------------------------------------------------------
# Arguments
# ---------------------------------------------------------------------------

def test_geoid_column_instead_of_codes(downloads):
    # As from get_lodes or get_variance_replicates; the column, or index
    # level, is kept, with the new GEOIDs.
    df = pd.DataFrame({'GEOID': ['46113', '46005'], 'pop': [5.0, 7.0]})
    df.attrs = {'level': 'county', 'dataset': 'lodes', 'vintage': 2014}
    for data in (df, df.set_index('GEOID')):
        moved = harmonize(None, data, 2021, counts=['pop'])
        assert list(moved.columns) == ['state', 'county', 'GEOID', 'pop']
        assert moved.GEOID.tolist() == ['46005', '46102']
        assert _pops(moved) == {'46005': 7.0, '46102': 5.0}
    # The code columns come first where there are both.
    both = df.assign(state='46', county=['005', '113'])
    assert _pops(harmonize(None, both, 2021, counts=['pop'])) == {
        '46005': 5.0, '46102': 7.0}
    zcta = pd.DataFrame({'GEOID': ['02134'], 'pop': [100.0]})
    moved = harmonize(None, zcta, 2021, counts=['pop'], dataset='acs/acs5',
                      level='zcta', vintage=2020)
    assert moved.GEOID.tolist() == ['02134', '02135']


def test_repeated_geographies_refused(downloads):
    # A row for each of two variables, for counties and for ZCTAs.
    counties = _result([(5.0, 1.0, '46', '113'), (2.0, 1.0, '46', '113')],
                       'county', 2014)
    zctas = _result([(5.0, 1.0, '02134'), (2.0, 1.0, '02134')],
                    'zip code tabulation area', 2019)
    for df in (counties, zctas):
        with pytest.raises(ValueError, match='more than one row'):
            harmonize(None, df, 2021, counts=['pop'])
    assert downloads == []


@pytest.mark.asyncio
async def test_harmonize_by(downloads):
    df = pd.DataFrame({'GEOID': ['46113940500'] * 2 + ['46005957600'] * 2,
                       'VARIABLE': ['b', 'a'] * 2,
                       'pop': [100.0, 40.0, 8.0, 3.0]})
    df.attrs = {'level': 'tract', 'dataset': 'acs/acs5', 'vintage': 2019}
    moved = harmonize(None, df, 2021, counts=['pop'], by='VARIABLE')
    # Sorted by geography, with the variables in their order.
    assert moved[['GEOID', 'VARIABLE', 'pop']].values.tolist() == [
        ['46005957600', 'b', 8.0], ['46005957600', 'a', 3.0],
        ['46102940500', 'b', 75.0], ['46102940500', 'a', 30.0],
        ['46102940900', 'b', 25.0], ['46102940900', 'a', 10.0]]
    pd.testing.assert_frame_equal(moved, await aharmonize(
        None, df, 2021, counts=['pop'], by=['VARIABLE']))
    with pytest.raises(ValueError, match='missing from df'):
        harmonize(None, df, 2021, counts=['pop'], by='tract')


def test_attrs_can_be_given(downloads):
    df = _result([(5.0, 1.0, '46', '113', '940500')], 'tract', 2014)
    df.attrs = {}
    with pytest.raises(ValueError, match='pass level, dataset and vintage'):
        harmonize(None, df, 2019)
    moved = harmonize(None, df, 2019, level='tract', dataset='acs/acs5',
                      vintage=2014)
    assert _pops(moved) == {'46102940500': 5.0}


def test_target_from_another_dataset(downloads):
    df = _result([(5.0, 1.0, '46', '005', '957600')], 'tract', 2010,
                 dataset='dec/pl')
    to = _result([], 'tract', 2022)
    assert harmonize(None, df, to).attrs['dataset'] == 'acs/acs5'


@pytest.mark.parametrize('level,to_level,match', [
    ('state', 'state', 'not supported'),
    ('tract', 'county', 'Cannot move tract data onto county'),
])
def test_invalid_levels(downloads, level, to_level, match):
    df = _result([], 'tract', 2019)
    df.attrs['level'] = level
    to = _result([], 'tract', 2022)
    to.attrs['level'] = to_level
    with pytest.raises(ValueError, match=match):
        harmonize(None, df, to)


@pytest.mark.asyncio
async def test_async_twin_matches_sync(downloads):
    df = _result([(10.0, 1.0, '09', '120', '010101')], 'tract', 2023)
    pd.testing.assert_frame_equal(
        await aharmonize(None, df, 2019, counts=['pop']),
        harmonize(None, df, 2019, counts=['pop']))


# ---------------------------------------------------------------------------
# Districts
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('dataset,vintage,level,expected', [
    ('acs/acs1', 2013, CD, 113),
    ('acs/acs1', 2021, CD, 116),
    ('acs/acs5', 2022, CD, 118),
    ('acs/acs1', 2024, CD, 119),
    ('acs/acs5', 2020, LOWER, 2018),
    ('acs/acs5', 2023, 'state legislative district (upper chamber)', 2022),
    ('dec/pl', 2020, CD, 116),
    ('dec/dhc', 2020, LOWER, 2018),
    ('dec/sf1', 2010, CD, 111),
    ('acs/acs5', 2023, 'tract', None),
])
def test_district_plan(dataset, vintage, level, expected):
    assert district_plan(dataset, vintage, level) == expected


@pytest.mark.parametrize('dataset,vintage', [
    ('acs/acs5', 2011), ('acs/acs1', 2030), ('dec/pl', 2015),
    ('pep/population', 2019)])
def test_district_plan_unknown(dataset, vintage):
    with pytest.raises(ValueError, match="Don't know which congressional"):
        district_plan(dataset, vintage, CD)


def _districts(rows, vintage, level=CD, dataset='acs/acs1', names=None):
    geography = harmonize_module._LEVELS[level]
    df = pd.DataFrame(rows, columns=['pop', 'moe', *geography])
    if names is not None:
        df.insert(0, 'NAME', names)
    df.attrs = {'geography': geography, 'level': level, 'dataset': dataset,
                'vintage': vintage}
    return df


def _moved(df, column='pop'):
    geography = df.attrs['geography']
    ids = df[geography].astype(str).agg(''.join, axis=1)
    return dict(zip(ids, df[column].round(6)))


def test_districts_across_plans(downloads):
    df = _districts([(100.0, 10.0, '54', '01'), (40.0, 8.0, '54', '02'),
                     (60.0, 6.0, '54', '03')], 2021)
    moved = harmonize(None, df, 2022, counts=['pop'], moes=['moe'])
    assert _moved(moved) == {'5401': 105.0, '5402': 95.0}
    assert _moved(moved, 'moe')['5402'] == round((7.5 ** 2 + 4 ** 2) ** 0.5,
                                                 6)
    assert downloads == [(CD, CD, '54', 116, 118)]
    assert moved.attrs['vintage'] == 2022


def test_districts_on_the_same_plan(downloads):
    df = _districts([(100.0, 10.0, '54', '01')], 2022)
    assert _moved(harmonize(None, df, 2023, counts=['pop'])) == {
        '5401': 100.0}
    assert downloads == []


def test_legislative_districts(downloads):
    df = _districts([(7.0, 1.0, '54', '001')], 2021, LOWER, 'acs/acs5')
    assert _moved(harmonize(None, df, 2023, counts=['pop'])) == {
        '54002': 7.0}
    assert downloads == [(LOWER, LOWER, '54', 2018, 2022)]


def test_plan_from_names(downloads):
    # Vintages beyond the known ones: the plans in the districts' names.
    df = _districts([(1.0, 1.0, '54', '01'), (2.0, 1.0, '54', '02')], 2025,
                    names=['Congressional District 1 (119th Congress), WV',
                           'Congressional District 2 (119th Congress), WV'])
    to = _districts([(0.0, 0.0, '54', '01')], 2027,
                    names=['Congressional District 1 (120th Congress), WV'])
    assert _moved(harmonize(None, df, to, counts=['pop'])) == {
        '5401': 2.0, '5402': 1.0}
    assert downloads == [(CD, CD, '54', 119, 120)]


@pytest.mark.parametrize('vintage,to,kwargs,match', [
    (2017, 2022, {}, r'plan 115 is not supported.*\[116, 118, 119, 120\]'),
    (2021, 2022, {'weight': 'land'}, 'Districts are moved by population'),
    (2025, 2021, {}, "Don't know which congressional district plan"),
])
def test_invalid_district_moves(downloads, vintage, to, kwargs, match):
    df = _districts([(1.0, 1.0, '54', '01')], vintage)
    with pytest.raises(ValueError, match=match):
        harmonize(None, df, to, counts=['pop'], **kwargs)


@pytest.mark.asyncio
async def test_async_districts(downloads):
    df = _districts([(100.0, 10.0, '54', '01'), (60.0, 6.0, '54', '03')],
                    2021)
    expected = harmonize(None, df, 2022, counts=['pop'], moes=['moe'])
    result = await aharmonize(None, df, 2022, counts=['pop'], moes=['moe'])
    pd.testing.assert_frame_equal(result, expected)


def test_empty_result(downloads):
    moved = harmonize(None, _result([], 'tract', 2021), 2022, counts=['pop'])
    assert moved.empty
    assert list(moved.columns) == ['state', 'county', 'tract', 'pop',
                                   'median']


# ---------------------------------------------------------------------------
# Live tests
# ---------------------------------------------------------------------------

@pytest.mark.network
def test_live_harmonize_tracts():
    client = make_client(key=_api_key(), sync=True)

    def tracts(year):
        catalog = Catalog.get_catalog(client,
                                      catalog_subpath=f'{year}/acs/acs5')
        dataset = next(d for d in catalog.dataset
                       if d.c_dataset == ['acs', 'acs5'])
        return (QueryBuilder(dataset).set_fields('B01003_001E')
                .set_geo_for('tract', '*').add_geo_in('state', '44').query())

    tracts_2019, tracts_2022 = tracts(2019), tracts(2022)
    moved = harmonize(client, tracts_2019, tracts_2022,
                      counts=['B01003_001E'])
    joined = moved.merge(tracts_2022, on=['state', 'county', 'tract'])
    assert len(joined) == len(tracts_2022) == 250
    assert joined['B01003_001E_x'].corr(joined['B01003_001E_y']) > 0.95


@pytest.mark.network
def test_live_harmonize_districts():
    with make_client(key=_api_key(), cache=':memory:') as client:

        def districts(year):
            catalog = Catalog.get_catalog(client,
                                          catalog_subpath=f'{year}/acs/acs1')
            dataset = next(d for d in catalog.dataset
                           if d.c_dataset == ['acs', 'acs1'])
            return (QueryBuilder(dataset)
                    .set_fields('NAME', 'B01003_001E', 'B01003_001M')
                    .set_geo_for('congressional district', '*')
                    .add_geo_in('state', '54').query())

        districts_2021, districts_2022 = districts(2021), districts(2022)
        moved = harmonize(client, districts_2021, districts_2022,
                          counts=['B01003_001E'], moes=['B01003_001M'])
    # West Virginia's three districts become two, and the total holds.
    assert sorted(moved['congressional district']) == ['01', '02']
    assert moved['B01003_001E'].sum() == pytest.approx(
        districts_2021['B01003_001E'].sum())
