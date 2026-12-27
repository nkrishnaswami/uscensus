import numpy as np
import pandas as pd
import pytest

from uscensus.geo.counties import (
    county_changes,
    county_crosswalk,
    recode_counties,
)


def test_county_changes():
    changes = county_changes()
    assert list(changes.columns) == [
        'FIRST_YEAR', 'EFFECTIVE', 'FROM_GEOID', 'FROM_NAME', 'TO_GEOID',
        'TO_NAME', 'POPULATION', 'FROM_POPULATION', 'WEIGHT', 'KIND']
    # Each old county's population is fully accounted for.
    totals = changes.groupby(['FIRST_YEAR', 'FROM_GEOID']).WEIGHT.sum()
    assert np.allclose(totals, 1.0)
    shannon = changes.set_index('FROM_GEOID').loc['46113']
    assert (shannon.TO_GEOID, shannon.FIRST_YEAR, shannon.KIND) == (
        '46102', 2016, 'renamed')
    assert str(shannon.EFFECTIVE) == '2015-05-01'
    assert set(changes.KIND) == {'renamed', 'merged', 'split',
                                 'created from part', 'lost part', 'replaced'}


def test_crosswalk_between_years():
    assert county_crosswalk(2014, 2016).values.tolist() == [
        ['02270', '02158', 1.0], ['46113', '46102', 1.0]]
    assert county_crosswalk(2016, 2016).empty
    # A change is in the year it first appears, not the year before.
    assert '02261' not in set(county_crosswalk(2020, 2023).FROM_GEOID)
    assert set(county_crosswalk(2019, 2020).TO_GEOID) == {'02063', '02066'}


def test_crosswalk_follows_chains():
    """Skagway-Yakutat-Angoon split in 1992, and its Skagway-Hoonah-Angoon
    part split again in 2007."""
    xwalk = county_crosswalk(1990, 2010).set_index(['FROM_GEOID', 'TO_GEOID'])
    sha = 3679 / 4404
    assert xwalk.WEIGHT['02231', '02282'] == pytest.approx(725 / 4404)
    assert xwalk.WEIGHT['02231', '02230'] == pytest.approx(sha * 862 / 3436)
    assert xwalk.WEIGHT['02231', '02105'] == pytest.approx(sha * 2574 / 3436)
    # A county that lost a part maps mostly to itself.
    assert xwalk.WEIGHT['08001', '08001'] == pytest.approx(1 - 15870 / 363857)
    assert np.allclose(xwalk.groupby('FROM_GEOID').WEIGHT.sum(), 1.0)


def test_crosswalk_backward_raises():
    with pytest.raises(ValueError, match='earlier counties'):
        county_crosswalk(2022, 2021)


def test_recode_counties():
    df = pd.DataFrame({
        'GEOID': ['46113', '51515', '51019', '02261', '36061'],
        'NAME': ['Shannon', 'Bedford city', 'Bedford County',
                 'Valdez-Cordova', 'New York'],
        'pop': [13586.0, 6222.0, 68676.0, 9719.0, np.nan],
        'median_age': [21.0, 41.0, 46.0, 40.0, 37.0],
    })
    recoded = recode_counties(df, 2010, 2022, counts=['pop']).set_index('GEOID')
    assert list(recoded.columns) == ['NAME', 'pop', 'median_age']
    assert set(recoded.index) == {'46102', '51019', '02063', '02066', '36061'}
    # Renamed: one whole old county keeps everything.
    assert recoded.loc['46102'].tolist() == ['Shannon', 13586.0, 21.0]
    # Merged: counts add up; other columns can't be combined.
    assert recoded.loc['51019', 'pop'] == 6222 + 68676
    assert recoded.loc['51019', ['NAME', 'median_age']].isna().all()
    # Split: counts are divided by population.
    assert recoded.loc['02063', 'pop'] == pytest.approx(7102)
    assert recoded.loc['02066', 'pop'] == pytest.approx(2617)
    assert pd.isna(recoded.loc['02063', 'median_age'])
    # Unchanged counties pass through, missing counts and all.
    assert pd.isna(recoded.loc['36061', 'pop'])
    assert recoded.loc['36061', 'median_age'] == 37.0


def test_recode_counties_by():
    df = pd.DataFrame({'GEOID': ['46113'] * 2, 'VARIABLE': ['a', 'b'],
                       'pop': [5, 2]})
    recoded = recode_counties(df, 2010, 2022, counts=['pop'], by='VARIABLE')
    assert recoded.values.tolist() == [['46102', 'a', 5], ['46102', 'b', 2]]


def test_recode_counties_codes_margins_and_attrs():
    df = pd.DataFrame({'state': ['46', '02'], 'county': ['113', '261'],
                       'GEOID': ['46113', '02261'],
                       'pop': [13586.0, 9719.0], 'pop_moe': [10.0, 20.0]})
    df.attrs = {'geography': ['state', 'county'], 'level': 'county',
                'vintage': 2010}
    recoded = recode_counties(df, 2010, 2022, counts=['pop'],
                              moes=['pop_moe']).set_index('GEOID')
    assert recoded.loc['46102', ['state', 'county']].tolist() == ['46', '102']
    assert recoded.loc['46102', 'pop_moe'] == 10.0
    # Valdez-Cordova's margin is scaled by each part's weight.
    walk = county_crosswalk(2010, 2022)
    weights = walk[walk['FROM_GEOID'] == '02261'].set_index('TO_GEOID')
    assert recoded.loc[['02063', '02066'], 'pop_moe'].round(9).to_dict() == (
        (20.0 * weights['WEIGHT']).round(9).to_dict())
    assert recoded.attrs == {'geography': ['state', 'county'],
                             'level': 'county', 'vintage': 2022,
                             'source_vintage': 2010}


def test_recode_connecticut_keeps_the_total():
    changes = county_changes()
    ct = changes[changes.FIRST_YEAR == 2022].drop_duplicates('FROM_GEOID')
    df = pd.DataFrame({'geo': ct.FROM_GEOID, 'pop': ct.FROM_POPULATION})
    recoded = recode_counties(df, 2021, 2022, geoid='geo', counts=['pop'])
    assert len(recoded) == 9
    assert recoded['geo'].str.startswith('091').all()
    assert recoded['pop'].sum() == pytest.approx(3605944)
    capitol = recoded.set_index('geo').loc['09110', 'pop']
    assert capitol == pytest.approx(827245 + 149003)
