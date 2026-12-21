import pandas as pd
import pytest

from uscensus.geo.names import find_names, match_names, normalize_name

# Small codes tables shaped like uscensus.geo.codes's, with real names
# that needed hand fixes before.
COUSUBS = pd.DataFrame([
    # STATEFP, STUSPS, COUNTYFP, COUNTY_NAME, COUSUBFP, NAME
    ('26', 'MI', '021', 'Berrien County', '17320', 'Coloma city'),
    ('26', 'MI', '021', 'Berrien County', '17340', 'Coloma charter township'),
    ('26', 'MI', '157', 'Tuscola County', '13420', 'Caro city'),
    ('26', 'MI', '013', 'Baraga County', '45560', "L'Anse township"),
    ('50', 'VT', '011', 'Franklin County', '24050', 'Enosburgh town'),
    ('50', 'VT', '011', 'Franklin County', '61675', 'St. Albans city'),
    ('50', 'VT', '011', 'Franklin County', '61750', 'St. Albans town'),
    ('55', 'WI', '125', 'Vilas County', '42325', "Land O'Lakes town"),
    ('55', 'WI', '137', 'Waushara County', '64975', 'Poy Sippi town'),
    ('33', 'NH', '003', 'Carroll County', '49380', 'Moultonborough town'),
    ('35', 'NM', '013', 'Doña Ana County', '91740', 'Las Cruces CCD'),
    ('34', 'NJ', '017', 'Hudson County', '36000', 'Jersey City city'),
], columns=['STATEFP', 'STUSPS', 'COUNTYFP', 'COUNTY_NAME', 'COUSUBFP', 'NAME'])
COUSUBS['GEOID'] = COUSUBS.STATEFP + COUSUBS.COUNTYFP + COUSUBS.COUSUBFP

COUNTIES = pd.DataFrame([
    # STATEFP, COUNTYFP, NAME, NAMELSAD
    ('17', '085', 'Jo Daviess', 'Jo Daviess County'),
    ('17', '039', 'De Witt', 'De Witt County'),
    ('22', '059', 'LaSalle', 'LaSalle Parish'),
    ('40', '079', 'Le Flore', 'Le Flore County'),
    ('51', '097', 'King and Queen', 'King and Queen County'),
    ('51', '159', 'Richmond', 'Richmond County'),
    ('51', '760', 'Richmond', 'Richmond city'),
    ('27', '137', 'St. Louis', 'St. Louis County'),
], columns=['STATEFP', 'COUNTYFP', 'NAME', 'NAMELSAD'])
COUNTIES['GEOID'] = COUNTIES.STATEFP + COUNTIES.COUNTYFP

PLACES = pd.DataFrame([
    ('36', '005', 'Bronx County', '51000', 'New York city'),
    ('36', '047', 'Kings County', '51000', 'New York city'),
    ('36', '047', 'Kings County', '99999', 'New Yorkville CDP'),
], columns=['STATEFP', 'COUNTYFP', 'COUNTY_NAME', 'PLACEFP', 'NAME'])
PLACES['GEOID'] = PLACES.STATEFP + PLACES.PLACEFP


def _match(rows, codes=COUSUBS, **kwargs):
    names = pd.DataFrame(rows, columns=['st', 'county', 'town'])
    kwargs.setdefault('county', 'county')
    return match_names(names, codes, name='town', state='st', **kwargs)


@pytest.mark.parametrize('name,expected', [
    ('St. Mary’s County', 'saint marys'),
    ('Doña Ana County', 'dona ana'),
    ('City of Caro', 'caro'),
    ('Charter Township of Coloma', 'coloma'),
    ('Coloma charter township', 'coloma'),
    ('Cañon City city', 'canon city'),
    ('Nashville-Davidson metropolitan government (balance)',
     'nashville davidson'),
    ('Yukon-Koyukuk (CA)', 'yukon koyukuk'),
    ('King & Queen', 'king and queen'),
    ("Land O'Lakes town", 'land olakes'),
    ('Mt. Pleasant', 'mount pleasant'),
    ('Town', 'town'),
])
def test_normalize_name(name, expected):
    assert normalize_name(name) == expected


@pytest.mark.parametrize('town,expected,match', [
    ('Caro city', 'Caro city', 'exact'),
    ('Caro', 'Caro city', 'normalized'),
    ('City of Caro', 'Caro city', 'normalized'),
    ("L'Anse", "L'Anse township", 'normalized'),
    ('Land O Lakes', "Land O'Lakes town", 'compact'),
    ('Enosburg', 'Enosburgh town', 'fuzzy'),
])
def test_match_steps(town, expected, match):
    result = _match([(st, None, town) for st in ['MI', 'VT', 'WI']
                     if (COUSUBS.NAME == expected).loc[COUSUBS.STUSPS == st].any()])
    assert result.NAME.item() == expected
    assert result.match.item() == match
    assert result.candidates.item() == 1
    assert result.score.item() == (1.0 if match != 'fuzzy' else
                                   pytest.approx(16 / 17))


def test_full_name_matches_name_with_descriptor():
    """"Jersey City" isn't "Jersey" with a descriptor."""
    result = _match([('NJ', 'Hudson', 'Jersey City')])
    assert result.NAME.item() == 'Jersey City city'


def test_fuzzy_cutoff():
    assert _match([('NH', None, 'Moultonboro')]).NAME.item() \
        == 'Moultonborough town'
    result = _match([('NH', None, 'Moultonboro')], cutoff=0.95)
    assert result.match.item() == 'none'
    assert pd.isna(result.GEOID.item())


def test_ambiguous_and_resolved():
    result = _match([('MI', 'Berrien', 'Coloma'),
                     ('MI', 'Berrien', 'Coloma Township'),
                     ('VT', 'Franklin', 'St. Albans')])
    assert list(result.match) == ['ambiguous', 'normalized', 'ambiguous']
    assert list(result.candidates) == [2, 1, 2]
    assert result.NAME[1] == 'Coloma charter township'
    assert result.NAME.isna()[[0, 2]].all()
    preferred = _match([('MI', 'Berrien', 'Coloma'),
                        ('VT', 'Franklin', 'St. Albans')],
                       prefer=('town', 'city'))
    assert list(preferred.NAME) == ['Coloma city', 'St. Albans town']


def test_county_scope_and_fallback():
    result = _match([('WI', 'Waushara', 'Poy Sippi'),
                     ('WI', 'Wrong County', 'Poy Sippi'),
                     ('WI', 'Vilas', 'Poy Sippi'),
                     ('WI', '137', 'Poy Sippi'),
                     ('NM', 'Dona Ana', 'Las Cruces')])
    assert list(result.scope) == ['county', 'state', 'state', 'county',
                                  'county']
    assert set(result.NAME[:4]) == {'Poy Sippi town'}


def test_state_handling():
    result = _match([('mi', None, 'Caro'), ('26', None, 'Caro'),
                     ('6', None, 'Caro'), (None, None, 'Caro'),
                     ('ZZ', None, 'Caro'), ('MI', None, None),
                     ('MI', None, '')])
    assert list(result.match[:4]) == ['normalized', 'normalized', 'none',
                                      'normalized']
    assert result.scope[3] == 'all'
    assert list(result.match[4:]) == ['none'] * 3


def test_no_state_column():
    names = pd.DataFrame({'town': ['Poy Sippi']})
    result = match_names(names, COUSUBS, name='town', state=None)
    assert result.GEOID.item() == '5513764975'
    assert result.scope.item() == 'all'


def test_index_preserved():
    names = pd.DataFrame({'st': ['MI', 'VT'], 'town': ['Caro', 'Nowhere']},
                         index=['a', 'b'])
    result = match_names(names, COUSUBS, name='town', state='st')
    assert list(result.index) == ['a', 'b']
    assert list(result.match) == ['normalized', 'none']
    assert names.join(result[['GEOID']]).GEOID['a'] == '2615713420'


@pytest.mark.parametrize('county,expected,match', [
    ('JoDAVIESS', '17085', 'compact'),
    ('DeWITT', '17039', 'compact'),
    ('Lasalle', '22059', 'normalized'),
    ('LeFlore', '40079', 'compact'),
    ('KING & QUEEN', '51097', 'normalized'),
    ('Richmond city', '51760', 'exact'),
    ('Richmond County', '51159', 'exact'),
    ('Saint Louis', '27137', 'normalized'),
])
def test_match_counties(county, expected, match):
    state = {'17': 'IL', '22': 'LA', '40': 'OK', '51': 'VA', '27': 'MN'}
    names = pd.DataFrame({'st': [state[expected[:2]]], 'county': [county]})
    result = match_names(names, COUNTIES, name='county', state='st')
    assert result.GEOID.item() == expected
    assert result.match.item() == match


def test_county_without_descriptor_is_ambiguous():
    names = pd.DataFrame({'st': ['VA'], 'county': ['Richmond']})
    result = match_names(names, COUNTIES, name='county', state='st')
    assert result.match.item() == 'ambiguous'


def test_place_in_several_counties_is_one_candidate():
    names = pd.DataFrame({'st': ['NY'], 'town': ['New York']})
    result = match_names(names, PLACES, name='town', state='st')
    assert result.GEOID.item() == '3651000'
    assert result.candidates.item() == 1


def test_gnis_features_with_one_census_code_are_one_candidate():
    gnis = pd.DataFrame({
        'GNIS_ID': ['00622746', '01625064', '00000001', '00000002'],
        'NAME': ['Caro', 'City of Caro', 'Lost', 'Lost'],
        'CENSUS_CODE': ['13420', '13420', '', ''],
        'STATEFP': ['26'] * 4,
    })
    names = pd.DataFrame({'st': ['MI', 'MI'], 'town': ['Caro', 'Lost']})
    result = match_names(names, gnis, name='town', state='st')
    assert list(result.match) == ['exact', 'ambiguous']


def test_codes_without_ids_or_states():
    codes = pd.DataFrame({'NAME': ['Alpha town', 'Beta town']})
    names = pd.DataFrame({'name': ['alpha']})
    result = match_names(names, codes, state=None)
    assert result.NAME.item() == 'Alpha town'


def test_find_names():
    found = find_names(COUSUBS, 'Coloma', state='MI', county='Berrien')
    assert list(found.NAME[:2]) == ['Coloma city', 'Coloma charter township']
    assert list(found.match[:2]) == ['normalized', 'normalized']
    assert found.in_county[:2].all()
    fuzzy = find_names(COUSUBS, 'Enosburgh Falls', state='VT', cutoff=0.5)
    assert fuzzy.NAME[0] == 'Enosburgh town'
    assert fuzzy.match[0] == 'fuzzy'
    assert len(find_names(COUSUBS, 'Caro', limit=1)) == 1
    with pytest.raises(ValueError, match='Invalid state'):
        find_names(COUSUBS, 'Caro', state='ZZ')


def test_county_name_without_county_names_in_codes():
    # Without COUNTY_NAME only county FIPS codes narrow the search.
    codes = COUSUBS.drop(columns='COUNTY_NAME')
    result = _match([('WI', 'Waushara', 'Poy Sippi'),
                     ('WI', '137', 'Poy Sippi')], codes=codes)
    assert list(result.scope) == ['state', 'county']
    assert set(result.NAME) == {'Poy Sippi town'}


def test_find_names_adds_fuzzy_candidates():
    found = find_names(COUSUBS, 'Coloma', state='MI', cutoff=0.2)
    assert list(found.NAME[:2]) == ['Coloma city', 'Coloma charter township']
    assert set(found.match[2:]) == {'fuzzy'}
    assert find_names(COUSUBS, 'Zzyzx', state='MI').empty
