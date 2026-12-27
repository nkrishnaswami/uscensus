"""Queries for the parts of American Indian areas, whose codes the
Census Data API gives in three ways, depending on the year."""
import json
from importlib.resources import files

import httpx
import pandas as pd
import pytest

from uscensus.data import Catalog, QueryBuilder, query
from uscensus.geo.containment import AIANNH, AIANNH_RESERVATION
from uscensus.util import make_client

FIELDS = ['B01003_001E', *(f'B25001_{i:03}E' for i in range(1, 61))]
CODES = ['0010', '2430', '4470']


class FakeApi:
    """An ACS dataset with three reservations.  Their geography columns
    are the area's code and 'R' through 2018, only 'R' in 2019, and one
    code from 2020 on.
    """

    def __init__(self, year):
        self.year = year
        self.requests = []

    def __call__(self, request):
        path = request.url.path
        if path.endswith('variables.json'):
            names = {'NAME': 'string', 'GEO_ID': 'string'} | dict.fromkeys(
                FIELDS, 'int')
            return httpx.Response(200, json={'variables': {
                name: {'label': name, 'predicateType': kind}
                for name, kind in names.items()}})
        if path.endswith('geography.json'):
            level = {'name': AIANNH_RESERVATION, 'geoLevelDisplay': '252'}
            if self.year < 2019:
                level |= {'requires': [AIANNH], 'wildcard': [AIANNH],
                          'optionalWithWCFor': AIANNH}
            return httpx.Response(200, json={'fips': [level]})
        if path.endswith('groups.json'):
            return httpx.Response(200, json={'groups': [
                {'name': 'B01003', 'description': 'Total population',
                 'variables': 'https://api.census.gov/groups/B01003.json'}]})
        if path.endswith('B01003.json'):
            return httpx.Response(200, json={'variables': {
                name: {'label': name} for name in ('B01003_001E', 'GEO_ID')}})
        if path.endswith('acs5.json'):
            return httpx.Response(200, json=self.catalog())
        assert path.endswith('/query')
        return self.data(dict(request.url.params))

    def catalog(self):
        """A real catalog document, for the fake dataset."""
        catalog = json.loads(files('test.sample_data').joinpath(
            'microdata/apr.json').read_text())
        [dataset] = catalog['dataset']
        base = f'https://api.census.gov/data/{self.year}/acs/acs5'
        dataset |= {
            'c_vintage': self.year, 'c_dataset': ['acs', 'acs5'],
            'c_isMicrodata': False, 'c_isAggregate': True,
            'c_geographyLink': f'{base}/geography.json',
            'c_variablesLink': f'{base}/variables.json',
            'c_groupsLink': f'{base}/groups.json',
        }
        dataset['distribution'][0]['accessURL'] = f'{base}/query'
        return catalog

    def data(self, params):
        self.requests.append(params)
        names = params['get'].replace(
            'group(B01003)', 'B01003_001E,GEO_ID').split(',')
        assert len(names) <= query.MAX_GET_VARIABLES
        wanted = params['for'].removeprefix(f'{AIANNH_RESERVATION}:')
        within = params.get('in', '').removeprefix(f'{AIANNH}:')
        rows = []
        for code in CODES:
            geography = ([code, 'R'] if self.year < 2019 else
                         ['R'] if self.year == 2019 else [f'{code}R'])
            if (wanted == '*' or geography[-1] in wanted.split(',')) and (
                    not within or code in within.split(',')):
                rows.append([
                    f'2520000US{code}R' if name == 'GEO_ID' else code
                    for name in names] + geography)
        header = [*names, *([AIANNH] if self.year < 2019 else []),
                  AIANNH_RESERVATION]
        if params.get('descriptive'):
            rows.insert(0, [f'label of {name}' for name in header])
        return httpx.Response(200, json=[header, *rows])


def _builder(year):
    api = FakeApi(year)
    client = make_client(transport=httpx.MockTransport(api))
    dataset = Catalog.get_catalog(
        client, catalog_subpath=f'{year}/acs/acs5').dataset[0]
    return api, QueryBuilder(dataset)


@pytest.mark.parametrize('year, geoids, geo_for, geo_in', [
    (2018, ['0010R', '4470R'], '*', '0010,4470'),
    (2018, ['0010R'], 'R', '0010'),
    (2019, ['0010R', '4470R'], '*', None),
    (2020, ['0010R', '4470R'], '0010R,4470R', None),
    (2018, [], None, None),
    (2019, [], None, None),
])
def test_set_geo_within_for_reservations(monkeypatch, year, geoids, geo_for,
                                         geo_in):
    monkeypatch.setattr(query, 'contained_within', lambda *args, **kwargs:
                        pd.DataFrame({'GEOID': pd.Series(geoids, dtype=object),
                                      'NAME': '',
                                      'WITHIN': '35', 'SHARE': 1.0}))
    api, builder = _builder(year)
    df = (builder.set_fields('B01003_001E')
          .set_geo_within(AIANNH_RESERVATION, 'state', '35').query())
    expected = [int(geoid[:4]) for geoid in geoids]
    assert df['B01003_001E'].tolist() == expected
    assert [(p['for'], p.get('in')) for p in api.requests] == ([] if not geoids else [
        (f'{AIANNH_RESERVATION}:{geo_for}', geo_in and f'{AIANNH}:{geo_in}')])
    codes = ([AIANNH] if year < 2019 else []) + [AIANNH_RESERVATION]
    assert list(df.columns) == ['B01003_001E', *codes, 'WITHIN', 'SHARE']
    assert [''.join(row) for row in df[codes].values] == geoids


def test_truncated_codes_are_completed():
    api, builder = _builder(2019)
    df = (builder.set_fields('B01003_001E').set_descriptive()
          .set_geo_for(AIANNH_RESERVATION, '2430R').query())
    # All were requested, since the API has only the code 'R'.
    assert api.requests[0]['for'] == f'{AIANNH_RESERVATION}:*'
    assert df.values.tolist() == [[2430, '2430R']]
    assert list(df.columns) == ['B01003_001E', AIANNH_RESERVATION]
    assert set(df.attrs['labels']) == set(df.columns)


@pytest.mark.parametrize('position', [None, 0, 55])
def test_truncated_codes_in_several_requests(position):
    # The requests are joined on the completed codes, with GEO_ID only
    # where it was asked for.
    fields = list(FIELDS)
    if position is not None:
        fields.insert(position, 'GEO_ID')
    api, builder = _builder(2019)
    df = builder.set_fields(*fields).set_geo_for(AIANNH_RESERVATION, '*').query()
    assert len(api.requests) == 2
    assert list(df.columns) == [*fields, AIANNH_RESERVATION]
    assert df[AIANNH_RESERVATION].tolist() == ['0010R', '2430R', '4470R']
    assert (df[FIELDS[-1]] == df[FIELDS[0]]).all()


def test_truncated_codes_with_a_group():
    api, builder = _builder(2019)
    df = builder.set_group('B01003').set_geo_for(AIANNH_RESERVATION, '*').query()
    assert api.requests[0]['get'] == 'group(B01003)'
    assert list(df.columns) == ['B01003_001E', 'GEO_ID', AIANNH_RESERVATION]
    assert df[AIANNH_RESERVATION].tolist() == ['0010R', '2430R', '4470R']
