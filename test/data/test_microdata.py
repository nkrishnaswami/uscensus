"""Margins of error of microdata tabulations (`with_moe`), against a
small sample of made-up records and, live, the Census Bureau's own
figures."""
import configparser
import json
from importlib.resources import files
from pathlib import Path

import httpx
import numpy as np
import pandas as pd
import pytest

from uscensus.data import Catalog, RecodeRange, TabulationQueryBuilder
from uscensus.data.microdata import record_fields, replicate_names
from uscensus.util import CensusError, make_client

# ---------------------------------------------------------------------------
# A fake PUMS dataset
# ---------------------------------------------------------------------------

API = 'https://api.census.gov/data/2023/acs/acs1/pums'
PUMA = 'public use microdata area'


def _record(serial, person, sex, age, tenure, puma, weight, unit_weight, step):
    """A record whose replicate weights are `step` above and below its
    weights in turn; a vacant unit has no person."""
    signs = [step if i % 2 else -step for i in range(1, 81)]
    record = {'SERIALNO': serial, 'TEN': tenure, 'state': '44', PUMA: puma,
              'WGTP': unit_weight}
    record |= {name: unit_weight + sign for name, sign
               in zip(replicate_names('WGTP'), signs, strict=True)}
    if person:
        record |= {'SPORDER': person, 'SEX': sex, 'AGEP': age, 'PWGTP': weight}
        record |= {name: weight + sign for name, sign
                   in zip(replicate_names('PWGTP'), signs, strict=True)}
    return record


RECORDS = [
    _record('H1', 1, 1, 40, 1, '00103', 10, 20, 1),
    _record('H1', 2, 2, 8, 1, '00103', 12, 20, 1),
    _record('H2', 1, 2, 70, 3, '00105', 30, 25, 2),
    _record('H3', None, None, None, 0, '00105', None, 15, 3),
]


class FakePums:
    """The Census Data API's PUMS endpoint for `RECORDS`: like it, it
    leaves out records without one of the variables, counts housing
    units once unless a variable is about people, numbers a recode's
    categories, and forgets commas between geography names.
    """

    def __init__(self):
        self.requests = []
        self.records = RECORDS
        # Added to the tabulated values, to make them disagree.
        self.error = 0

    def __call__(self, request):
        path = request.url.path
        if path.endswith('variables.json'):
            weights = {name: {'label': name, 'is-weight': True}
                       for name in ('PWGTP', 'WGTP', 'ADJUST')}
            others = ['for', 'SERIALNO', 'SPORDER', 'SEX', 'AGEP', 'TEN',
                      *replicate_names('PWGTP'), *replicate_names('WGTP')]
            return httpx.Response(200, json={'variables': weights | {
                name: {'label': name, 'predicateType': 'int'}
                for name in others}})
        if path.endswith('geography.json'):
            return httpx.Response(200, json={'fips': [
                {'name': 'state', 'geoLevelDisplay': '040'},
                {'name': PUMA, 'geoLevelDisplay': '795',
                 'requires': ['state']}]})
        if path.endswith('groups.json'):
            return httpx.Response(200, json={'groups': []})
        if path == '/data/2023/acs/acs1/pums.json':
            return httpx.Response(200, json=_catalog())
        params = dict(request.url.params)
        self.requests.append(params)
        assert path == '/api/pums'
        return (self._tabulate(params) if 'tabulate' in params
                else self._get(params))

    def _select(self, params, names):
        """The records with all of `names`, matching the predicates."""
        found = {}
        for record in self.records:
            if any(record.get(name) is None for name in names):
                continue
            if 'AGEP' in params:
                low, high = map(int, params['AGEP'].split(':'))
                if not low <= (record.get('AGEP') or -1) <= high:
                    continue
            people = 'AGEP' in params or any(
                name in ('SPORDER', 'SEX', 'AGEP') or name.startswith('PWGTP')
                for name in names)
            key = (record['SERIALNO'], record.get('SPORDER') if people else 0)
            found.setdefault(key, record)
        return list(found.values())

    def _get(self, params):
        names = params['get'].split(',')
        assert len(names) <= 50
        records = self._select(params, names)
        if not records:
            return httpx.Response(204)
        # Predicates and geographies are repeated at the end.
        names += [name for name in ('AGEP',) if name in params] + ['state', PUMA]
        return httpx.Response(200, json=[names, *(
            [str(record[name]) for name in names] for record in records)])

    def _tabulate(self, params):
        rows = [name[4:] for name in params if name.startswith('row ')]
        cols = [name[4:] for name in params if name.startswith('col ')]
        level = params['for'].split(':')[0]
        recodes = {name[7:]: json.loads(value) for name, value in params.items()
                   if name.startswith('recode ')}
        weight = params['tabulate'].split('(')[1].split(')')[0]
        average = 'AGEP' if 'avg(AGEP)' in params['tabulate'] else None

        def code(record, name):
            if name == 'for':
                return record[level]
            if name not in recodes:
                return str(record[name])
            category = None
            for i, values in enumerate(recodes[name]['d'], start=1):
                for value in values:
                    base = record[recodes[name]['b']]
                    if (value['mn'] <= base <= value['mx']
                            if isinstance(value, dict) else value == base):
                        category = str(i)
            return category

        used = [recodes[n]['b'] if n in recodes else level if n == 'for' else n
                for n in [*rows, *cols]] + [weight] + ([average] if average else [])
        records = self._select(params, used)

        def domain(names):
            return sorted({tuple(code(r, n) for n in names) for r in self.records
                           if all(r.get(recodes[n]['b'] if n in recodes else
                                        level if n == 'for' else n) is not None
                                  for n in names)
                           and None not in [code(r, n) for n in names]})

        def cell(row, col):
            chosen = [r for r in records if
                      tuple(code(r, n) for n in rows) == row and
                      tuple(code(r, n) for n in cols) == col]
            total = sum(r[weight] for r in chosen)
            if average is None:
                return total + self.error
            if not total:
                return None
            return round(sum(r[weight] * r[average] for r in chosen) / total)

        def names(name, value):
            return ({'state': '44', PUMA: value} if (name, level) == ('for', PUMA)
                    else {level if name == 'for' else name: value})

        header = []
        for col in domain(cols):
            label = {}
            for name, value in zip(cols, col, strict=True):
                label |= names(name, value)
            header.append(label | ({average: 'average'} if average else {}))
        if not cols:
            header = [{average: 'average'} if average else 'tabulate']
        geography = ['state', PUMA] if level == PUMA else ['state']
        header += [n for n in rows if n != 'for']
        header += geography if 'for' in rows else []
        lines = [header]
        for row in domain(rows):
            values = dict(zip(rows, row, strict=True))
            geo = values.pop('for', None)
            lines.append([*(cell(row, col) for col in domain(cols)),
                          *values.values(),
                          *([] if geo is None else
                            ['44', geo] if level == PUMA else [geo])])
        text = json.dumps(lines).replace(f'"state", "{PUMA}"', f'"state""{PUMA}"')
        return httpx.Response(200, text=text.replace(f'"44", "{PUMA}"',
                                                     f'"44""{PUMA}"'))


def _catalog():
    """A real microdata catalog document, for the fake dataset."""
    catalog = json.loads(
        files('test.sample_data').joinpath('microdata/apr.json').read_text())
    [dataset] = catalog['dataset']
    dataset |= {
        'c_vintage': 2023, 'c_dataset': ['acs', 'acs1', 'pums'],
        'c_geographyLink': f'{API}/geography.json',
        'c_variablesLink': f'{API}/variables.json',
        'c_groupsLink': f'{API}/groups.json',
    }
    dataset['distribution'][0]['accessURL'] = 'https://api.census.gov/api/pums'
    return catalog


@pytest.fixture
def server():
    return FakePums()


@pytest.fixture
def pums(server):
    client = httpx.Client(transport=httpx.MockTransport(server))
    return Catalog.get_catalog(client, catalog_subpath='2023/acs/acs1/pums').dataset[0]


def _tabulation(pums, weight='PWGTP'):
    return (TabulationQueryBuilder(pums).set_weight(weight)
            .set_geo_for('state', '44').with_moe())


def _moe(*steps):
    """The margin when every replicate is off by the sum of `steps`."""
    return 1.645 * 2 * sum(steps)


# ---------------------------------------------------------------------------
# Offline tests
# ---------------------------------------------------------------------------

def test_counts(pums, server):
    df = _tabulation(pums).set_rows('SEX').query()
    assert list(df.columns) == ['estimate', 'moe']
    assert df.index.tolist() == ['1', '2']
    assert df.estimate.tolist() == [10, 42]
    assert np.allclose(df.moe, [_moe(1), _moe(1, 2)])
    assert df.attrs['dataset'] == 'acs/acs1/pums'
    # The tabulation, then the records in two parts, of 50 variables at
    # most.
    assert ['tabulate' in params for params in server.requests] == [
        True, False, False]


def test_columns(pums):
    df = _tabulation(pums).set_rows('SEX').set_cols('TEN').query()
    assert df.columns.names == ['MEASURE', 'TEN']
    assert df['estimate'].to_dict('index') == {
        '1': {'0': 0, '1': 10, '3': 0}, '2': {'0': 0, '1': 12, '3': 30}}
    # No records, no margin.
    assert df['moe'].loc['1', '3'] == 0
    assert np.isclose(df['moe'].loc['2', '3'], _moe(2))
    only_cols = _tabulation(pums).set_cols('SEX').query()
    assert only_cols['estimate'].to_numpy().tolist() == [[10, 42]]


def test_housing_units_include_vacant_ones(pums, server):
    df = _tabulation(pums, 'WGTP').set_rows('TEN').query()
    assert df.estimate.to_dict() == {'0': 15, '1': 20, '3': 25}
    assert np.isclose(df.moe['0'], _moe(3))
    assert not any('SPORDER' in params.get('get', '')
                   for params in server.requests)


def test_housing_units_with_a_predicate_on_people(pums):
    df = (_tabulation(pums, 'WGTP').set_rows('TEN')
          .add_predicate('AGEP', (0, 50)).query())
    assert df.estimate.to_dict() == {'0': 0, '1': 40, '3': 0}
    assert np.isclose(df.moe['1'], _moe(1, 1))


def test_recodes(pums):
    # A value in no category is left out; one in two is in the last.
    df = (_tabulation(pums)
          .add_recode('AGES', 'AGEP', [RecodeRange(mn=0, mx=45)], [40])
          .set_rows('AGES').query())
    assert df.estimate.to_dict() == {'1': 12, '2': 10}


def test_averages(pums):
    df = _tabulation(pums).set_avg('AGEP').set_rows('SEX').set_cols('TEN').query()
    estimates = df['estimate'].to_numpy()
    assert estimates[0, 1] == 40 and estimates[1, 1:].tolist() == [8, 70]
    # No average, nor margin, without records.
    assert np.isnan(estimates[0, 2]) and np.isnan(df['moe'].to_numpy()[0, 2])
    by_sex = _tabulation(pums).set_avg('AGEP').set_rows('SEX').query()
    weights = np.array([12, 30]) + np.outer([1, -1] * 40, [1, 2])
    replicates = weights @ [8, 70] / weights.sum(axis=1)
    average = (12 * 8 + 30 * 70) / 42
    assert np.isclose(by_sex.estimate['2'], average)
    assert np.isclose(by_sex.moe['2'], 1.645 * np.sqrt(
        4 / 80 * ((replicates - average) ** 2).sum()))


def test_geographies(pums):
    states = _tabulation(pums).set_rows('for', 'SEX').query()
    assert states.index.names == ['state', 'SEX']
    assert states.estimate.to_dict() == {('44', '1'): 10, ('44', '2'): 42}

    def by_puma():
        return (_tabulation(pums).set_geo_for(PUMA, '*')
                .add_geo_in('state', '44'))
    rows = by_puma().set_rows('for').query()
    assert rows.index.names == ['state', PUMA]
    assert rows.estimate.to_dict() == {('44', '00103'): 22, ('44', '00105'): 30}
    cols = by_puma().set_rows('SEX').set_cols('for').query()
    assert cols.columns.names == ['MEASURE', PUMA]
    assert cols['estimate'].to_numpy().tolist() == [[10, 0], [12, 30]]


def test_tabulation_by_geography_without_margins(pums):
    df = (TabulationQueryBuilder(pums).set_weight('PWGTP')
          .set_geo_for(PUMA, '*').add_geo_in('state', '44')
          .set_rows('for').query())
    assert df.index.names == ['state', PUMA]
    assert df.attrs['geography'] == ['state', PUMA]
    assert df['tabulate'].tolist() == [22, 30]


def test_nothing_matches(pums, server, monkeypatch):
    df = (_tabulation(pums).set_rows('SEX')
          .add_predicate('AGEP', (90, 99)).query())
    assert df.estimate.tolist() == [0, 0] and df.moe.tolist() == [0, 0]
    monkeypatch.setattr(server, '_tabulate', lambda params: httpx.Response(204))
    assert _tabulation(pums).set_rows('SEX').query().empty


def test_records_must_match_the_tabulation(pums, server):
    server.error = 1
    with pytest.raises(CensusError, match='do not add up'):
        _tabulation(pums).set_rows('SEX').query()


def test_requests_must_match(pums, server, monkeypatch):
    get = server._get

    def lose_a_record(params):
        response = get(params)
        if 'SEX' in params['get']:
            return response
        return httpx.Response(200, json=response.json()[:-1])
    monkeypatch.setattr(server, '_get', lose_a_record)
    with pytest.raises(CensusError, match='separate requests do not match'):
        _tabulation(pums).set_rows('SEX').query()


def test_invalid(pums, monkeypatch):
    with pytest.raises(ValueError, match='need a weight'):
        (TabulationQueryBuilder(pums).set_rows('SEX')
         .set_geo_for('state', '44').with_moe().query())
    with pytest.raises(ValueError, match='ADJUST has no replicate weights'):
        _tabulation(pums, 'ADJUST').set_rows('SEX').query()
    monkeypatch.setattr(pums, '_model', pums._model.model_copy(
        update={'c_dataset': ['cps', 'basic', 'apr']}))
    with pytest.raises(ValueError, match='only available for ACS'):
        TabulationQueryBuilder(pums).with_moe()


def test_record_fields():
    parts = record_fields('PWGTP', ['SEX', 'SPORDER'], 30)
    assert parts[0][:4] == ['SERIALNO', 'SPORDER', 'SEX', 'PWGTP']
    assert all(len(part) <= 30 for part in parts)
    assert [name for part in parts for name in part
            if name in replicate_names('PWGTP')] == replicate_names('PWGTP')


@pytest.mark.asyncio
async def test_async_matches_sync(pums):
    client = httpx.AsyncClient(transport=httpx.MockTransport(FakePums()))
    catalog = await Catalog.aget_catalog(
        client, catalog_subpath='2023/acs/acs1/pums')
    apums = await catalog.dataset[0].aload()
    pd.testing.assert_frame_equal(
        await _tabulation(apums).set_rows('SEX').set_cols('TEN').aquery(),
        _tabulation(pums).set_rows('SEX').set_cols('TEN').query())


# ---------------------------------------------------------------------------
# Live test
# ---------------------------------------------------------------------------

def _api_key() -> str:
    """The Census Data API key in ~/.census, as the notebooks read it."""
    config = configparser.ConfigParser()
    config.read(Path.home() / '.census')
    key = config.get('census', 'api_key', fallback=None)
    if not key:
        pytest.skip('Needs a Census Data API key in ~/.census')
    return key


@pytest.mark.network
def test_live_moe_matches_published():
    """Rhode Island in the Census Bureau's PUMS Estimates for User
    Verification, 2023 1-year (pums_estimates_23.csv).
    """
    client = make_client(key=_api_key(), sync=True)
    pums = Catalog.get_catalog(
        client, catalog_subpath='2023/acs/acs1/pums').dataset[0]
    people = _tabulation(pums).set_rows('SEX').query()
    assert people.estimate.to_dict() == {'1': 536853, '2': 559109}
    assert people.moe.round().to_dict() == {'1': 3186, '2': 3186}
    units = _tabulation(pums, 'WGTP').set_rows('TEN').query()
    assert units.estimate.to_dict() == {
        '0': 43148, '1': 184210, '2': 98237, '3': 155580, '4': 5952}
    assert units.moe.round().to_dict() == {
        '0': 4756, '1': 6082, '2': 5355, '3': 5890, '4': 1699}
