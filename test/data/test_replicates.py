"""Variance Replicate Tables, from files built in memory and, live,
against the Census Bureau's own margins of error."""
import gzip
import io
import zipfile

import httpx
import numpy as np
import pandas as pd
import pytest

from uscensus.data import (
    aget_variance_replicates,
    combine_replicates,
    get_variance_replicates,
    replicate_moe,
    replicate_ratio,
)
from uscensus.data.replicates import REPLICATE_COLUMNS
from uscensus.geo import AIANNH, geoid
from uscensus.util import CensusHTTPError, make_client

BASE = '/programs-surveys/acs/replicate_estimates'

# ---------------------------------------------------------------------------
# A fake server
# ---------------------------------------------------------------------------


def _file(rows, lower=False):
    """A table's CSV file, from (GEO_ID, name, line, estimate, MOE, CME,
    replicates) rows."""
    names = ['estimate', 'moe'] if lower else ['ESTIMATE', 'MOE']
    header = ['TBLID', 'GEOID', 'NAME', 'ORDER', 'TITLE', *names, 'CME', 'SE',
              *REPLICATE_COLUMNS]
    lines = [['B25003', *[''] * 3, title, *[''] * 84]
             for title in ('Tenure', 'Universe:  Occupied housing units')]
    for geo_id, name, line, estimate, moe, cme, replicates in rows:
        lines.append(['B25003', geo_id, f'"{name}"', line, f'Line {line}',
                      estimate, moe, cme, 1, *replicates])
    text = '\n'.join(','.join(map(str, row)) for row in [header, *lines])
    return text.encode('latin-1')


def _around(estimate, step):
    """Replicates `step` above and below an estimate in turn, for a
    margin of error of 3.29 steps."""
    return [estimate + step, estimate - step] * 40


COUNTIES = [
    ('0500000US35013', 'Doña Ana County, New Mexico', 1, 100, 0, '*****',
     _around(100, 0)),
    ('0500000US35013', 'Doña Ana County, New Mexico', 2, 60, 7, '+/-7',
     _around(60, 2)),
    ('0500000US44007', 'Providence County, Rhode Island', 1, 80, 10, '+/-10',
     _around(80, 3)),
    ('0500000US44007', 'Providence County, Rhode Island', 2, 0, 13, '+/-13',
     _around(0, 0)),
]


def _zipped(content):
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, 'w') as zf:
        zf.writestr('050/B25003.csv', content)
    return buffer.getvalue()


FILES = {
    f'{BASE}/2023/data/5-year/050/B25003.csv.zip': _zipped(_file(COUNTIES)),
    f'{BASE}/2014/data/5-year/140/B25003_44.csv.gz': gzip.compress(_file([
        ('14000US44007000100', 'Census Tract 1', 1, 50, '', '*****',
         _around(50, 0))], lower=True)),
    f'{BASE}/2023/data/5-year/010/B25003.csv.zip': _zipped(_file([
        ('0100000US', 'United States', 1, 500, 5, '+/-5', _around(500, 1))])),
}


def _serve(request):
    if 'B99' in request.url.path:
        return httpx.Response(403)
    content = FILES.get(request.url.path)
    return (httpx.Response(404) if content is None
            else httpx.Response(200, content=content))


@pytest.fixture
def client():
    return make_client(transport=httpx.MockTransport(_serve))


@pytest.fixture
def aclient():
    async def serve(request):
        return _serve(request)
    return make_client(sync=False, transport=httpx.MockTransport(serve))


# ---------------------------------------------------------------------------
# get_variance_replicates
# ---------------------------------------------------------------------------

def test_get_variance_replicates(client):
    df = get_variance_replicates(client, 'b25003', 'county', 2023)
    assert list(df.columns) == [
        'GEOID', 'NAME', 'VARIABLE', 'TITLE', 'ESTIMATE', 'MOE', 'SE',
        'CONTROLLED', *REPLICATE_COLUMNS]
    assert df['GEOID'].tolist() == ['35013', '35013', '44007', '44007']
    assert df['NAME'].iloc[0] == 'Doña Ana County, New Mexico'
    assert df['VARIABLE'].tolist() == ['B25003_001E', 'B25003_002E'] * 2
    assert df['MOE'].tolist() == [0, 7, 10, 13]
    assert df['CONTROLLED'].tolist() == [True, False, False, False]
    assert df['Var_Rep80'].tolist() == [100, 58, 77, 0]
    assert df.attrs == {'level': 'county', 'vintage': 2023,
                        'dataset': 'acs/acs5'}
    assert geoid(df).tolist() == df['GEOID'].tolist()


def test_state_and_variables(client, monkeypatch):
    # The same however the file is divided for reading.
    for rows in (100, 2):
        monkeypatch.setattr('uscensus.data.replicates.CHUNK_ROWS', rows)
        df = get_variance_replicates(client, 'B25003', 'county', 2023,
                                     state='RI', variables=['B25003_002E'])
        assert df[['GEOID', 'VARIABLE', 'MOE']].values.tolist() == [
            ['44007', 'B25003_002E', 13]]


def test_older_files(client):
    df = get_variance_replicates(client, 'B25003', 'tract', 2014, state='44')
    assert df[['GEOID', 'ESTIMATE', 'MOE']].values.tolist() == [
        ['44007000100', 50, 0]]


def test_the_nation(client):
    df = get_variance_replicates(client, 'B25003', 'us', 2023)
    assert df['GEOID'].tolist() == ['1']


@pytest.mark.asyncio
async def test_aget_variance_replicates(client, aclient):
    pd.testing.assert_frame_equal(
        await aget_variance_replicates(aclient, 'B25003', 'county', 2023),
        get_variance_replicates(client, 'B25003', 'county', 2023))
    with pytest.raises(ValueError, match='No variance replicates of B19013'):
        await aget_variance_replicates(aclient, 'B19013', 'county', 2023)
    with pytest.raises(CensusHTTPError):
        await aget_variance_replicates(aclient, 'B99001', 'county', 2023)


@pytest.mark.parametrize('args, kwargs, message', [
    (('B19013', 'county', 2023), {}, 'No variance replicates of B19013'),
    (('S1701', 'county', 2023), {}, 'Invalid table'),
    (('B25003', 'urban area', 2023), {}, 'No variance replicate tables for'),
    (('B25003', 'county', 2013), {}, 'start in 2014'),
    (('B25003', 'tract', 2023), {}, 'Give a state'),
    (('B25003', AIANNH, 2023), {'state': 'RI'}, 'not within states'),
    (('B25003', 'us', 2023), {'state': 'RI'}, 'not within states'),
    (('B25003', 'county', 2023), {'variables': ['B25003_002M']},
     'not an estimate in B25003'),
])
def test_invalid_requests(client, args, kwargs, message):
    with pytest.raises(ValueError, match=message):
        get_variance_replicates(client, *args, **kwargs)


def test_other_errors(client):
    with pytest.raises(TypeError, match='collection'):
        get_variance_replicates(client, 'B25003', 'county', 2023,
                                variables='B25003_001E')
    with pytest.raises(CensusHTTPError):
        get_variance_replicates(client, 'B99001', 'county', 2023)


# ---------------------------------------------------------------------------
# Combining estimates
# ---------------------------------------------------------------------------

def _estimates(*rows):
    """Estimates from (key, estimate, MOE, controlled, replicates)."""
    df = pd.DataFrame([row[:4] for row in rows],
                      columns=['KEY', 'ESTIMATE', 'MOE', 'CONTROLLED'])
    df['SE'] = df['MOE'] / 1.645
    replicates = pd.DataFrame([row[4] for row in rows],
                              columns=REPLICATE_COLUMNS, dtype=float)
    return pd.concat([df, replicates], axis=1)


def test_combine_replicates_counts_covariance():
    # Estimates that vary together, and opposite ways.
    df = _estimates(('same', 10, 5, False, _around(10, 1)),
                    ('same', 20, 5, False, _around(20, 2)),
                    ('opposite', 10, 5, False, _around(10, 3)),
                    ('opposite', 20, 5, False, _around(20, -2)))
    out = combine_replicates(df, 'KEY')
    assert out['KEY'].tolist() == ['opposite', 'same']
    assert out['ESTIMATE'].tolist() == [30, 30]
    assert out['MOE'].tolist() == pytest.approx([3.29, 9.87])
    assert out['SE'].tolist() == pytest.approx([2, 6])
    # The result can be combined again.
    again = combine_replicates(out.assign(ALL=1), ['ALL'])
    assert again['MOE'].tolist() == pytest.approx([4 * 3.29])


def test_combine_replicates_special_cases():
    df = _estimates(
        ('controlled', 5, 0, True, _around(5, 0)),
        # The replicates of controlled estimates can differ from them.
        ('controlled', 6, 0, True, _around(7, 0)),
        ('one', 10, 4, False, _around(10, 1)),
        ('zeros', 0, 11, False, _around(0, 0)),
        ('zeros', 0, 13, False, _around(0, 0)),
        (None, 10, 4, False, _around(10, 1)))
    out = combine_replicates(df, 'KEY').set_index('KEY')
    assert out['MOE'].to_dict() == {'controlled': 0, 'one': 4, 'zeros': 13}
    assert out['CONTROLLED'].to_dict() == {
        'controlled': True, 'one': False, 'zeros': False}


def test_unknown_controls_are_not_controlled():
    # As harmonize leaves them for geographies split or merged.
    df = _estimates(('a', 10, 5, False, _around(10, 1)),
                    ('a', 20, 5, False, _around(20, 2)))
    df['CONTROLLED'] = pd.Series([None, True], dtype=object)
    assert combine_replicates(df, 'KEY')['MOE'].tolist() == pytest.approx(
        [9.87])
    out = replicate_ratio(df, df.assign(CONTROLLED=True, ESTIMATE=40))
    assert out['CONTROLLED'].tolist() == [False, True]


def test_attrs_kept_for_maps(client):
    df = get_variance_replicates(client, 'B25003', 'county', 2023)
    assert combine_replicates(df, ['GEOID', 'VARIABLE']).attrs == df.attrs
    # Other sums are not of counties.
    other = {'vintage': 2023, 'dataset': 'acs/acs5'}
    assert combine_replicates(df, 'VARIABLE').attrs == other
    states = df.assign(GEOID=df['GEOID'].str[:2])
    assert combine_replicates(states, 'GEOID').attrs == other
    nation = get_variance_replicates(client, 'B25003', 'us', 2023)
    assert combine_replicates(nation, 'GEOID').attrs == other
    lines = {line: rows.set_index('GEOID')
             for line, rows in df.groupby('VARIABLE')}
    rented, units = lines['B25003_002E'], lines['B25003_001E']
    assert replicate_ratio(rented, units).attrs == df.attrs
    units.attrs['vintage'] = 2018
    assert replicate_ratio(rented, units).attrs == {
        'level': 'county', 'dataset': 'acs/acs5'}


def test_replicate_ratio():
    parts = _estimates(('a', 20, 5, False, _around(20, 1)),
                       ('zero', 0, 12, False, _around(0, 0)),
                       ('whole', 40, 9, False, _around(40, 2)),
                       ('controlled', 10, 0, True, _around(10, 0)),
                       ('undefined', 0, 12, False, _around(0, 0)))
    wholes = _estimates(('a', 50, 5, False, _around(50, 4)),
                        ('zero', 40, 9, False, _around(40, 2)),
                        ('whole', 40, 9, False, _around(40, 2)),
                        ('controlled', 40, 0, True, _around(40, 0)),
                        ('undefined', 0, 12, False, _around(0, 0)))
    out = replicate_ratio(parts, wholes).set_index('KEY')
    assert out['ESTIMATE'].tolist()[:4] == [0.4, 0, 1, 0.25]
    assert out['MOE'].loc['a'] == pytest.approx(
        replicate_moe(0.4, [21 / 54, 19 / 46] * 40))
    assert out['MOE'].loc['zero'] == pytest.approx(12 / 40)
    assert np.isnan(out['MOE'].loc['whole'])
    assert out['MOE'].loc['controlled'] == 0
    assert out.loc['undefined', ['ESTIMATE', 'MOE']].isna().all()


def test_replicate_ratio_with_a_denominator_of_zero():
    # The documentation's example 7: the replicate counts as 0.
    part = _estimates(('a', 40, 5, False, [30, 35, *[40] * 78]))
    whole = _estimates(('a', 50, 5, False, [50, 0, *[50] * 78]))
    out = replicate_ratio(part, whole)
    assert out[REPLICATE_COLUMNS].iloc[0].tolist() == [0.6, 0, *[0.8] * 78]
    assert out['MOE'].iloc[0] == pytest.approx(
        1.645 * (4 / 80 * (0.2 ** 2 + 0.8 ** 2)) ** 0.5)


def test_replicate_ratio_needs_matching_indexes():
    df = _estimates(('a', 20, 5, False, _around(20, 1)),
                    ('b', 20, 5, False, _around(20, 1)))
    for other in (df.iloc[::-1], df.iloc[:1]):
        with pytest.raises(ValueError, match='same index'):
            replicate_ratio(df, other)
    with pytest.raises(ValueError, match='duplicates'):
        replicate_ratio(df.set_index('ESTIMATE'), df.set_index('ESTIMATE'))


@pytest.mark.network
def test_replicates_live():
    # Tracts add up to the counties' published margins of error, which
    # the approximation misses.
    client = make_client()
    tracts = get_variance_replicates(client, 'B25003', 'tract', 2023,
                                     state='RI')
    counties = get_variance_replicates(client, 'B25003', 'county', 2023,
                                       state='RI')
    sums = combine_replicates(tracts.assign(GEOID=tracts['GEOID'].str[:5]),
                              ['GEOID', 'VARIABLE'])
    assert len(sums) == len(counties) == 15
    published = counties.sort_values(['GEOID', 'VARIABLE'], ignore_index=True)
    assert (sums['ESTIMATE'] == published['ESTIMATE']).all()
    assert (sums['MOE'] - published['MOE']).abs().max() <= 1
