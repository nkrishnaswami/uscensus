"""Tests for uscensus.data.history, against group documents built in
memory.
"""
import json
import logging

import httpx
import pytest

from uscensus.data import (
    avariable_history,
    variable_history,
    variable_renames,
)
from uscensus.data.history import _Line, _match
from uscensus.util.errors import CensusHTTPError
from uscensus.util.webcache import make_client

DATASET = 'acs/acs5/profile'

# A data profile, DP99, in 2017 and in 2019 after it was renumbered, as
# DP02 was.  2013 has 2017's labels in the 2010s style; 2015 is missing.
LABELS_2017 = {
    'DP99_0001E': 'Estimate!!HOUSEHOLDS!!Total households',
    'DP99_0002E': "Estimate!!EDUCATION!!Percent bachelor's degree or higher",
    'DP99_0003E': 'Estimate!!VETERANS!!Civilian veterans',
    'DP99_0003PE': 'Percent Estimate!!VETERANS!!Percent civilian veterans',
    'DP99_0004E': 'Estimate!!WORLD REGION OF BIRTH OF FOREIGN BORN!!Africa',
    'DP99_0005E': ('Estimate!!HOUSEHOLDS!!Total households!!With own '
                   'children of the householder under 18 years'),
    'DP99_0006E': ('Estimate!!RESIDENCE!!Different house (in the U.S. or '
                   'abroad)!!Abroad'),
    'DP99_0007E': 'Estimate!!AGE!!Total',
    'DP99_0008E': 'Estimate!!AGE!!Total',
    'DP99_0009E': 'Estimate!!SEX!!Male',
    'DP99_0010E': ('Estimate!!INCOME (IN 2017 INFLATION-ADJUSTED DOLLARS)'
                   '!!Median'),
    # Like 2019's 'Bachelor's degree or higher' but for the last element.
    'DP99_0011E': ("Estimate!!EDUCATION!!Population 25 years and over!!"
                   "Bachelor's degree"),
}
LABELS_2019 = {
    'DP99_0001E': 'Estimate!!HOUSEHOLDS!!Total households:',
    'DP99_0002E': ('Estimate!!EDUCATION!!Population 25 years and over!!High '
                   'school graduate or higher'),
    'DP99_0003E': ("Estimate!!EDUCATION!!Population 25 years and over!!"
                   "Bachelor's degree or higher"),
    'DP99_0004E': 'Estimate!!VETERANS!!Civilian veterans',
    'DP99_0004PE': 'Percent!!VETERANS!!Civilian veterans',
    'DP99_0005E': 'Estimate!!WORLD REGION OF BIRTH OF FOREIGN-BORN!!Africa',
    'DP99_0006E': ('Estimate!!HOUSEHOLDS!!Total households!!With children '
                   'of the householder under 18 years'),
    'DP99_0007E': 'Estimate!!RESIDENCE!!Abroad',
    'DP99_0008E': 'Estimate!!AGE!!Total',
    'DP99_0009E': 'Estimate!!SEX!!Male',
    'DP99_0010E': 'Estimate!!SEX!!Male',
    'DP99_0011E': ('Estimate!!INCOME (IN 2019 INFLATION-ADJUSTED DOLLARS)'
                   '!!Median'),
}
LABELS = {2013: LABELS_2017, 2017: LABELS_2017, 2019: LABELS_2019}


def _document(labels):
    variables = {name: {'label': label, 'group': 'DP99'}
                 for name, label in labels.items()}
    # Margins of error, annotations and other variables are not followed.
    for name, label in labels.items():
        variables[name[:-1] + 'M'] = {'label': label.replace(
            'Estimate', 'Margin of Error'), 'group': 'DP99'}
        variables[name + 'A'] = {'label': 'Annotation', 'group': 'DP99'}
    variables['NAME'] = {'label': 'Geographic Area Name', 'group': 'N/A'}
    variables['GEO_ID'] = {'label': 'Geography', 'group': 'DP99'}
    return {'variables': variables}


class FakeApi:
    """Group documents by vintage; others are missing (404), and
    `status` sets another status for every request.
    """

    def __init__(self):
        self.status = None
        self.urls = []

    def __call__(self, request):
        self.urls.append(str(request.url))
        if self.status is not None:
            return httpx.Response(self.status, text='error: unknown')
        parts = request.url.path.split('/')
        vintage = int(parts[2])
        if ('/'.join(parts[3:-2]) != DATASET or parts[-1] != 'DP99.json'
                or vintage not in LABELS):
            return httpx.Response(404, text='error: unknown/unsupported')
        return httpx.Response(200, content=json.dumps(
            _document(LABELS[vintage])))


class SyncTransport(httpx.BaseTransport):
    def __init__(self, handler):
        self.handler = handler

    def handle_request(self, request):
        return self.handler(request)


class AsyncTransport(httpx.AsyncBaseTransport):
    def __init__(self, handler):
        self.handler = handler

    async def handle_async_request(self, request):
        return self.handler(request)


@pytest.fixture
def api():
    return FakeApi()


@pytest.fixture
def client(api):
    with make_client(cache=':memory:', transport=SyncTransport(api)) as c:
        yield c


def _history(client, **kwargs):
    kwargs = {'vintages': [2013, 2015, 2017, 2019], **kwargs}
    return variable_history(client, DATASET, 'DP99', **kwargs)


def _text(value):
    return value if isinstance(value, str) else None


def _row(history, variable, vintage):
    row = history[(history['VARIABLE'] == variable)
                  & (history['VINTAGE'] == vintage)].iloc[0]
    return _text(row['MATCHED']), _text(row['MATCH']), bool(row['REUSED'])


# ---------------------------------------------------------------------------
# Steps
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('variable,expected', [
    # Normalized: trailing colons, hyphens between words, a percent's
    # kind word and leading 'percent', and years.
    ('DP99_0001E', ('DP99_0001E', 'normalized', False)),
    ('DP99_0004PE', ('DP99_0003PE', 'normalized', False)),
    ('DP99_0005E', ('DP99_0004E', 'normalized', True)),
    ('DP99_0011E', ('DP99_0010E', 'normalized', True)),
    ('DP99_0004E', ('DP99_0003E', 'same', True)),
    # A heading removed above the line.
    ('DP99_0007E', ('DP99_0006E', 'ancestors', True)),
    ('DP99_0006E', ('DP99_0005E', 'fuzzy', True)),
    # A count that was a percent, and is not the narrower line with the
    # same heading: no match, and the ID meant other data.
    ('DP99_0003E', (None, None, True)),
    ('DP99_0002E', (None, None, True)),
])
def test_steps(client, variable, expected):
    assert _row(_history(client), variable, 2017) == expected


def test_ambiguous(client):
    history = _history(client)
    # Two 2017 lines with the same label.
    row = history[(history['VARIABLE'] == 'DP99_0008E')
                  & (history['VINTAGE'] == 2017)].iloc[0]
    assert (_text(row['MATCHED']), row['MATCH']) == (None, 'ambiguous')
    assert row['CANDIDATES'] == ('DP99_0007E', 'DP99_0008E')
    # Two 2019 lines that claim the same 2017 line equally.
    for variable in ('DP99_0009E', 'DP99_0010E'):
        row = history[(history['VARIABLE'] == variable)
                      & (history['VINTAGE'] == 2017)].iloc[0]
        assert row['MATCH'] == 'ambiguous'
        assert row['CANDIDATES'] == ('DP99_0009E',)


def test_variable_renames(client):
    history = _history(client, variables=[
        'DP99_0004E', 'DP99_0004PE', 'DP99_0006E', 'DP99_0008E'])
    renames = variable_renames(history)
    assert sorted(renames) == [2013, 2015, 2017, 2019]
    # Margins of error follow their estimates; the ambiguous DP99_0008E
    # is left out.
    assert renames[2017] == {
        'DP99_0003E': 'DP99_0004E', 'DP99_0003M': 'DP99_0004M',
        'DP99_0003PE': 'DP99_0004PE', 'DP99_0003PM': 'DP99_0004PM',
        'DP99_0005E': 'DP99_0006E', 'DP99_0005M': 'DP99_0006M'}
    assert renames[2015] == {}
    assert renames[2019] == {
        f'DP99_{n}': f'DP99_{n}' for n in [
            '0004E', '0004M', '0004PE', '0004PM', '0006E', '0006M',
            '0008E', '0008M']}
    # Only the strict steps, without margins: the fuzzy match is out.
    strict = variable_renames(history, matches=('same', 'normalized'),
                              moes=False)
    assert strict[2017] == {'DP99_0003E': 'DP99_0004E',
                            'DP99_0003PE': 'DP99_0004PE'}


def test_variable_renames_unknown_step(client):
    with pytest.raises(ValueError, match=r"Unknown match steps \['exact'\]"):
        variable_renames(_history(client), matches=['exact'])


def test_labels():
    # Older labels without the kind of variable first.
    assert _Line('B01001_002E', 'Total:!!Male:').path == ('total', 'male')
    line = _Line('DP99_0001PE', 'Percent Estimate!!EDUCATION!!Percent '
                 "bachelor\u2019s degree or higher, 2017")
    assert line.path == ('education', "bachelor's degree or higher, ####")
    assert not line.percent
    assert _Line('DP99_0001E', 'Estimate!!Percent foreign-born').percent


def test_competing_fuzzy_claims():
    # Both lines are most like the second target; the closer one takes
    # it, and the other finds the first.
    source = {'A': _Line('DP99_0011E', 'Estimate!!HOUSEHOLDS!!Married-couple'
                         ' household!!With children of the householder'),
              'B': _Line('DP99_0012E', 'Estimate!!HOUSEHOLDS!!Cohabiting '
                         'couple household!!With children of the '
                         'householder')}
    target = {'C': _Line('DP99_0011E', 'Estimate!!HOUSEHOLDS!!Married-couple'
                         ' family!!With own children of the householder'),
              'D': _Line('DP99_0012E', 'Estimate!!HOUSEHOLDS!!Cohabiting '
                         'couple household!!With own children of the '
                         'householder')}
    matches = _match({'DP99_0011E': source['A'], 'DP99_0012E': source['B']},
                     {'DP99_0011E': target['C'], 'DP99_0012E': target['D']},
                     0.85)
    assert {k: (m.variable, m.step) for k, m in matches.items()} == {
        'DP99_0011E': ('DP99_0011E', 'fuzzy'),
        'DP99_0012E': ('DP99_0012E', 'fuzzy')}
    # With the default cutoff, neither is similar enough to the first.
    matches = _match({'DP99_0011E': source['A']},
                     {'DP99_0011E': target['C']}, 0.9)
    assert matches['DP99_0011E'].step is None


# ---------------------------------------------------------------------------
# Chains
# ---------------------------------------------------------------------------

def test_weakest_step_on_the_way(client):
    history = _history(client)
    # 2017 to 2013 is the same, but 2019 to 2017 was fuzzy.
    assert _row(history, 'DP99_0006E', 2013) == ('DP99_0005E', 'fuzzy',
                                                 True)
    assert _row(history, 'DP99_0004E', 2013) == ('DP99_0003E', 'same', True)
    # The base vintage.
    assert _row(history, 'DP99_0003E', 2019) == ('DP99_0003E', 'same',
                                                 False)


def test_missing_vintage(client, caplog):
    with caplog.at_level(logging.WARNING, logger='uscensus.data.history'):
        history = _history(client)
    assert 'has no group DP99 in 2015' in caplog.text
    rows = history[history['VINTAGE'] == 2015]
    assert rows['MATCHED'].isna().all() and rows['MATCH'].isna().all()
    assert not rows['REUSED'].any()
    assert rows['CANDIDATES'].map(len).eq(0).all()


def test_forward_from_an_earlier_base(client):
    history = _history(client, base=2017, variables=['DP99_0003E',
                                                     'DP99_0002E'])
    assert list(history.columns) == [
        'VARIABLE', 'LABEL', 'VINTAGE', 'MATCHED', 'MATCHED_LABEL', 'MATCH',
        'REUSED', 'CANDIDATES']
    assert _row(history, 'DP99_0003E', 2019) == ('DP99_0004E', 'same', True)
    assert _row(history, 'DP99_0002E', 2019) == (None, None, True)
    row = history[(history['VARIABLE'] == 'DP99_0003E')
                  & (history['VINTAGE'] == 2019)].iloc[0]
    assert row['LABEL'] == LABELS_2017['DP99_0003E']
    assert row['MATCHED_LABEL'] == LABELS_2019['DP99_0004E']
    assert history.pivot(index='VARIABLE', columns='VINTAGE',
                         values='MATCHED').shape == (2, 4)


def test_one_vintage(client, api):
    history = _history(client, vintages=[2019])
    assert len(history) == len(LABELS_2019)
    assert (history['MATCH'] == 'same').all()
    assert len(api.urls) == 1
    assert api.urls[0] == ('https://api.census.gov/data/2019/acs/acs5/'
                           'profile/groups/DP99.json')


# ---------------------------------------------------------------------------
# Errors
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('kwargs,match', [
    ({'vintages': []}, 'Give at least one vintage'),
    ({'base': 2016}, 'The base vintage 2016 is not one of'),
    ({'cutoff': 0}, r'cutoff must be in \(0, 1\]'),
    ({'cutoff': 1.5}, r'cutoff must be in \(0, 1\]'),
    ({'variables': ['DP99_0001M', 'DP99_0099E', 'DP99_0001E']},
     r"Not estimate or percent variables of DP99 in 2019: \[.DP99_0001M., .DP99_0099E.\]"),
    ({'base': 2015}, 'has no group DP99 in 2015, the base vintage'),
])
def test_invalid(client, kwargs, match):
    with pytest.raises(ValueError, match=match):
        _history(client, **kwargs)


def test_other_errors_are_raised(client, api):
    api.status = 400
    with pytest.raises(CensusHTTPError):
        _history(client)


# ---------------------------------------------------------------------------
# Async
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_async_matches_sync(client, api):
    expected = _history(client)
    async with make_client(cache=':memory:', transport=AsyncTransport(api),
                           sync=False) as aclient:
        result = await avariable_history(
            aclient, DATASET, 'DP99', [2013, 2015, 2017, 2019])
        api.status = 400
        with pytest.raises(CensusHTTPError):
            await avariable_history(aclient, DATASET, 'DP99', [2011])
    assert result.equals(expected)


# ---------------------------------------------------------------------------
# Live test
# ---------------------------------------------------------------------------

@pytest.mark.network
def test_live_data_profile_renumbering():
    # DP02 was renumbered in 2019: the count with a bachelor's degree or
    # higher is DP02_0068E from 2019 and DP02_0067E in 2018, when
    # DP02_0068E was another line.
    with make_client(cache=':memory:') as client:
        history = variable_history(client, 'acs/acs5/profile', 'DP02',
                                   [2018, 2019, 2023],
                                   variables=['DP02_0068E', 'DP02_0068PE'])
    assert _row(history, 'DP02_0068E', 2018) == ('DP02_0067E', 'same', True)
    assert _row(history, 'DP02_0068E', 2019) == ('DP02_0068E', 'same',
                                                 False)
    assert _row(history, 'DP02_0068PE', 2018)[0] == 'DP02_0067PE'
