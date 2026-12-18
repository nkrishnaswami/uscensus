from types import SimpleNamespace

import pandas as pd
import pytest

from uscensus.data import filters, model, search, search_variables_across, wrappers


def _planning_dataset(client):
    catalog = wrappers.Catalog.get_catalog(client)
    return filters.filter_datasets(
        catalog.dataset, vintages=[2022], title='Planning')[1]


def _dataset(title, path, vintage, description='', keyword=()):
    return SimpleNamespace(title=title, c_dataset=path, c_vintage=vintage,
                           description=description, keyword=list(keyword))


def _variables(**labels):
    """Variables named by keyword, each with a label and optionally a
    concept and group: name=(label, concept, group).
    """
    return {name: model.Variable(label=label, concept=concept, group=group)
            for name, (label, concept, group) in labels.items()}


# Helpers

def test_label_text_and_depth():
    assert search._label_text('Estimate!!Total:!!Male:') == 'Estimate Total Male'
    assert search._label_depth('Estimate!!Total') == 0
    assert search._label_depth('Estimate!!Median age --!!Total:') == 0
    assert search._label_depth('Estimate!!Total:!!Male:') == 1
    assert search._label_depth('Estimate!!Total:!!Male:!!Under 5 years') == 2
    assert search._label_depth('Total population') == 0


def test_path_text_names_programs():
    assert search._path_text(['acs', 'acs5']) == (
        'acs acs5 American Community Survey ACS')
    assert search._path_text(['ecnbasic']) == 'ecnbasic Economic Census'
    assert search._path_text(['timeseries', 'poverty', 'saipe']) == (
        'timeseries poverty saipe Small Area Income and Poverty Estimates')
    assert search._path_text(['unknown']) == 'unknown'


def test_priors():
    assert search._group_prior('B19013') == 1.0
    assert search._group_prior('B19013A') == 0.9
    assert search._group_prior('B992701') == 0.5
    assert search._group_prior('P13') == 1.0
    assert search._variable_prior('Household income allocation flag') == 0.5
    assert search._variable_prior('Household income') == 1.0


def test_fts_query_quotes_words():
    # FTS5 operators and punctuation in queries are taken literally.
    words = search._words('rent AND "NOT" (median)* -- B19013_001E')
    assert words == ['rent', 'and', 'not', 'median', 'b19013_001e']
    assert search._fts_query(['a', 'b'], 'all') == '"a" "b"'
    assert search._fts_query(['a', 'b'], 'any') == '"a" OR "b"'


# _TextIndex

@pytest.fixture
def text_index():
    return search._TextIndex(('text',), (1,), [
        ('median gross rent',), ('rents paid',), ('median age',), ('NOT rent',)])


def test_text_index_match_modes(text_index):
    assert {row for row, _ in text_index.search('median rent', 'all')} == {0}
    assert {row for row, _ in text_index.search('median rent', 'any')} == {0, 1, 2, 3}
    # Stems: "rent" finds "rents".
    assert {row for row, _ in text_index.search('rent', 'all')} == {0, 1, 3}
    # Most relevant first.
    rows = [row for row, _ in text_index.search('median age', 'any')]
    assert rows[0] == 2


def test_text_index_auto_falls_back_to_any(text_index):
    assert text_index.search('median income', 'all') == []
    assert {row for row, _ in text_index.search('median income')} == {0, 2}


def test_text_index_operators_are_words(text_index):
    assert [row for row, _ in text_index.search('NOT')] == [3]
    assert {row for row, _ in text_index.search('rent OR age', 'all')} == set()


def test_text_index_errors(text_index):
    with pytest.raises(ValueError, match='No words'):
        text_index.search('--')
    with pytest.raises(ValueError, match='match must be one of'):
        text_index.search('rent', 'some')


# Datasets

DATASETS = [
    _dataset('ACS 5-Year Detailed Tables', ['acs', 'acs5'], 2023,
             'The American Community Survey (ACS) is an ongoing survey.'),
    _dataset('ACS 5-Year Comparison Profiles', ['acs', 'acs5', 'cprofile'], 2023,
             'The American Community Survey (ACS) is an ongoing survey. '
             'Comparison profiles compare years.'),
    _dataset('American Community Survey: 5-Year Estimates: Detailed Tables 5-Year',
             ['acs', 'acs5'], 2021, 'The American Community Survey (ACS) ...'),
    _dataset('County Business Patterns', ['cbp'], 2021, 'Business establishments'),
    _dataset('County Business Patterns', ['cbp'], 2020, 'Business establishments'),
    _dataset('Time Series Small Area Health Insurance Estimates',
             ['timeseries', 'healthins', 'sahie'], None, 'Health insurance'),
]


def test_dataset_search_ranks_and_filters():
    index = search.DatasetIndex(DATASETS)
    results = index.search('county business patterns')
    assert results.path.tolist() == ['cbp', 'cbp']
    # Among equals, the newest first.
    assert results.vintage.tolist() == [2021, 2020]
    assert index.search('county business patterns', vintage=2020).vintage.tolist() == [2020]
    assert index.search('county business patterns', vintage=[2019, 2020]).vintage.tolist() == [2020]
    assert list(results.columns) == ['vintage', 'path', 'title', 'score', 'dataset']
    assert results.dataset.iloc[0] is DATASETS[3]


def test_dataset_search_program_names():
    # Titles say "ACS" in some vintages and "American Community Survey"
    # in others; either finds both.
    index = search.DatasetIndex(DATASETS)
    for query in ('american community survey detailed tables',
                  'acs detailed tables'):
        assert set(index.search(query).vintage) >= {2021, 2023}


def test_dataset_search_path_and_latest():
    index = search.DatasetIndex(DATASETS)
    # The shortest matching path ranks first, despite descriptions.
    assert index.search('acs5', vintage=2023).path.iloc[0] == 'acs/acs5'
    latest = index.search('acs5', latest=True)
    assert sorted(zip(latest.path, latest.vintage)) == [
        ('acs/acs5', 2023), ('acs/acs5/cprofile', 2023)]
    # Timeseries datasets have no vintage.
    sahie = index.search('health insurance')
    assert sahie.path.tolist() == ['timeseries/healthins/sahie']
    assert sahie.vintage.isna().all()


def test_dataset_search_limit():
    index = search.DatasetIndex(DATASETS)
    assert len(index.search('acs', limit=2)) == 2
    assert len(index.search('acs', limit=None)) == 3
    assert index.search('zzzz').empty
    with pytest.raises(ValueError, match='No words'):
        index.search('--')


def test_catalog_search(httpx_client_full_sync):
    catalog = wrappers.Catalog.get_catalog(httpx_client_full_sync)
    results = catalog.search('county business patterns', vintage=1986)
    assert results.path.iloc[0] == 'cbp'
    assert results.vintage.iloc[0] == 1986
    assert isinstance(results.dataset.iloc[0], wrappers.Dataset)
    # The index is built once.
    assert catalog._dataset_index is catalog._dataset_index


# Groups

def _groups(**descriptions):
    return {name: SimpleNamespace(name=name, description=description,
                                  universe='Households')
            for name, description in descriptions.items()}


def test_group_search_priors_and_relevance():
    index = search.GroupIndex(_groups(
        B19013='Median Household Income',
        B19013A='Median Household Income',
        B99191='Median Household Income',
        B25099='Mortgage Status by Median Household Income'))
    groups = index.search('median household income').group.tolist()
    # The base table first, its race iteration ahead of the allocation
    # table with the same description.
    assert groups[0] == 'B19013'
    assert groups.index('B19013A') < groups.index('B99191')
    relevance = index.relevance('median household income')
    assert relevance['B19013'] == 1
    assert relevance['B19013'] > relevance['B19013A'] > relevance['B99191']
    assert index.relevance('zzzz') == {}


def test_group_relevance_shares_ranks():
    index = search.GroupIndex(_groups(B01='Median Age', B02='Median Age',
                                      B03='Median Age by Sex and Nativity'))
    relevance = index.relevance('median age')
    assert relevance['B01'] == relevance['B02'] == 1
    assert relevance['B03'] == pytest.approx(1 / (1 + search.GROUP_RANK_SCALE))


def test_dataset_search_groups(httpx_client_full_sync):
    ds = _planning_dataset(httpx_client_full_sync)
    results = ds.search_groups('poverty status families social security')
    # B17015 or its collapsed version, C17015, with the same description.
    assert results.group.iloc[0] in ('B17015', 'C17015')
    assert list(results.columns) == ['group', 'description', 'universe', 'score']
    assert ds.search_groups('B17015').group.tolist() == ['B17015']


# Variables

def test_variable_search_prefers_totals():
    index = search.VariableIndex(_variables(
        B25031_002E=('Estimate!!Median gross rent --!!Total:!!No bedroom',
                     'Median Gross Rent by Bedrooms', 'B25031'),
        B25064_001E=('Estimate!!Median gross rent',
                     'Median Gross Rent (Dollars)', 'B25064'),
    ))
    assert index.search('median gross rent').variable.tolist() == [
        'B25064_001E', 'B25031_002E']


def test_variable_search_demotes_allocation_flags():
    index = search.VariableIndex(_variables(
        FHINCP=('Household income allocation flag', '', ''),
        HINCP=('Household income past 12 months', '', ''),
    ))
    assert index.search('household income').variable.tolist() == ['HINCP', 'FHINCP']


def test_variable_search_group_relevance():
    variables = _variables(
        B29004_001E=('Estimate!!Median household income', 'Median Household Income', 'B29004'),
        B19013_001E=('Estimate!!Median household income', 'Median Household Income', 'B19013'),
    )
    index = search.VariableIndex(variables)
    ranked = index.search('median household income',
                          group_relevance={'B19013': 1.0, 'B29004': 0.5})
    assert ranked.variable.tolist() == ['B19013_001E', 'B29004_001E']
    ranked = index.search('median household income',
                          group_relevance={'B29004': 1.0})
    assert ranked.variable.tolist() == ['B29004_001E', 'B19013_001E']


def test_variable_search_skips_geography_and_attributes():
    variables = _variables(
        B01003_001M=('Margin of Error!!Total population', '', 'B01003'),
        B01003_001E=('Estimate!!Total population', '', 'B01003'),
        ucgid=('Uniform Census Geography Identifier clause', '', ''),
    )
    variables['B01003_001E'] = variables['B01003_001E'].model_copy(
        update={'attributes': 'B01003_001M,B01003_001EA'})
    index = search.VariableIndex(variables)
    assert index.names == ['B01003_001E']


def test_dataset_search_variables(httpx_client_full_sync):
    ds = _planning_dataset(httpx_client_full_sync)
    results = ds.search_variables('poverty families social security')
    assert list(results.columns) == ['variable', 'label', 'concept', 'group', 'score']
    assert results.group.iloc[0] == 'B17015'
    # Margins of error and annotations are left out.
    assert not results.variable.str.endswith(('M', 'EA', 'MA')).any()
    in_group = ds.search_variables('total', group='B17015', limit=None)
    assert set(in_group.group) == {'B17015'}
    assert in_group.variable.iloc[0] == 'B17015_001E'


def test_search_variables_across(httpx_client_full_sync):
    ds = _planning_dataset(httpx_client_full_sync)
    results = search_variables_across([ds, ds], 'poverty families', limit=5)
    assert len(results) == 5
    assert list(results.columns) == ['vintage', 'path', 'variable', 'label',
                                     'concept', 'group', 'score', 'dataset']
    assert results.score.is_monotonic_decreasing
    assert (results.dataset == ds).all()
    assert results.vintage.iloc[0] == ds.c_vintage
    empty = search_variables_across([], 'poverty')
    assert empty.empty and 'dataset' in empty.columns


@pytest.mark.asyncio
async def test_search_with_async_client(httpx_client_full_async):
    catalog = await wrappers.Catalog.aget_catalog(httpx_client_full_async)
    ds = filters.filter_datasets(
        catalog.dataset, vintages=[2022], title='Planning')[1]
    assert not catalog.search('planning database', vintage=2022).empty
    await ds.aload()
    results = ds.search_variables('poverty families social security')
    assert isinstance(results, pd.DataFrame)
    assert results.group.iloc[0] == 'B17015'
