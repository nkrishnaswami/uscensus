import re

from uscensus.data import filters, model, wrappers


def _datasets_2022(client):
    catalog = wrappers.Catalog.get_catalog(client)
    return filters.filter_datasets(catalog.dataset, vintage=2022)


def test_filter_title_description(httpx_client_full_sync):
    datasets = _datasets_2022(httpx_client_full_sync)
    assert datasets
    by_title = filters.filter_datasets(datasets, title='Planning')
    assert by_title and all('Planning' in d.title for d in by_title)
    by_regex = filters.filter_datasets(datasets, title=re.compile('planning', re.IGNORECASE))
    assert by_regex == by_title
    by_desc = filters.filter_datasets(datasets, description=lambda s: False)
    assert by_desc == []


def test_filter_fetching_filters(httpx_client_full_sync, variables, tags):
    datasets = filters.filter_datasets(
        _datasets_2022(httpx_client_full_sync), title='Planning')
    var_name = next(iter(variables['variables']))
    assert filters.filter_datasets(datasets, variable=var_name) == datasets
    assert filters.filter_datasets(datasets, variable='no such variable') == []
    assert filters.filter_datasets(datasets, tag=tags['tags'][0]) == datasets
    assert filters.filter_datasets(datasets, geography='tract') == datasets
    # Geography matches exactly, not by substring.
    assert filters.filter_datasets(datasets, geography='trac') == []


def test_filter_groups_missing_universe(httpx_client_full_sync):
    ds = filters.filter_datasets(
        _datasets_2022(httpx_client_full_sync), title='Planning')[0]
    ds.__dict__['groups'] = {
        'G1': wrappers.Group(
            model.Group(name='G1', description='desc', variables=''),
            ds.client),
    }
    assert filters.filter_datasets([ds], group='zzz') == []
    assert filters.filter_datasets([ds], group='desc') == [ds]


def test_filter_description_tags_and_geography_forms(httpx_client_full_sync):
    datasets = filters.filter_datasets(
        _datasets_2022(httpx_client_full_sync), title='Planning')
    word = datasets[0].description.split()[0]
    assert filters.filter_datasets(datasets, description=word)
    assert filters.filter_datasets(datasets, tag='no such tag') == []
    assert filters.filter_datasets(
        datasets, geography=re.compile('tr.ct')) == datasets
    assert filters.filter_datasets(datasets, geography=re.compile('tr')) == []
    assert filters.filter_datasets(
        datasets, geography=lambda level: level == 'tract') == datasets


def test_filter_one_or_several_vintages(httpx_client_full_sync):
    catalog = wrappers.Catalog.get_catalog(httpx_client_full_sync)
    one = filters.filter_datasets(catalog.dataset, vintage=2022)
    several = filters.filter_datasets(catalog.dataset, vintage=[2021, 2022])
    assert one and {d.c_vintage for d in one} == {2022}
    assert set(several) > set(one)
    assert {d.c_vintage for d in several} == {2021, 2022}
