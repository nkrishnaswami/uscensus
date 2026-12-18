import copy
import logging
from importlib.resources import files

import pytest

from uscensus.incremental import model, wrappers
from uscensus.util.errors import CensusError


def test_catalog(catalog, groups, one_group, variables, httpx_client_single_sync):
    cat = wrappers.Catalog.get_catalog(httpx_client_single_sync)
    assert len(cat.dataset) == 1
    ds = cat.dataset[0]
    raw = catalog['dataset'][0]
    assert ds.c_dataset == raw['c_dataset']
    assert ds.title == raw['title']
    assert ds.description == raw['description']
    assert len(ds.variables) == len(variables['variables'])
    for (key1, var), (key2, rawvar) in zip(ds.variables.items(),
                                           variables['variables'].items(), strict=False):
        assert key1 == key2
        assert var.label == rawvar['label']
    assert len(ds.groups) == len(groups['groups'])
    logging.info(ds.groups)
    raw_group = groups['groups'][0]
    group = ds.groups[raw_group['name']]
    assert group.name == raw_group['name']
    assert group.description == raw_group['description']
    assert len(group.variables) == len(one_group['variables'])


@pytest.mark.asyncio
async def test_catalog_async(catalog, groups, one_group, variables, httpx_client_single_async):
    cat = await wrappers.Catalog.aget_catalog(httpx_client_single_async)
    assert len(cat.dataset) == 1
    ds = cat.dataset[0]
    raw = catalog['dataset'][0]
    assert ds.c_dataset == raw['c_dataset']
    assert ds.title == raw['title']
    assert ds.description == raw['description']
    wrapped_variables = await ds.avariables
    assert len(wrapped_variables) == len(variables['variables'])
    for (key1, var), (key2, rawvar) in zip(wrapped_variables.items(),
                                           variables['variables'].items(), strict=False):
        assert key1 == key2
        assert var.label == rawvar['label']
    wrapped_groups = await ds.agroups
    assert len(wrapped_groups) == len(groups['groups'])
    logging.info(wrapped_groups)
    raw_group = groups['groups'][0]
    group = wrapped_groups[raw_group['name']]
    assert group.name == raw_group['name']
    assert group.description == raw_group['description']
    wrapped_group_variables = await group.avariables
    assert len(wrapped_group_variables) == len(one_group['variables'])


def test_dataset_copy(httpx_client_single_sync):
    cat = wrappers.Catalog.get_catalog(httpx_client_single_sync)
    ds = cat.dataset[0]
    clone = copy.copy(ds)
    assert clone.title == ds.title


def test_distribution_type_alias():
    dist = model.DcatDistribution.model_validate(
        {'@type': 'dcat:Distribution', 'accessURL': 'u', 'format': 'API'})
    assert dist.type_ == 'dcat:Distribution'
    assert dist.mediaType == ''


def test_contact_optional_fields():
    assert model.DcatContact.model_validate({'fn': 'x'}).hasEmail == ''


@pytest.mark.asyncio
async def test_async_properties_fill_sync_cache(variables, httpx_client_single_async):
    cat = await wrappers.Catalog.aget_catalog(httpx_client_single_async)
    ds = cat.dataset[0]
    with pytest.raises(CensusError, match='await "ageography"'):
        ds.geography  # noqa: B018
    await ds.aload(tags=True)
    # The sync properties now work with the async client.
    assert len(ds.variables) == len(variables['variables'])
    assert ds.geography.levels
    assert isinstance(ds.tags, list)
    group = next(iter(ds.groups.values()))
    await group.avariables
    assert group.variables == await group.avariables


def test_current_catalog_format():
    """The catalog format as served in late 2026: conformsTo is an
    object, datasets are "@type": "Dataset", and spatial/temporal are
    lists of objects.
    """
    content = files('test.sample_data').joinpath('data_2026.json').read_text()
    catalog = model.Catalog.model_validate_json(content)
    assert len(catalog.dataset) == 2
    assert isinstance(catalog.conformsTo, model.DcatStandard)
    dataset = catalog.dataset[0]
    assert dataset.type_ == model.DcatDatasetType.Dataset
    assert dataset.temporal and dataset.temporal[0].description


def test_examples_and_sorts(examples, httpx_client_single_sync):
    ds = wrappers.Catalog.get_catalog(httpx_client_single_sync).dataset[0]
    assert ds.examples.get == examples['get']
    assert [f.name for f in ds.examples.fips] == [
        f['name'] for f in examples['fips']]
    assert ds.sorts == []
