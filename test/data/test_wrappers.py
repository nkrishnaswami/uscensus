import asyncio
import copy
import logging
from importlib.resources import files

import pytest

from uscensus.data import model, wrappers
from uscensus.util.errors import CensusError

_logger = logging.getLogger(__name__)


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
    _logger.info(ds.groups)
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
    _logger.info(wrapped_groups)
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


# Documents the catalog doesn't link to, as for datasets without tags,
# examples or sorts, come back empty without a request.
_LINKS = ('c_geographyLink', 'c_variablesLink', 'c_tagsLink',
          'c_examplesLink', 'c_groupsLink', 'c_sorts_url')


def test_missing_links_give_empty_documents(catalog, httpx_client_single_sync):
    for link in _LINKS:
        del catalog['dataset'][0][link]
    ds = wrappers.Catalog.get_catalog(httpx_client_single_sync).dataset[0]
    assert ds.geography.levels == {}
    assert not ds.geography.has_default
    assert ds.variables == {}
    assert ds.groups == {}
    assert ds.tags == []
    assert ds.examples == model.Examples()
    assert ds.sorts == []


@pytest.mark.asyncio
async def test_missing_links_give_empty_documents_async(
        catalog,
        httpx_client_single_async,
):
    for link in _LINKS:
        del catalog['dataset'][0][link]
    cat = await wrappers.Catalog.aget_catalog(httpx_client_single_async)
    ds = cat.dataset[0]
    assert (await ds.ageography).levels == {}
    assert await ds.avariables == {}
    assert await ds.agroups == {}
    assert await ds.atags == []
    assert await ds.aexamples == model.Examples()
    assert await ds.asorts == []
    # The sync properties were filled too.
    assert ds.tags == []
    assert ds.sorts == []


@pytest.mark.asyncio
async def test_async_properties_with_sync_client(
        examples,
        tags,
        variables,
        httpx_client_single_sync,
):
    ds = wrappers.Catalog.get_catalog(httpx_client_single_sync).dataset[0]
    assert len(await ds.avariables) == len(variables['variables'])
    assert (await ds.ageography).levels
    assert await ds.atags == tags['tags']
    assert (await ds.aexamples).get == examples['get']
    assert await ds.asorts == []
    group = next(iter((await ds.agroups).values()))
    assert await group.avariables


@pytest.mark.asyncio
async def test_async_properties_reuse_sync_values(httpx_client_single_sync):
    ds = wrappers.Catalog.get_catalog(httpx_client_single_sync).dataset[0]
    loaded = {name: getattr(ds, name) for name in (
        'geography', 'variables', 'groups', 'tags', 'examples', 'sorts')}
    group = next(iter(ds.groups.values()))
    group_variables = group.variables
    # Each awaitable returns the value already loaded, without refetching.
    assert await ds.ageography is loaded['geography']
    assert await ds.avariables is loaded['variables']
    assert await ds.agroups is loaded['groups']
    assert await ds.atags is loaded['tags']
    assert await ds.aexamples is loaded['examples']
    assert await ds.asorts is loaded['sorts']
    assert await group.avariables is group_variables


def _add_special_variables(variables):
    variables['variables']['PWGTP'] = {'label': 'Person weight', 'is-weight': True}
    variables['variables']['PERIOD'] = {'label': 'Period', 'required': 'true'}


def test_weight_and_required_variables(catalog, variables, httpx_client_single_sync):
    _add_special_variables(variables)
    ds = wrappers.Catalog.get_catalog(httpx_client_single_sync).dataset[0]
    # Only microdata datasets have weights.
    assert ds.weight_variables is None
    assert list(ds.required_variables) == ['PERIOD']
    catalog['dataset'][0]['c_isMicrodata'] = True
    microdata = wrappers.Catalog.get_catalog(httpx_client_single_sync).dataset[0]
    assert list(microdata.weight_variables) == ['PWGTP']


@pytest.mark.asyncio
async def test_weight_and_required_avariables(
        catalog,
        variables,
        httpx_client_single_async,
):
    _add_special_variables(variables)
    ds = (await wrappers.Catalog.aget_catalog(httpx_client_single_async)).dataset[0]
    assert await ds.aweight_variables is None
    assert list(await ds.arequired_variables) == ['PERIOD']
    catalog['dataset'][0]['c_isMicrodata'] = True
    microdata = (await wrappers.Catalog.aget_catalog(
        httpx_client_single_async)).dataset[0]
    assert list(await microdata.aweight_variables) == ['PWGTP']


def test_api_url_and_repr(catalog, httpx_client_single_sync):
    ds = wrappers.Catalog.get_catalog(httpx_client_single_sync).dataset[0]
    assert ds.api_url.startswith('https://')
    assert repr(ds) == f"<{ds.title}:1999:['nonemp']>"
    # Without a JSON API distribution there is no API URL.
    catalog['dataset'][0]['distribution'][0]['format'] = 'CSV'
    ds = wrappers.Catalog.get_catalog(httpx_client_single_sync).dataset[0]
    assert ds.api_url == ''


# ---- The async cached property behind the a-prefixed properties


class _Counter:
    def __init__(self):
        self.runs = 0

    @wrappers._async_cached_property
    async def value(self) -> int:
        """The value."""
        self.runs += 1
        await asyncio.sleep(0)
        return 42


@pytest.mark.asyncio
async def test_async_cached_property_runs_once():
    obj = _Counter()
    assert await obj.value == 42
    assert await obj.value == 42  # The cached value doesn't hide the property.
    assert obj.runs == 1


@pytest.mark.asyncio
async def test_async_cached_property_concurrent_awaits_share_one_run():
    obj = _Counter()
    assert await asyncio.gather(obj.value, obj.value, obj.value) == [42] * 3
    assert obj.runs == 1


@pytest.mark.asyncio
async def test_async_cached_property_per_instance():
    first, second = _Counter(), _Counter()
    await first.value
    await second.value
    assert (first.runs, second.runs) == (1, 1)


def test_async_cached_property_on_class():
    prop = _Counter.value
    assert isinstance(prop, wrappers._AsyncCachedProperty)
    assert prop.__doc__ == 'The value.'
    assert wrappers.Dataset.avariables.__doc__


@pytest.mark.asyncio
async def test_async_cached_property_runs_in_separate_event_loops():
    # A value computed under one event loop is reused under another.
    obj = _Counter()
    await obj.value

    def other_loop():
        return asyncio.run(obj.value)

    assert await asyncio.to_thread(other_loop) == 42
    assert obj.runs == 1


def test_async_cached_property_read_only():
    obj = _Counter()
    with pytest.raises(AttributeError, match="'value' is read-only"):
        obj.value = 1
