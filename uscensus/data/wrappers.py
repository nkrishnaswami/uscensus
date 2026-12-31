"""Wrappers for the documents in the Census Data API that fetch linked
auxiliary documents on demand.  These delegate most attibute access to
the dataclasses in the `model` module.

Each linked document is exposed as a pair of properties: a synchronous
one (e.g. `Dataset.variables`) and an awaitable one (e.g.
`Dataset.avariables`).  With an `httpx.Client` either may be used.  With
an `httpx.AsyncClient` the synchronous property cannot fetch, but
awaiting the async property (or `Dataset.aload()`) also fills the
synchronous property's cache, after which synchronous consumers such
as the query builders and dataset filters work normally.
"""
import asyncio
import json
import logging
from collections.abc import Callable, Coroutine, Iterable
from functools import cached_property
from typing import Any, Generic, Self, TypeVar, cast, overload

import httpx
import pandas as pd

from uscensus.data import model, search
from uscensus.util.errors import CensusError, CensusHTTPError
from uscensus.util.webcache import afetch, fetch

_logger = logging.getLogger(__name__)

_T = TypeVar('_T')


# ---------------------------------------------------------------------------
# Async cached properties
# ---------------------------------------------------------------------------

class _AsyncCachedProperty(Generic[_T]):
    """A property whose value an async method computes once: each
    access gives an awaitable of the value, which runs the method on the
    first await and caches the result on the instance.  Concurrent first
    awaits share one run.

    The values and locks are kept in the instance's `__dict__`, under
    `_async_values` and `_async_locks` rather than the property's name,
    which would shadow the property.
    """

    def __init__(self, func: Callable[[Any], Coroutine[Any, Any, _T]]) -> None:
        self.func = func
        self.name = func.__name__
        # For help() and doc generators.
        self.__doc__ = func.__doc__

    def __set_name__(self, owner: type, name: str) -> None:
        self.name = name

    @overload
    def __get__(self, instance: None, owner: type | None = None) -> Self: ...

    @overload
    def __get__(self, instance: object,
                owner: type | None = None) -> Coroutine[Any, Any, _T]: ...

    def __get__(self, instance: object | None,
                owner: type | None = None) -> Self | Coroutine[Any, Any, _T]:
        if instance is None:
            return self
        return self._value(instance)

    def __set__(self, instance: object, value: object) -> None:
        # Read-only, like a property without a setter.  Defining it also
        # makes this a data descriptor, which doc generators show as a
        # property rather than a method.
        raise AttributeError(f'property {self.name!r} is read-only')

    async def _value(self, instance: Any) -> _T:
        values = instance.__dict__.setdefault('_async_values', {})
        if self.name in values:
            return values[self.name]
        locks = instance.__dict__.setdefault('_async_locks', {})
        async with locks.setdefault(self.name, asyncio.Lock()):
            # Another task may have computed it while this one waited.
            if self.name not in values:
                values[self.name] = await self.func(instance)
            return values[self.name]


def _async_cached_property(
        func: Callable[[Any], Coroutine[Any, Any, _T]],
) -> _AsyncCachedProperty[_T]:
    """Make an async method an async cached property (see
    `_AsyncCachedProperty`): `await obj.name` gives its value.
    """
    return _AsyncCachedProperty(func)


# ---------------------------------------------------------------------------
# Shared helpers
# ---------------------------------------------------------------------------

class _ModelDelegate:
    """Mixin providing attribute delegation to `self._model`.

    Any attribute not found on the wrapper itself falls through to the
    wrapped pydantic model instance.
    """

    _model: object

    def __getattr__(self, attr: str):
        # Guard against infinite recursion when `_model` is not yet set,
        # e.g. while copying or unpickling.
        if attr == '_model':
            raise AttributeError(attr)
        return getattr(self._model, attr)


class _LinkedDocuments(_ModelDelegate):
    """Helpers for fetching linked documents with a sync or async client."""

    client: httpx.AsyncClient | httpx.Client

    def _fetch_sync(self, name: str, link: str | None) -> bytes | None:
        if not link:
            return None
        if isinstance(self.client, httpx.AsyncClient):
            raise CensusError(
                f'"{name}" has not been loaded and cannot be fetched '
                f'synchronously with an async client: first await '
                f'"a{name}" (or "aload()" on a Dataset).')
        url = link.replace('http:', 'https:')
        _logger.debug('Fetching %s: %s', name, url)
        return fetch(self.client, url).content

    async def _fetch_async(self, name: str, link: str | None) -> bytes | None:
        if not link:
            return None
        url = link.replace('http:', 'https:')
        _logger.debug('Fetching %s: %s', name, url)
        return await _fetch_bytes(url, self.client)

    def _set_sync_cache(self, name: str, value):
        """Store `value` as the cached value of the synchronous
        `cached_property` `name`, so it is not refetched.
        """
        self.__dict__[name] = value
        return value


async def _fetch_bytes(url: str, client: httpx.AsyncClient | httpx.Client) -> bytes:
    """Fetch a URL's body, dispatching to sync or async I/O based on the
    client type. When `client` is a plain httpx.Client this never
    actually suspends (and so blocks the event loop while fetching).
    """
    if isinstance(client, httpx.AsyncClient):
        return (await afetch(client, url)).content
    return fetch(cast(httpx.Client, client), url).content


# `required` values meaning the server supplies a default if omitted.
_DEFAULTED_REQUIRED = frozenset({'', 'default displayed'})


def _is_required(variable: model.Variable) -> bool:
    return variable.required not in _DEFAULTED_REQUIRED


def _filter_variables(
    variables: dict[str, model.Variable],
    predicate: Callable[[model.Variable], bool],
) -> dict[str, model.Variable]:
    return {name: v for name, v in variables.items() if predicate(v)}


def _parse_variables(content: bytes | None) -> dict[str, model.Variable]:
    if content is None:
        return {}
    return model.Variables.model_validate_json(content).variables


def _parse_examples(content: bytes | None) -> model.Examples:
    if content is None:
        return model.Examples()
    return model.Examples.model_validate_json(content)


def _parse_sorts(content: bytes | None) -> list[dict]:
    if content is None:
        return []
    return model.Sorts.model_validate_json(content).sorts


def _parse_tags(content: bytes | None) -> list[str]:
    if content is None:
        return []
    return model.Tags.model_validate_json(content).tags


class Geography(model.USCensusBaseModel):
    source: model.Geography | None = None
    levels: dict[str, list[model.GeographyLevel]]
    has_default: bool = False


_EMPTY_GEOGRAPHY = Geography(
    source=model.Geography(fips=[], default=[]),
    levels={},
    has_default=False,
)


def _parse_geography(content: bytes | None) -> Geography:
    if content is None:
        return _EMPTY_GEOGRAPHY
    geography = model.Geography.model_validate_json(content)
    levels: dict[str, list[model.GeographyLevel]] = {}
    for level in geography.fips:
        levels.setdefault(level.name, []).append(level)
    has_default = any(x.isDefault == 'true' for x in geography.default)
    return Geography(source=geography, levels=levels, has_default=has_default)


# ---------------------------------------------------------------------------
# Group
# ---------------------------------------------------------------------------

class Group(_LinkedDocuments):
    """A group of related variables on the same topic."""

    _model: model.Group

    def __init__(self, model: model.Group, client: httpx.AsyncClient | httpx.Client) -> None:
        self._model = model
        self.client = client

    @cached_property
    def variables(self) -> dict[str, model.Variable]:
        return _parse_variables(
            self._fetch_sync('variables', self._model.variables))

    @_async_cached_property
    async def avariables(self) -> dict[str, model.Variable]:
        if 'variables' in self.__dict__:
            return self.variables
        content = await self._fetch_async('variables', self._model.variables)
        return self._set_sync_cache('variables', _parse_variables(content))


# ---------------------------------------------------------------------------
# Dataset
# ---------------------------------------------------------------------------

class Dataset(_LinkedDocuments):
    """One dataset in the catalog, e.g. the 2023 ACS 5-year detailed
    tables.

    The catalog entry's fields are attributes, e.g. `title`,
    `description`, `c_vintage` (the year, or None for a time series),
    `c_dataset` (the API path, e.g. `['acs', 'acs5']`) and
    `c_isMicrodata`.  The documents it links to (`variables`, `groups`,
    `geography`, `tags`, `examples`, `sorts`) are fetched on first use.

    With an async client, the plain properties can't fetch: await their
    `a`-prefixed forms (e.g. `await dataset.avariables`) or, before
    querying, filtering or searching, `await dataset.aload()`.

    Datasets come from a `Catalog`, not from this constructor.
    """

    _model: model.Dataset

    def __init__(self, model: model.Dataset, client: httpx.AsyncClient | httpx.Client) -> None:
        self._model = model
        self.client = client

    def __repr__(self) -> str:
        return f'<{self._model.title}:{self._model.c_vintage}:{self._model.c_dataset}>'

    async def aload(self, *, tags: bool = False) -> Self:
        """Concurrently fetch the geography, variables and groups
        documents (and optionally tags) so that the synchronous
        properties, query builders and filters can be used with an
        async client.
        """
        awaitables = [self.ageography, self.avariables, self.agroups]
        if tags:
            awaitables.append(self.atags)
        await asyncio.gather(*awaitables)
        return self

    # -- geography -----------------------------------------------------

    @cached_property
    def geography(self) -> Geography:
        """Retrieve and process the geography link, if any."""
        return _parse_geography(
            self._fetch_sync('geography', self._model.c_geographyLink))

    @_async_cached_property
    async def ageography(self) -> Geography:
        """Retrieve and process the geography link, if any."""
        if 'geography' in self.__dict__:
            return self.geography
        content = await self._fetch_async('geography', self._model.c_geographyLink)
        return self._set_sync_cache('geography', _parse_geography(content))

    # -- tags ------------------------------------------------------------

    @cached_property
    def tags(self) -> list[str]:
        """Retrieve and process the tags link, if any."""
        return _parse_tags(self._fetch_sync('tags', self._model.c_tagsLink))

    @_async_cached_property
    async def atags(self) -> list[str]:
        """Retrieve and process the tags link, if any."""
        if 'tags' in self.__dict__:
            return self.tags
        content = await self._fetch_async('tags', self._model.c_tagsLink)
        return self._set_sync_cache('tags', _parse_tags(content))

    # -- examples and sorts ----------------------------------------------

    @cached_property
    def examples(self) -> model.Examples:
        """Retrieve the example query parts, if any."""
        return _parse_examples(
            self._fetch_sync('examples', self._model.c_examplesLink))

    @_async_cached_property
    async def aexamples(self) -> model.Examples:
        """Retrieve the example query parts, if any."""
        if 'examples' in self.__dict__:
            return self.examples
        content = await self._fetch_async('examples', self._model.c_examplesLink)
        return self._set_sync_cache('examples', _parse_examples(content))

    @cached_property
    def sorts(self) -> list[dict]:
        """Retrieve the sorts document's entries, if any."""
        return _parse_sorts(self._fetch_sync('sorts', self._model.c_sorts_url))

    @_async_cached_property
    async def asorts(self) -> list[dict]:
        """Retrieve the sorts document's entries, if any."""
        if 'sorts' in self.__dict__:
            return self.sorts
        content = await self._fetch_async('sorts', self._model.c_sorts_url)
        return self._set_sync_cache('sorts', _parse_sorts(content))

    # -- groups ------------------------------------------------------------

    def _parse_groups(self, content: bytes | None) -> dict[str, Group]:
        if content is None:
            return {}
        # The field name "universe" has a trailing space in the census data.
        return {
            group_dict['name']: Group(
                model.Group.model_validate(
                    {key.strip(): value for key, value in group_dict.items()}
                ),
                self.client,
            )
            for group_dict in json.loads(content)['groups']
        }

    @cached_property
    def groups(self) -> dict[str, Group]:
        """Retrieve and process the variable groups link, if any."""
        return self._parse_groups(
            self._fetch_sync('groups', self._model.c_groupsLink))

    @_async_cached_property
    async def agroups(self) -> dict[str, Group]:
        """Retrieve and process the variable groups link, if any."""
        if 'groups' in self.__dict__:
            return self.groups
        content = await self._fetch_async('groups', self._model.c_groupsLink)
        return self._set_sync_cache('groups', self._parse_groups(content))

    # -- variables -----------------------------------------------------

    @cached_property
    def variables(self) -> dict[str, model.Variable]:
        """Retrieve and process the variables link, if any."""
        return _parse_variables(
            self._fetch_sync('variables', self._model.c_variablesLink))

    @_async_cached_property
    async def avariables(self) -> dict[str, model.Variable]:
        """Retrieve and process the variables link, if any."""
        if 'variables' in self.__dict__:
            return self.variables
        content = await self._fetch_async('variables', self._model.c_variablesLink)
        return self._set_sync_cache('variables', _parse_variables(content))

    # -- derived, non-fetching properties -------------------------------

    # -- search ----------------------------------------------------------

    @cached_property
    def _group_index(self) -> search.GroupIndex:
        return search.GroupIndex(self.groups)

    @cached_property
    def _variable_index(self) -> search.VariableIndex:
        return search.VariableIndex(self.variables)

    def search_groups(
            self,
            query: str,
            *,
            match: str = 'auto',
            limit: int | None = 20,
    ) -> pd.DataFrame:
        """Rank this dataset's groups (tables) by how well their
        description (concept), name and universe match `query`.  See
        `uscensus.data.search`.

        Args:
            query: The words to search for, e.g.
                `'median household income'`, or a group's name.
            match: How to combine the words: `'all'` (every word must
                match), `'any'`, or `'auto'` (`'all'`, falling back to
                `'any'` when that finds nothing).
            limit: How many results to return; None for all.

        Returns:
            The best matches, best first, with columns group,
            description, universe and score.

        Raises:
            ValueError: `query` has no words, or `match` is invalid.
        """
        return self._group_index.search(query, match=match, limit=limit)

    def search_variables(
            self,
            query: str,
            *,
            group: str | None = None,
            match: str = 'auto',
            limit: int | None = 20,
    ) -> pd.DataFrame:
        """Rank this dataset's variables by how well their concept, label
        and group match `query`, preferring a table's totals to its
        breakdowns, and variables in the groups that best match.  This
        fetches the groups as well as the variables.  Margins of error
        and annotations are left out.  See `uscensus.data.search`.

        Args:
            query: The words to search for, e.g. `'median gross rent'`.
            group: Only variables in this group, e.g. `'B25064'`.
            match: How to combine the words: `'all'` (every word must
                match), `'any'`, or `'auto'` (`'all'`, falling back to
                `'any'` when that finds nothing).
            limit: How many results to return; None for all.

        Returns:
            The best matches, best first, with columns variable, label,
            concept, group and score.

        Raises:
            ValueError: `query` has no words, or `match` is invalid.
        """
        group_relevance = (self._group_index.relevance(query, match)
                           if self.groups else None)
        return self._variable_index.search(
            query, group=group, match=match, limit=limit,
            group_relevance=group_relevance)

    @cached_property
    def api_url(self) -> str:
        """Find the distribution link for the JSON API, if any."""
        for distribution in self._model.distribution:
            if (distribution.format == 'API' and
                    distribution.mediaType == 'application/json'):
                return distribution.accessURL.replace('http:', 'https:')
        return ''

    @cached_property
    def weight_variables(self) -> dict[str, model.Variable] | None:
        if not self._model.c_isMicrodata:
            return None
        return _filter_variables(self.variables, lambda v: bool(v.isWeight))

    @cached_property
    def required_variables(self) -> dict[str, model.Variable]:
        return _filter_variables(self.variables, _is_required)

    @_async_cached_property
    async def aweight_variables(self) -> dict[str, model.Variable] | None:
        if not self._model.c_isMicrodata:
            return None
        return _filter_variables(await self.avariables, lambda v: bool(v.isWeight))

    @_async_cached_property
    async def arequired_variables(self) -> dict[str, model.Variable]:
        return _filter_variables(await self.avariables, _is_required)


# ---------------------------------------------------------------------------
# Catalog
# ---------------------------------------------------------------------------

CAT = TypeVar('CAT', bound='Catalog')


class Catalog(_ModelDelegate):
    """The Census Data API's catalog of datasets.

    Get it with `get_catalog` (or `aget_catalog` with an async client).
    `dataset` lists its datasets; `search` ranks them by how well they
    match some words.
    """

    _model: model.Catalog

    @staticmethod
    def _catalog_url(catalog_subpath: str) -> str:
        if not catalog_subpath:
            return 'https://api.census.gov/data.json'
        return f'https://api.census.gov/data/{catalog_subpath}.json'

    @classmethod
    def get_catalog(
        cls,
        client: httpx.Client,
        *,
        catalog_subpath: str = '',
    ) -> Self:
        """Fetch the catalog of every dataset, or of some.

        Args:
            client: A client from `uscensus.util.make_client`.
            catalog_subpath: An API path to fetch only its datasets,
                e.g. `'2023/acs/acs5'` for one dataset or `'2023'` for
                one vintage's; by default the whole catalog
                (https://api.census.gov/data.json, about 1,800
                datasets).

        Returns:
            The catalog.
        """
        url = cls._catalog_url(catalog_subpath)
        _logger.debug('Fetching catalog: %s', url)
        content = fetch(client, url).content
        return cls(model=model.Catalog.model_validate_json(content), client=client)

    @classmethod
    async def aget_catalog(
        cls,
        client: httpx.AsyncClient,
        *,
        catalog_subpath: str = '',
    ) -> Self:
        """Fetch the catalog with an async client.  The arguments are as
        for `get_catalog`.
        """
        url = cls._catalog_url(catalog_subpath)
        _logger.debug('Fetching catalog: %s', url)
        content = (await afetch(client, url)).content
        return cls(model=model.Catalog.model_validate_json(content), client=client)

    def __init__(self, model: model.Catalog, client: httpx.AsyncClient | httpx.Client) -> None:
        self._model = model
        self.client = client

    @cached_property
    def dataset(self) -> list[Dataset]:
        """Return wrapped Dataset instances for each dataset in the
        catalog.
        """
        return [Dataset(dataset, self.client) for dataset in self._model.dataset]

    @cached_property
    def _dataset_index(self) -> search.DatasetIndex:
        return search.DatasetIndex(self.dataset)

    def search(
            self,
            query: str,
            *,
            vintage: int | Iterable[int] | None = None,
            latest: bool = False,
            match: str = 'auto',
            limit: int | None = 20,
    ) -> pd.DataFrame:
        """Rank the catalog's datasets by how well their title, API path
        (e.g. "acs/acs5", which also matches the program's name) and
        description match `query`.  See `uscensus.data.search`.

        Args:
            query: The words to search for, e.g. `'health insurance'`.
            vintage: Only datasets of this year or these years.
            latest: Keep only the newest vintage of each API path.
            match: How to combine the words: `'all'` (every word must
                match), `'any'`, or `'auto'` (`'all'`, falling back to
                `'any'` when that finds nothing).
            limit: How many results to return; None for all.

        Returns:
            The best matches, best first, with columns vintage, path,
            title, score (higher is better, comparable only within one
            search) and dataset (the `Dataset`).

        Raises:
            ValueError: `query` has no words, or `match` is invalid.
        """
        return self._dataset_index.search(
            query, vintage=vintage, latest=latest, match=match, limit=limit)


# ---------------------------------------------------------------------------
# One dataset
# ---------------------------------------------------------------------------

def _dataset_path(path: str, vintage: int | None) -> tuple[list[str], str]:
    """A dataset's path as in `c_dataset`, and its catalog's subpath."""
    parts = path.strip('/').split('/')
    if parts[0].isdigit():
        raise ValueError(f'Leave the year out of the path {path!r}, and give '
                         'it as vintage')
    subpath = '/'.join(parts)
    return parts, subpath if vintage is None else f'{vintage}/{subpath}'


def _unknown_dataset(path: str, vintage: int | None) -> ValueError:
    when = ('without a vintage' if vintage is None else f'for {vintage}')
    return ValueError(f'No dataset {path!r} {when}: Catalog.get_catalog lists '
                      'the datasets, and Catalog.search finds them')


def _pick_dataset(catalog: Catalog, parts: list[str], path: str,
                  vintage: int | None) -> Dataset:
    """The dataset itself, from a catalog that also lists those whose
    paths begin with its path (e.g. `acs/acs5/profile`).
    """
    for dataset in catalog.dataset:
        if dataset.c_dataset == parts:
            return dataset
    raise _unknown_dataset(path, vintage)


def get_dataset(
        client: httpx.Client,
        path: str,
        vintage: int | None = None,
) -> Dataset:
    """Return one dataset, by its path and year.

    Args:
        client: A client from `uscensus.util.make_client`.
        path: The dataset's path in the Census Data API, without the
            year, e.g. `'acs/acs5'`, `'acs/acs5/profile'` or `'dec/pl'`.
        vintage: Its year; none for time series, e.g.
            `'timeseries/healthins/sahie'`.

    Returns:
        The dataset.

    Raises:
        ValueError: There is no such dataset for the year, or `path`
            begins with a year.

    Example:
        ```python
        acs = get_dataset(client, 'acs/acs5', 2023)
        rent = (QueryBuilder(acs)
                .set_fields('NAME', 'B25064_001E')
                .set_geo_for('state', '*')
                .query())
        ```
    """
    parts, subpath = _dataset_path(path, vintage)
    try:
        catalog = Catalog.get_catalog(client, catalog_subpath=subpath)
    except CensusHTTPError as e:
        if e.status_code == 404:
            raise _unknown_dataset(path, vintage) from e
        raise
    return _pick_dataset(catalog, parts, path, vintage)


async def aget_dataset(
        client: httpx.AsyncClient,
        path: str,
        vintage: int | None = None,
) -> Dataset:
    """See `get_dataset`.  The dataset's metadata is loaded (as by
    `await dataset.aload()`), ready for query builders and filters.
    """
    parts, subpath = _dataset_path(path, vintage)
    try:
        catalog = await Catalog.aget_catalog(client, catalog_subpath=subpath)
    except CensusHTTPError as e:
        if e.status_code == 404:
            raise _unknown_dataset(path, vintage) from e
        raise
    return await _pick_dataset(catalog, parts, path, vintage).aload()
