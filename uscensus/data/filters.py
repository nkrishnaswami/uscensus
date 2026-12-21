"""Helpers to filter a list of datasets in some convenient ways."""
from __future__ import annotations

import re
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Callable, Generator, Iterable

    from uscensus.data.wrappers import Dataset


def _skip_none(fn: Callable[[str], bool]) -> Callable[[str | None], bool]:
    """Treat missing (None) metadata fields as non-matching."""
    return lambda d: d is not None and fn(d)


def _make_filter_fn(
        filter_spec: Callable[[str], bool] | re.Pattern | str,
) -> Callable[[str | None], bool]:
    if isinstance(filter_spec, str):
        return _skip_none(lambda d: filter_spec in d)
    if isinstance(filter_spec, re.Pattern):
        return _skip_none(lambda d: filter_spec.search(d) is not None)
    return _skip_none(filter_spec)


def _make_filter_eq_fn(
        filter_spec: Callable[[str], bool] | re.Pattern | str,
) -> Callable[[str | None], bool]:
    if isinstance(filter_spec, str):
        return _skip_none(lambda d: d == filter_spec)
    if isinstance(filter_spec, re.Pattern):
        return _skip_none(lambda d: filter_spec.fullmatch(d) is not None)
    return _skip_none(filter_spec)


def filter_datasets(
        datasets: Iterable[Dataset],
        *,
        vintage: int | Iterable[int] | None = None,
        title: Callable[[str], bool] | re.Pattern | str = '',
        description: Callable[[str], bool] | re.Pattern | str = '',
        variable: Callable[[str], bool] | re.Pattern | str = '',
        group: Callable[[str], bool] | re.Pattern | str = '',
        tag: Callable[[str], bool] | re.Pattern | str = '',
        geography: Callable[[str], bool] | re.Pattern | str = '',
) -> list[Dataset]:
    """Select the datasets matching every given criterion exactly.

    For ranked, fuzzier matching use `Catalog.search`.  Each criterion
    other than `vintage` may be a string, which matches as a substring
    (`geography`: the whole level name); a compiled regex, which is
    searched for (`geography`: must match fully); or a callable taking
    each candidate string and returning whether it matches.

    The `vintage`, `title` and `description` filters only use the
    catalog and are applied first.  The `variable`, `group`, `tag` and
    `geography` filters fetch a document per remaining dataset (cached,
    but over a thousand requests for the whole catalog), so narrow the
    list with the cheap filters first.  With an async client,
    `await dataset.aload(tags=True)` on the remaining datasets before
    using the fetching filters.

    Args:
        datasets: The datasets to filter, e.g. `catalog.dataset`.
        vintage: The year, or years, to keep.
        title: Matched against the title.
        description: Matched against the description.
        variable: Matched against each variable's name and label.
        group: Matched against each group's name, description and
            universe.
        tag: Matched against each tag.
        geography: Matched against each geography level's name, e.g.
            `'tract'`.

    Returns:
        The matching datasets, in their original order.
    """
    if vintage is not None:
        datasets = list(filter_datasets_vintages(
            datasets, [vintage] if isinstance(vintage, int) else vintage))
    if title:
        datasets = list(filter_datasets_title(
            datasets, title))
    if description:
        datasets = list(filter_datasets_description(
            datasets, description))
    if variable:
        datasets = list(filter_datasets_variables(
            datasets, variable))
    if group:
        datasets = list(filter_datasets_groups(
            datasets, group))
    if tag:
        datasets = list(filter_datasets_tags(
            datasets, tag))
    if geography:
        datasets = list(filter_datasets_geography(
            datasets, geography))
    return list(datasets)


def filter_datasets_vintages(
        datasets: Iterable[Dataset],
        vintages: Iterable[int],
) -> Generator[Dataset, None, None]:
    vintages = set(vintages)
    for dataset in datasets:
        if dataset.c_vintage in vintages:
            yield dataset


def filter_datasets_title(
        datasets: Iterable[Dataset],
        filter_: Callable[[str], bool] | re.Pattern | str,
) -> Generator[Dataset, None, None]:
    filter_fn = _make_filter_fn(filter_)
    for dataset in datasets:
        if filter_fn(dataset.title):
            yield dataset


def filter_datasets_description(
        datasets: Iterable[Dataset],
        filter_: Callable[[str], bool] | re.Pattern | str,
) -> Generator[Dataset, None, None]:
    filter_fn = _make_filter_fn(filter_)
    for dataset in datasets:
        if filter_fn(dataset.description):
            yield dataset


def filter_datasets_variables(
        datasets: Iterable[Dataset],
        filter_: Callable[[str], bool] | re.Pattern | str,
) -> Generator[Dataset, None, None]:
    filter_fn = _make_filter_fn(filter_)
    for dataset in datasets:
        for variable_name, variable in dataset.variables.items():
            if filter_fn(variable_name) or filter_fn(variable.label):
                yield dataset
                break


def filter_datasets_groups(
        datasets: Iterable[Dataset],
        filter_: Callable[[str], bool] | re.Pattern | str,
) -> Generator[Dataset, None, None]:
    filter_fn = _make_filter_fn(filter_)
    for dataset in datasets:
        for group_name, group in dataset.groups.items():
            if (filter_fn(group_name) or filter_fn(group.description) or
                    filter_fn(group.universe)):
                yield dataset
                break


def filter_datasets_tags(
        datasets: Iterable[Dataset],
        filter_: Callable[[str], bool] | re.Pattern | str,
) -> Generator[Dataset, None, None]:
    filter_fn = _make_filter_fn(filter_)
    for dataset in datasets:
        for tag in dataset.tags:
            if filter_fn(tag):
                yield dataset
                break


def filter_datasets_geography(
        datasets: Iterable[Dataset],
        filter_: Callable[[str], bool] | re.Pattern | str) -> Generator[Dataset, None, None]:
    filter_fn = _make_filter_eq_fn(filter_)
    for dataset in datasets:
        for level in dataset.geography.levels:
            if filter_fn(level):
                yield dataset
                break
