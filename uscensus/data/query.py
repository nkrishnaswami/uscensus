"""Build and run Census Data API queries.

`QueryBuilder` queries aggregate data (e.g. ACS tables) and microdata
records; `TabulationQueryBuilder` has the API tabulate microdata.  Both
check the query against the dataset's metadata before sending it, and
return a pandas DataFrame.
"""
import asyncio
import copy
import json
import logging
import re
from abc import ABC, abstractmethod
from collections.abc import Iterable
from typing import TYPE_CHECKING, Any, Self, cast

import httpx
import pandas as pd

from uscensus.data.microdata import (
    RECORD_KEYS,
    join_records,
    read_records,
    record_fields,
    replicate_names,
    tabulate_with_moe,
)
from uscensus.data.model import (
    GeographyLevel,
    USCensusBaseModel,
    Variable,
    VariableValues,
)
from uscensus.data.specialvalues import CONTROLLED_MOE, special_values
from uscensus.geo.containment import (
    AIANNH_RESERVATION,
    AIANNH_TRUST_LAND,
    LEVEL_ALIASES,
    _data_requests,
    _join_data,
    _query_parts,
    _Request,
    acontained_within,
    contained_within,
)
from uscensus.geo.maps import awith_geometry, with_geometry
from uscensus.geo.tigerweb import _state_code
from uscensus.util.errors import CensusError
from uscensus.util.webcache import afetch, fetch

if TYPE_CHECKING:
    from uscensus.data.wrappers import Dataset

_logger = logging.getLogger(__name__)


class NoMatchingGeoLevelError(ExceptionGroup, ValueError, CensusError):
    """No geography level matches the requested "for" and "in"
    geographies.  The `exceptions` attribute holds the reason each
    candidate level was rejected.

    This is an `ExceptionGroup`, a `ValueError` (so it can be caught
    along with the builders' other validation errors) and a
    `uscensus.util.CensusError`.
    """


def _base_field(field_name: str) -> str:
    """Map an annotation, margin of error or special-tabulation field
    name to the estimate variable that describes it.
    """
    if not field_name:
        raise ValueError('Empty field name')
    field_name = field_name.removesuffix('A')
    if field_name.endswith('M'):
        field_name = field_name[:-1] + 'E'
    if match := re.fullmatch(r'(.*?)_\d{4}to(\d{4})_(\d+)SS', field_name):
        table, year, variable = match.groups()
        field_name = f'{table}_{year}_{variable}E'
    return field_name


# Fields the API accepts on geography-based aggregate datasets even
# though their variables documents may not list them (e.g. NAME is
# absent from the 2019 ACS 1-year variables.json).  Microdata and
# timeseries endpoints reject them unless listed.
_IMPLICIT_VARIABLES = {
    'NAME': Variable(label='Geographic Area Name', predicateType='string'),
}

# The maximum number of variables in a "get" parameter.  A group(...)
# does not count toward it.
MAX_GET_VARIABLES = 50



# The ACS vintage whose geography columns have only the last letter ('R'
# or 'T') of the codes of reservations and trust land, which are then
# the same for every area; only GEO_ID has the whole code.
_TRUNCATED_CODES_VINTAGE = 2019

# Variables describing the geography clauses rather than data.
_GEOGRAPHY_VARIABLES = frozenset({'for', 'in', 'ucgid'})


def _has_implicit_variables(dataset: 'Dataset') -> bool:
    return not dataset.c_isMicrodata and not dataset.c_isTimeseries


def _lookup_variable(dataset: 'Dataset', field: str) -> tuple[str, Variable] | None:
    """Find the variable describing `field`, preferring an exact match
    over the estimate variable from `_base_field`.

    Returns the name of the matched variable and its definition.
    """
    variables = dataset.variables
    if variable := variables.get(field):
        return field, variable
    base_field = _base_field(field)
    if variable := variables.get(base_field):
        return base_field, variable
    if field in _IMPLICIT_VARIABLES and _has_implicit_variables(dataset):
        return field, _IMPLICIT_VARIABLES[field]
    return None


def _with_annotations(dataset: 'Dataset', fields: Iterable[str]) -> list[str]:
    """Add the annotation field (e.g. B19013_001EA) after each estimate
    or margin of error field that has one, per the estimate variable's
    `attributes`.  Fields already requested are not repeated.
    """
    fields = list(fields)
    seen = set(fields)
    ret = []
    for field in fields:
        ret.append(field)
        found = _lookup_variable(dataset, field)
        if not found:
            continue
        annotation = f'{field}A'
        if (annotation not in seen and
                annotation in found[1].attributes.split(',')):
            ret.append(annotation)
            seen.add(annotation)
    return ret


_DATE_TOKEN = r'\d{4}(?:-(?:Q[1-4]|\d{2}(?:-\d{2})?))?'


def _check_datetime_value(field: str, variable: Variable, value: object) -> None:
    """Check a value for a datetime predicate such as "time" against
    the forms the API accepts: "2023", "2023-01", "2023-Q1", "from X",
    "to X" and "from X to Y", and the variable's month/quarter support.
    """
    if not isinstance(value, (str, int)) or isinstance(value, bool):
        raise TypeError(
            f'Predicate "{field}" requires date/time strings: "{value!r}"')
    text = str(value)
    match = re.fullmatch(r'from (\S+)(?: to (\S+))?|to (\S+)|(\S+)', text)
    tokens = [token for token in (match.groups() if match else ()) if token]
    if not tokens or not all(re.fullmatch(_DATE_TOKEN, t) for t in tokens):
        raise ValueError(
            f'Unsupported date/time for "{field}": "{text}" (expected e.g. '
            '"2023", "2023-01", "from 2022 to 2023", "from 2023-01" '
            'or "to 2023-06")')
    flags = variable.datetime
    if not flags:
        return
    for token in tokens:
        if '-Q' in token and not flags.quarter:
            raise ValueError(f'"{field}" does not support quarters: "{text}"')
        if re.fullmatch(r'\d{4}-\d{2}(?:-\d{2})?', token) and not flags.month:
            raise ValueError(f'"{field}" does not support months: "{text}"')


PredicateScalarValue = int | float | str | tuple[int, int]


def _format_predicate_value(value: PredicateScalarValue) -> str:
    if isinstance(value, tuple):
        return f'{value[0]}:{value[1]}'
    return str(value)


def _format_predicate_values(values: list[PredicateScalarValue]) -> str:
    return ','.join(_format_predicate_value(value) for value in values)


def _is_numeric(value: object, numeric_type: type[int | float]) -> bool:
    if isinstance(value, tuple):
        return (len(value) == 2 and
                all(_is_numeric(v, numeric_type) for v in value))
    if isinstance(value, bool):
        return False
    if numeric_type is int and isinstance(value, float):
        return value.is_integer()
    if isinstance(value, (int, float, str)):
        try:
            numeric_type(value)
        except ValueError:
            return False
        return True
    return False


def _all_numeric(values: Iterable[PredicateScalarValue],
                 numeric_type: type[int | float]) -> bool:
    for value in values:
        if not _is_numeric(value, numeric_type):
            _logger.debug('unable to convert %r to %s',
                          value, numeric_type.__name__)
            return False
    return True


def _all_string(values: Iterable[PredicateScalarValue]) -> bool:
    return all(type(value) in [str, int, float] for value in values)


def _geography_codes(level: str, values: Iterable[str]) -> list[str]:
    """The codes to send for geographies.  The API answers a query for a
    state it does not know with no data, so replace postal abbreviations
    with FIPS codes, and refuse other words.
    """
    if level != 'state':
        return list(values)
    return [_state_code(value) if value[:1].isalpha() else value
            for value in values]


class QueryBuilderBase(ABC):
    """What `QueryBuilder` and `TabulationQueryBuilder` share: the
    geography, predicates and running the query.
    """

    def __init__(self, dataset: 'Dataset') -> None:
        if not dataset.api_url:
            raise ValueError('No API URL found')
        self.dataset = dataset
        self.geo_for_level: str = ''
        self.geo_for_values: list[str] = []
        self.geo_in: dict[str, list[str]] = {}
        self.predicates: dict[str, list[PredicateScalarValue]] = {}

    @abstractmethod
    def _param_sets(self) -> list[dict[str, str]]:
        """The query parameters for each request needed by the query."""

    @abstractmethod
    def _make_dataframe(self, data: list) -> pd.DataFrame:
        """Convert the API JSON response into a DataFrame."""

    def _empty_dataframe(self, params: dict[str, str]) -> pd.DataFrame:
        """The result when the API finds no data matching `params`."""
        return pd.DataFrame()

    async def _aprepare(self) -> None:
        """Load (with an async client) any further metadata needed to
        build the query.
        """

    @abstractmethod
    def _combine(self, frames: list[pd.DataFrame]) -> pd.DataFrame:
        """Combine the results of the requests from `_param_sets`."""

    def _response_dataframe(self, resp: httpx.Response,
                            params: dict[str, str]) -> pd.DataFrame:
        # The API responds "204 No Content" when nothing matches.
        if resp.status_code == 204 or not resp.content.strip():
            return self._empty_dataframe(params)
        return self._make_dataframe(resp.json())

    def set_geo_for(self, geo_for: str, *values: str) -> Self:
        """Set the geographies to get data for: the API's `for` clause.

        Some levels must be qualified by enclosing geographies with
        `add_geo_in` (e.g. counties within a state); the dataset's
        `geography.levels` lists each level's `requires` and the ones
        accepting a wildcard.  The combination is checked when the
        query is run.

        Args:
            geo_for: A geography level the dataset offers, e.g.
                `'state'`, `'county'` or `'tract'` (or `'zcta'`, for
                `'zip code tabulation area'`).
            *values: Codes of the geographies, usually FIPS codes (e.g.
                `'36'` for New York State), or `'*'` for all of them.
                States may also be postal abbreviations (`'NY'`).

        Returns:
            The builder, for chaining.

        Raises:
            ValueError: The dataset doesn't offer the level, no values
                were given, `'*'` was given with other values, or a
                state is not a code or postal abbreviation.
        """
        geo_for = LEVEL_ALIASES.get(geo_for, geo_for)
        geo_level = self.dataset.geography.levels.get(geo_for)
        if not geo_level:
            raise ValueError(f'Invalid "for" geography "{geo_for}"')
        if not values:
            raise ValueError(
                f'No values given for "for" geography "{geo_for}"; '
                'use "*" for all')
        if '*' in values and len(values) > 1:
            raise ValueError(
                'Cannot specify wildcard "for" geography with other values')

        self.geo_for_level = geo_for
        self.geo_for_values = _geography_codes(geo_for, values)
        return self

    def add_geo_in(self, geo_in: str, *values: str) -> Self:
        """Add enclosing geographies for the `for` geography: the API's
        `in` clause.

        For example, counties in New York State are
        `.set_geo_for('county', '*').add_geo_in('state', '36')`.  Call
        it once per enclosing level.

        Args:
            geo_in: An enclosing geography level, e.g. `'state'`.
            *values: Codes of the geographies, or `'*'` where the level
                accepts a wildcard.  States may also be postal
                abbreviations.

        Returns:
            The builder, for chaining.

        Raises:
            ValueError: No values were given, `'*'` was given with
                other values, or a state is not a code or postal
                abbreviation.
        """
        if not values:
            raise ValueError(
                f'No values given for "in" geography "{geo_in}"; '
                'use "*" for all')
        if '*' in values and len(values) > 1:
            raise ValueError(
                'Cannot specify wildcard "in" predicate with other values')
        self.geo_in[geo_in] = _geography_codes(geo_in, values)
        return self

    def add_predicate(self,
                      field: str,
                      *values: str | float | tuple[int, int]) -> Self:
        """Set a desired predicate to qualify the query.

        The values may be scalar to set discrete predicate values or,
        for a numerical typed variable, a 2-tuple to set a range.

        NOTE: "for" and "in" predicates should be set using the special-purpose
        `set_geo_for` and `add_geo_in` methods.

        In the ACS and decennial census, the predicate `GEOCOMP` gets
        part of each nation, region, division or state: `'01'` for its
        urban part and `'43'` for its rural part, for example.

        Example:
            Median home value in rural Alabama:

            ```python
            (QueryBuilder(acs)
             .set_fields('NAME', 'B25077_001E', 'B25077_001M')
             .set_geo_for('state', '01')
             .add_predicate('GEOCOMP', '43')
             .query())
            ```
        """
        if field == 'for' or field == 'in':
            raise ValueError(
                'Set "for" and "in" using set_geo_for and add_geo_in.')
        found = _lookup_variable(self.dataset, field)
        _logger.debug('Predicate %s values: %s', field, values)
        if not found:
            raise ValueError(f'Unknown predicate "{field}"')
        _, variable = found
        if variable.predicateType == 'int' and not _all_numeric(values, int):
            raise TypeError(
                f'Predicate "{field}" requires int values: "{values}"')
        if variable.predicateType == 'float' and not _all_numeric(
                values, float):
            raise TypeError(
                f'Predicate "{field}" requires float values: "{values}"')
        if variable.predicateType == 'string' and not _all_string(values):
            raise TypeError(
                f'Predicate "{field}" requires str values: "{values}"')
        if variable.predicateType == 'ucgid' and not _all_string(values):
            raise TypeError(
                f'Predicate "{field}" requires UCGID values: "{values}"')
        if variable.predicateType == 'datetime':
            for value in values:
                _check_datetime_value(field, variable, value)

        self.predicates[field] = list(values)
        return self

    def set_ucgid(self, *values: str) -> Self:
        """Select geographies by Uniform Census Geography Identifier
        (e.g. "0400000US36" for New York State) instead of "for"/"in".
        """
        return self.add_predicate('ucgid', *values)

    def _validate_geo(self) -> None:
        """Ensure that all required geographic information has been
        set and is consistent.

        """
        # Is geography given by UCGID?  The API ignores "for" when a
        # ucgid predicate is present, so don't allow both.
        if 'ucgid' in self.predicates:
            if self.geo_for_level or self.geo_in:
                raise ValueError(
                    'Cannot combine a ucgid predicate with "for"/"in" '
                    'geographies (the API ignores "for" given ucgid)')
            return
        # Is `for` using a default?
        if not self.geo_for_level:
            if not self.dataset.geography.has_default:
                raise ValueError('Geography is required')
            if self.geo_in:
                raise ValueError('"in" geography given without "for" geography')
            return

        geo_level = self._determine_geo_level()

        # Check invariants for values for `in` constraints that don't
        # depend on order.
        for level_id, values in self.geo_in.items():
            if '*' in values and level_id not in geo_level.wildcard:
                raise ValueError(
                    f'Unexpected wildcard in "in" geography "{level_id}"')
            if len(values) > 1 and self.geo_for_values != ['*']:
                raise ValueError(
                    'Multiple "in" geographies with non-wildcard "for"')

        # Validate that multi-valued `in` items don't violate
        # constraints implied by geo level ordering. Note that we
        # can't determine this until both `in` and `for` are set.
        if len(geo_level.requires) > 1:
            # Get the in constraints in required geo order
            ordered_values = [self.geo_in[level_id]
                              for level_id in geo_level.requires
                              if level_id in self.geo_in]
            for idx, cur_level_values in enumerate(ordered_values):
                following_level_values = ordered_values[idx+1:]
                if following_level_values:
                    if (len(cur_level_values) > 1 and
                        not all(x == ['*'] for x in following_level_values)):
                        raise ValueError(
                            'Cannot specify non-wildcard "in" constraint '
                            'below multi-valued level')
                    if ('*' in cur_level_values and
                        not all(x == ['*'] for x in following_level_values)):
                        raise ValueError(
                            'Cannot specify non-wildcard "in" constraint below '
                            'level with wildcard')

    def _determine_geo_level(self) -> GeographyLevel:
        """Find the descriptor for this `for` geography whose `in`
        requirements match the `in` geographies given.
        """
        errors: list[Exception] = []
        # set_geo_for only accepts levels the dataset offers.
        for geo_level in self.dataset.geography.levels[self.geo_for_level]:
            try:
                self._validate_geo_level(geo_level)
                return geo_level
            except ValueError as e:
                errors.append(e)
        raise NoMatchingGeoLevelError('No matching geo level', errors)

    def _validate_geo_level(self, geo_level: GeographyLevel) -> None:
        # Are there `in` geographies this level doesn't accept?
        for level_id in self.geo_in:
            if level_id not in geo_level.requires:
                raise ValueError(
                    f'Unexpected "in" geography "{level_id}" for '
                    f'level {geo_level}')
        # Does it have any required `in` geographies?
        for level_id in geo_level.requires:
            # Are they missing?
            if level_id not in self.geo_in:
                # Are they optional when `for` is a wildcard?
                if ('*' in self.geo_for_values and
                    geo_level.optionalWithWCFor == level_id):
                    continue
                raise ValueError(
                    f'Missing required "in" geography "{level_id}" for '
                    f'level {geo_level}')

    def _make_common_params(self) -> dict[str, str]:
        """Assemble the QueryBuilderBase contents into request query
        parameters.

        """
        self._validate_geo()
        params = {}
        if self.geo_for_level:
            params['for'] = (
                f'{self.geo_for_level}:{",".join(self.geo_for_values)}')
        if self.geo_in:
            params['in'] = ' '.join((f'{level}:{",".join(values)}'
                                     for level, values in self.geo_in.items()))
        for predicate, value in self.predicates.items():
            params[predicate] = _format_predicate_values(value)
        return params

    def _check_required_variables(self, *requested: Iterable[str]) -> None:
        """Ensure the dataset's required variables are predicates or in
        one of the `requested` collections.

        The geography pseudo-variables are set with `set_geo_for`,
        `add_geo_in` and `set_ucgid` instead: a required "for" (as in
        e.g. 1986 County Business Patterns) means a geography must be
        given rather than defaulted.
        """
        required = set(self.dataset.required_variables or {})
        missing = required - _GEOGRAPHY_VARIABLES - set(self.predicates)
        for names in requested:
            missing -= set(names)
        if ('for' in required and not self.geo_for_level and
                'ucgid' not in self.predicates):
            missing.add('for (use set_geo_for or set_ucgid)')
        if missing:
            raise ValueError(
                f'Request missing required variables: {sorted(missing)}')

    def _prepare_fetch_args(self) -> list[dict]:
        """The `fetch` arguments for each request needed by the query."""
        return [{
            'url': self.dataset.api_url,
            'client':  self.dataset.client,
            'params': params,
        } for params in self._param_sets()]

    def query(self) -> pd.DataFrame:
        """Run the query with the dataset's (sync) client.

        Returns:
            For `QueryBuilder`, one row per geography (or microdata
            record), with the requested fields followed by the predicate
            and geography columns; numeric fields are converted to
            numbers, and a query that matches nothing gives an empty
            DataFrame with those columns.  For `TabulationQueryBuilder`,
            the tabulation, indexed by the row variables, with a column
            for each combination of the column variables' values.
            Either way, the geography code columns are listed, outermost
            first, in `df.attrs['geography']`, for
            `uscensus.geo.geoid`; `df.attrs['level']` is the `for`
            level, and `df.attrs['dataset']` (e.g. `'acs/acs5'`) and
            `df.attrs['vintage']` name the data, for
            `uscensus.geo.harmonize`.

            pandas keeps `attrs` through most operations, but not in
            files such as CSV, nor when merging or concatenating results
            whose `attrs` differ (e.g. two years' results).  It also
            doesn't update them: counties summed to states still say
            `'county'`.  In those cases, pass the level, vintage or
            columns to functions that use them.  To stack several years,
            add a column first, e.g. `df.assign(year=2020)`.

        Raises:
            ValueError: The query is incomplete or invalid for the
                dataset, e.g. no fields, a missing required variable,
                or geographies no level accepts
                (`NoMatchingGeoLevelError`).
            uscensus.util.CensusHTTPError: The API rejected the query; the
                message includes its explanation.
        """
        return self._with_geography(self._combine([
            self._response_dataframe(fetch(**args), args['params'])
            for args in self._prepare_fetch_args()]))

    async def aquery(self) -> pd.DataFrame:
        """Run the query with the dataset's async client.

        Load the dataset's metadata with `await dataset.aload()` before
        building the query.  The result and errors are as for `query`.
        """
        await self._aprepare()
        args_list = self._prepare_fetch_args()
        responses = await asyncio.gather(
            *(afetch(**args) for args in args_list))
        return self._with_geography(self._combine([
            self._response_dataframe(resp, args['params'])
            for resp, args in zip(responses, args_list, strict=True)]))

    def _with_geography(self, df: pd.DataFrame) -> pd.DataFrame:
        """Record the geography code columns (e.g. state, county,
        tract), in order, in `df.attrs['geography']`, for
        `uscensus.geo.geoid`, and the level, dataset and vintage, for
        `uscensus.geo.harmonize`.
        """
        names = set(self.dataset.geography.levels)
        for levels in self.dataset.geography.levels.values():
            for level in levels:
                names.update(level.requires)
        # Tabulations have them in the index.
        df.attrs['geography'] = [name for name in [*df.index.names, *df.columns]
                                 if name in names]
        df.attrs['level'] = self.geo_for_level or None
        df.attrs['dataset'] = '/'.join(self.dataset.c_dataset)
        df.attrs['vintage'] = self.dataset.c_vintage
        return df


class _Within:
    """The arguments of `QueryBuilder.set_geo_within`."""

    def __init__(self, level: str, within: str, geoids: tuple[str, ...],
                 min_share: float, vintage: int | str) -> None:
        self.level = level
        self.within = within
        self.geoids = geoids
        self.min_share = min_share
        self.vintage = vintage


class QueryBuilder(QueryBuilderBase):
    """A Census Data API query for fields (variables) or a group
    (table), for some geographies.

    See the
    [Census Data API User Guide](https://www.census.gov/content/dam/Census/data/developers/api-user-guide/api-guide.pdf)
    for the query language.

    Args:
        dataset: The dataset to query.  With an async client, load its
            metadata with `await dataset.aload()` first.
        special_values_as_na: Replace the dataset's special values (see
            `uscensus.data.specialvalues`; e.g. ACS -666666666,
            "estimate could not be computed") with NaN in numeric
            columns, so they can't distort arithmetic.  The reason for
            each value is kept in the field's annotation column (e.g.
            B19013_001EA is "-" where B19013_001E was -666666666);
            request those with `set_fields(..., annotations=True)`.
            An ACS margin of error of -555555555 (annotation "*****")
            becomes 0 instead: it marks an estimate controlled to an
            independent population or housing estimate, whose margin
            of error may be treated as zero, so it can be used in the
            calculations of `uscensus.data.moe`.  Without this option,
            every special value, that one included, stays as returned.

    Raises:
        ValueError: The dataset has no JSON API URL.

    Example:
        ```python
        rent = (QueryBuilder(acs)
                .set_fields('NAME', 'B25064_001E')
                .set_geo_for('county', '*')
                .add_geo_in('state', '36')
                .query())
        ```
    """

    def __init__(self, dataset: 'Dataset', *,
                 special_values_as_na: bool = True) -> None:
        super().__init__(dataset)
        self.fields: list[str] = []
        self.group: str | None = None
        self.descriptive = False
        self.special_values_as_na = special_values_as_na
        self.within: _Within | None = None
        # with_geometry's arguments, if it was called.
        self.geometry: dict[str, Any] | None = None

    def set_fields(self, *fields: str, annotations: bool = False) -> Self:
        """Set the data fields (variables) to request from the API.

        With `annotations`, also request the annotation field of each
        estimate (`...E`) or margin of error (`...M`) field that has
        one.  Annotations explain special values (e.g. "-" for an
        estimate that could not be computed) and qualify others (e.g.
        "250,000+" for a top-coded median).

        The API allows at most `MAX_GET_VARIABLES` per request; longer
        lists for aggregate datasets are split across several requests
        whose results are joined on their geography and predicate
        columns.
        """
        if duplicates := sorted({f for f in fields if fields.count(f) > 1}):
            # The API would return duplicate columns.
            raise ValueError(f'Fields requested more than once: {duplicates}')
        suggestedWeights = set()
        requestedWeights = set()
        for field in fields:
            found = _lookup_variable(self.dataset, field)
            if not found:
                raise ValueError(f'Unknown field "{field}"')
            name, variable = found
            if variable.predicateOnly:
                raise ValueError(f'Field "{field}" is predicate-only')
            if self.dataset.c_isMicrodata:
                if variable.isWeight:
                    requestedWeights.add(name)
                elif variable.suggestedWeight:
                    suggestedWeights.add(variable.suggestedWeight)
        if suggestedWeights - requestedWeights:
            raise ValueError(
                'Suggested weights not requested for microdata endpoint')
        if annotations:
            fields = tuple(_with_annotations(self.dataset, fields))
        if len(fields) > MAX_GET_VARIABLES and self.dataset.c_isMicrodata:
            raise ValueError(
                f'At most {MAX_GET_VARIABLES} fields may be requested from '
                'a microdata endpoint: its rows cannot be matched across '
                'requests')

        self.fields = list(fields)
        return self

    def set_group(self, group: str) -> Self:
        """Set the data group (table) to request from the API.

        Fields set with `set_fields` must not also be in the group
        (which includes NAME and GEO_ID); this is checked when the
        query is run.
        """
        if group not in self.dataset.groups:
            raise ValueError(f'Unknown group {group}')

        self.group = group
        return self

    def set_descriptive(self, descriptive: bool = True) -> Self:
        """Ask the API for each column's label too.  The labels are
        returned in the result DataFrame's `attrs['labels']`, a dict
        from column name to label.
        """
        self.descriptive = descriptive
        return self

    def set_geo_within(self,
                       level: str,
                       within: str,
                       *geoids: str,
                       min_share: float = 0.5,
                       vintage: int | str | None = None,
                       ) -> Self:
        """Get data for the geographies of a level inside others, by
        area, e.g. the tracts in a city, which don't nest in it.

        Instead of `set_geo_for` and `add_geo_in`: when the query is
        run, `uscensus.geo.contained_within` finds the geographies from
        TIGERweb boundaries, and the data is queried for them.  The
        result has its usual columns plus `WITHIN` (the containing
        geography's GEOID) and `SHARE` (the share of the geography's
        area inside it); a geography inside more than one containing
        geography (with a low `min_share`) has a row for each.

        Args:
            level: The geographies to get data for, e.g. `'tract'` (or
                `'zcta'`, for `'zip code tabulation area'`).
            within: The level of the containing geographies, e.g.
                `'place'`.
            *geoids: The containing geographies' GEOIDs, e.g.
                `'4459000'` (Providence, RI).
            min_share: As for `uscensus.geo.contained_within`.
            vintage: Whose boundaries (as for `uscensus.geo.list_layers`);
                by default the dataset's vintage.

        Returns:
            The builder, for chaining.

        Raises:
            ValueError: The dataset doesn't offer `level`, or the
                arguments are invalid for `contained_within`.

        Example:
            ```python
            tracts = (QueryBuilder(acs)
                      .set_fields('B01003_001E')
                      .set_geo_within('tract', 'place', '4459000')
                      .query())
            ```
        """
        # Check the arguments now rather than when the query is run.
        request = _Request(level, within, geoids, min_share)
        if request.level not in self.dataset.geography.levels:
            raise ValueError(
                f'Invalid geography "{request.level}" for this dataset')
        if vintage is None:
            vintage = self.dataset.c_vintage
            if vintage is None:
                raise ValueError('The dataset has no vintage; pass vintage')
        self.within = _Within(request.level, request.within, geoids,
                              min_share, vintage)
        return self

    def _within_builders(self, inside: pd.DataFrame) -> list[Self]:
        """A copy of the builder for each request `set_geo_within`'s
        geographies need.
        """
        if self.geo_for_level or self.geo_in or 'ucgid' in self.predicates:
            raise ValueError('set_geo_within replaces set_geo_for, '
                             'add_geo_in and set_ucgid; use one or the other')
        assert self.within is not None
        builders = []
        for geo_in, codes in _data_requests(inside, self.within.level,
                                            self._within_parts()):
            builder = copy.copy(self)
            builder.within = None
            builder.geometry = None
            builder.geo_in = {}
            builder.set_geo_for(self.within.level, *codes)
            for name, codes in geo_in.items():
                builder.add_geo_in(name, *codes)
            builders.append(builder)
        return builders

    def _within_parts(self) -> tuple[tuple[str, int], ...]:
        """The parts of the GEOIDs of `set_geo_within`'s level."""
        assert self.within is not None
        level = self.within.level
        return _query_parts(
            level, self.dataset.geography.levels[level][0].requires)

    def _within_result(self, inside: pd.DataFrame,
                       frames: list[pd.DataFrame]) -> pd.DataFrame:
        assert self.within is not None
        if frames:
            data = pd.concat(frames, ignore_index=True)
            data.attrs = dict(frames[0].attrs)
        else:
            # Nothing inside: an empty result with the usual columns.
            builder = copy.copy(self)
            builder.within = None
            builder.geo_in = {
                name: [] for name, _ in self._within_parts()[:-1]}
            builder.geo_for_level = self.within.level
            data = builder._with_geography(builder._empty_dataframe(
                {'get': ','.join(self.fields)}))
        return _join_data(data, inside, self._within_parts())

    def with_geometry(self, simplify: float | None = None) -> Self:
        """Return each row's boundary too, as a GeoDataFrame.

        When the query is run, `uscensus.geo.with_geometry` attaches the
        boundaries from TIGERweb, for the dataset's vintage.

        Args:
            simplify: As for `uscensus.geo.with_geometry`.

        Returns:
            The builder, for chaining.

        Example:
            ```python
            counties = (QueryBuilder(acs)
                        .set_fields('B25064_001E')
                        .set_geo_for('county', '*')
                        .with_geometry()
                        .query())
            counties.plot(column='B25064_001E')
            ```
        """
        self.geometry = {'simplify': simplify}
        return self

    def query(self) -> pd.DataFrame:
        if self.within is None:
            df = super().query()
        else:
            inside = contained_within(
                cast('httpx.Client', self.dataset.client), self.within.level,
                self.within.within, *self.within.geoids,
                vintage=self.within.vintage, min_share=self.within.min_share,
                dataset='/'.join(self.dataset.c_dataset))
            df = self._within_result(
                inside, [b.query() for b in self._within_builders(inside)])
        if self.geometry is None:
            return df
        return with_geometry(cast('httpx.Client', self.dataset.client), df,
                             vintage=self._geometry_vintage(), **self.geometry)

    async def aquery(self) -> pd.DataFrame:
        """See `query`."""
        if self.within is None:
            df = await super().aquery()
        else:
            inside = await acontained_within(
                cast('httpx.AsyncClient', self.dataset.client),
                self.within.level, self.within.within, *self.within.geoids,
                vintage=self.within.vintage, min_share=self.within.min_share,
                dataset='/'.join(self.dataset.c_dataset))
            frames = await asyncio.gather(
                *(b.aquery() for b in self._within_builders(inside)))
            df = self._within_result(inside, list(frames))
        if self.geometry is None:
            return df
        return await awith_geometry(
            cast('httpx.AsyncClient', self.dataset.client), df,
            vintage=self._geometry_vintage(), **self.geometry)

    def _geometry_vintage(self) -> int | str | None:
        """Whose boundaries to attach: those `set_geo_within` used, or
        by default the dataset's vintage.
        """
        return self.within.vintage if self.within else None

    async def _aprepare(self) -> None:
        if self.group:
            await self.dataset.groups[self.group].avariables

    def _check_group_overlap(self) -> None:
        """The API returns a field requested both on its own and in
        the group (which includes e.g. NAME and GEO_ID) twice, so don't
        allow it.
        """
        if not self.group or not self.fields:
            return
        group_variables = self.dataset.groups[self.group].variables
        if overlap := [field for field in self.fields if field in group_variables]:
            raise ValueError(
                f'Fields also in group {self.group}: {overlap}; the API '
                'would return them twice')

    def _truncated_codes(self) -> bool:
        """Whether the API truncates this geography level's codes (see
        `_TRUNCATED_CODES_VINTAGE`).
        """
        return (self.geo_for_level in (AIANNH_RESERVATION, AIANNH_TRUST_LAND)
                and self.dataset.c_vintage == _TRUNCATED_CODES_VINTAGE
                and self.dataset.c_dataset[0] == 'acs')

    def _chunks(self) -> list[list[str]]:
        """The fields to get in each request."""
        # Leave room for GEO_ID where `_param_sets` adds it.
        size = MAX_GET_VARIABLES - self._truncated_codes()
        return [self.fields[i:i + size]
                for i in range(0, len(self.fields), size)] or [[]]

    def _param_sets(self) -> list[dict[str, str]]:
        common = self._make_common_params()
        truncated = self._truncated_codes()
        if truncated:
            # No area can be asked for by its code: `_make_dataframe`
            # selects them, with the codes from GEO_ID.
            common['for'] = f'{self.geo_for_level}:*'
        self._check_required_variables(self.fields)
        if not self.fields and not self.group:
            raise ValueError('No fields or group requested')
        self._check_group_overlap()
        group = [f'group({self.group})'] if self.group else []
        param_sets = []
        for idx, chunk in enumerate(self._chunks()):
            params = dict(common)
            names = chunk + (group if idx == 0 else [])
            if truncated and not self._has_geo_id(idx, chunk):
                names = [*names, 'GEO_ID']
            params['get'] = ','.join(names)
            if self.descriptive:
                params['descriptive'] = 'true'
            param_sets.append(params)
        return param_sets

    def _has_geo_id(self, idx: int, chunk: list[str]) -> bool:
        """Whether the fields requested in a chunk include GEO_ID,
        which every group does.
        """
        return 'GEO_ID' in chunk or (bool(self.group) and idx == 0)

    def _empty_dataframe(self, params: dict[str, str]) -> pd.DataFrame:
        # Mirror the API's column order: requested fields, predicates,
        # then geography levels from outermost to the "for" level.
        columns = [field for field in params['get'].split(',')
                   if field and not field.startswith('group(')]
        columns += [p for p in self.predicates if p not in columns]
        columns += list(self.geo_in)
        if self.geo_for_level:
            columns.append(self.geo_for_level)
        return self._make_dataframe([columns])

    def _combine(self, frames: list[pd.DataFrame]) -> pd.DataFrame:
        if self._truncated_codes():
            # Without the GEO_ID columns that were not asked for.
            frames = [frame if self._has_geo_id(idx, chunk)
                      else frame.drop(columns='GEO_ID')
                      for idx, (frame, chunk) in enumerate(
                          zip(frames, self._chunks(), strict=True))]
        labels: dict[str, str] = {}
        for frame in frames:
            labels |= {column: label for column, label
                       in frame.attrs.get('labels', {}).items()
                       if column in frame.columns}
        ret = frames[0]
        if len(frames) > 1:
            # Join the chunks on the columns they share other than the
            # requested fields: the geography and predicate columns.
            keys = [column for column in frames[0].columns
                    if column not in self.fields and
                    all(column in frame.columns for frame in frames[1:])]
            if not keys:
                raise ValueError('No shared columns to join results on')
            for frame in frames[1:]:
                ret = ret.merge(frame, on=keys, how='outer')
            ordered = [field for field in self.fields if field in ret.columns]
            ret = ret[ordered + [c for c in ret.columns if c not in ordered]]
        if labels:
            ret.attrs['labels'] = labels
        return ret

    def _column_variable(self, column: str) -> Variable | None:
        """The variable describing a result column, if known."""
        if variable := self.dataset.variables.get(column):
            return variable
        # Unlisted annotation columns (e.g. B01001_001EA) hold codes,
        # so don't type them as their estimate.
        if column.endswith('A'):
            return None
        found = _lookup_variable(self.dataset, column)
        return found[1] if found else None

    def _make_dataframe(self, data: list) -> pd.DataFrame:
        header, rows = data[0], data[1:]
        labels = None
        if self.descriptive and rows:
            labels = dict(zip(header, rows[0], strict=False))
            rows = rows[1:]
        ret = pd.DataFrame(data=rows, columns=header)

        # Fix up data types
        codes = list(special_values(self.dataset))
        for column in ret.columns:
            variable = self._column_variable(column)
            if variable and variable.predicateType in ('int', 'float'):
                values = pd.to_numeric(ret[column], errors='coerce')
                if self.special_values_as_na and codes:
                    if CONTROLLED_MOE in codes and column.endswith('M'):
                        values = values.mask(values == CONTROLLED_MOE, 0)
                    values = values.mask(values.isin(codes))
                ret[column] = values
        if self._truncated_codes() and 'GEO_ID' in ret.columns:
            codes_in_full = ret['GEO_ID'].astype(str).str.split('US').str[-1]
            ret[self.geo_for_level] = codes_in_full
            if '*' not in self.geo_for_values:
                ret = ret[codes_in_full.isin(self.geo_for_values)]
                ret = ret.reset_index(drop=True)
        if labels:
            ret.attrs['labels'] = labels
        return ret


class RecodeRange(USCensusBaseModel):
    """A range of a numeric variable's values for
    `TabulationQueryBuilder.add_recode`, including both ends.

    Attributes:
        mn: The smallest value in the range.
        mx: The largest value in the range.
    """

    mn: int | float
    mx: int | float


class RecodeValue(USCensusBaseModel):
    b: str
    d: list[list[str | int | RecodeRange]]


def _as_number(value: object) -> int | float | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return value
    if isinstance(value, str):
        for numeric_type in (int, float):
            try:
                return numeric_type(value)
            except ValueError:
                pass
    return None


class _ValueDomain:
    """The valid values of a variable: its enumerated codes plus its
    value ranges, kept as merged intervals so large ranges are cheap to
    check.
    """

    def __init__(self, values: VariableValues) -> None:
        self.codes: set[str] = set(values.item or {})
        intervals: list[tuple[int | float, int | float]] = [
            (value_range.min, value_range.max)
            for value_range in values.range or []]
        for code in self.codes:
            if (number := _as_number(code)) is not None:
                intervals.append((number, number))
        intervals.sort()
        merged: list[list[int | float]] = []
        for start, end in intervals:
            # Merge overlapping or (integer-)adjacent intervals.
            if merged and start <= merged[-1][1] + 1:
                merged[-1][1] = max(merged[-1][1], end)
            else:
                merged.append([start, end])
        self.intervals = merged

    def _covers(self, lo: float, hi: float) -> bool:
        return any(start <= lo and hi <= end for start, end in self.intervals)

    def __contains__(self, value: object) -> bool:
        if isinstance(value, RecodeRange):
            return value.mn <= value.mx and self._covers(value.mn, value.mx)
        if isinstance(value, (str, int, float)) and str(value) in self.codes:
            return True
        number = _as_number(value)
        return number is not None and self._covers(number, number)


def _check_valid_recode_values(
        base_var: str,
        variable: Variable,
        category_defs: Iterable[list[str | int | RecodeRange]]) -> bool:
    """Ensure that the values in a category definition satisfy the
    variable definition.

    """
    if not variable.values:
        return True
    domain = _ValueDomain(variable.values)
    for category_def in category_defs:
        for value in category_def:
            if not isinstance(value, (str, int, RecodeRange)):
                raise TypeError(
                    f'Unexpected recode value type: {type(value).__name__}')
            if value not in domain:
                raise ValueError(
                    f'Invalid recode value {value} for "{base_var}"')
    return True


def _recoded(values: pd.Series, recode: RecodeValue) -> pd.Series:
    """Each value's category in a recode, as the API numbers them (from
    `'1'`): the last one it is in, or None.
    """
    numbers = pd.to_numeric(values, errors='coerce')
    categories = pd.Series(None, index=values.index, dtype=object)
    for number, definition in enumerate(recode.d, start=1):
        for value in definition:
            if isinstance(value, RecodeRange):
                found = numbers.between(value.mn, value.mx)
            else:
                found = values == str(value)
            categories[found] = str(number)
    return categories


# Two names or values without the comma between them: the Census Data
# API's tabulations by geographies inside others have them, e.g.
# "state""public use microdata area".  Valid JSON never does.
_MISSING_COMMA = re.compile(r'(?<=\w)""(?=\w)')


class TabulationQueryBuilder(QueryBuilderBase):
    """A tabulation of a microdata dataset (e.g. ACS PUMS) computed by
    the Census Data API: weighted counts or averages by row and column
    variables, optionally recoded into categories.

    See the
    [microdata API user guide](https://www2.census.gov/data/api-documentation/microdata-api-user-guide.pdf).

    Args:
        dataset: A microdata dataset.

    Raises:
        TypeError: The dataset isn't microdata.
        ValueError: The dataset has no JSON API URL.

    Example:
        ```python
        age_by_sex = (TabulationQueryBuilder(pums)
                      .set_weight('PWGTP')
                      .add_recode('AGE_GROUP', 'AGEP',
                                  [RecodeRange(mn=0, mx=17)],
                                  [RecodeRange(mn=18, mx=64)],
                                  [RecodeRange(mn=65, mx=99)])
                      .set_rows('AGE_GROUP')
                      .set_cols('SEX')
                      .set_geo_for('state', '36')
                      .query())
        ```

        `with_moe` adds the margins of error of ACS PUMS tabulations.
    """

    def __init__(self, dataset: 'Dataset') -> None:
        if not dataset.c_isMicrodata:
            raise TypeError(
                'Cannot make tabulation query for non-microdata dataset')
        super().__init__(dataset)
        self.weight: str | None = None
        self.avg: str | None = None
        self.rows: list[str] = []
        self.cols: list[str] = []
        self.recodes: dict[str, RecodeValue] = {}
        self.moe = False

    def set_weight(self, weight: str) -> Self:
        """Select the weight variable to use for the tabulation.

        Valid weights can be retrieved from the dataset's
        `weight_variables` property or the requested variables'
        `suggestedWeight` values.

        """
        variable = self.dataset.variables.get(weight)
        if not variable:
            raise ValueError(f'Unknown field "{weight}"')
        if not variable.isWeight:
            raise ValueError(
                f'Requested weight {weight} is not a weight variable')
        self.weight = weight
        return self

    def set_avg(self, avg: str) -> Self:
        """Tabulate the average of a continuous variable, rather than
        weighted counts.

        Raises:
            ValueError: The variable is unknown or categorical.
        """
        variable = self.dataset.variables.get(avg)
        if not variable:
            raise ValueError(f'Unknown field "{avg}"')
        if variable.values and not variable.values.range:
            raise ValueError(
                f'Cannot request average of categorical field {avg}')
        self.avg = avg
        return self

    def set_rows(self, *rows: str) -> Self:
        """Set the rows for the custom tabulation.

        Rows may name variables or recodes; add recodes with
        `add_recode` before naming them here.  `'for'` gives a row for
        each geography of `set_geo_for`, indexed by its code columns
        (e.g. `state`).
        """
        for row in rows:
            if row not in self.recodes:
                variable = self.dataset.variables.get(row)
                if not variable:
                    raise ValueError(f'Unknown field "{row}"')
        self.rows = list(rows)
        return self

    def set_cols(self, *cols: str) -> Self:
        """Set the columns for the custom tabulation.

        Columns may name variables or recodes; add recodes with
        `add_recode` before naming them here.  `'for'` gives a column
        for each geography of `set_geo_for`, by its code.
        """
        for col in cols:
            if col not in self.recodes:
                variable = self.dataset.variables.get(col)
                if not variable:
                    raise ValueError(f'Unknown field "{col}"')

        self.cols = list(cols)
        return self

    def add_recode(self, new_var: str, base_var: str,
                   *category_defs: list[str | int | RecodeRange]) -> Self:
        """Define a new variable grouping an existing variable's values
        into categories.

        The API numbers the new categories `'1'`, `'2'`, ... in the
        order given.  Call this before naming `new_var` in `set_rows`
        or `set_cols`.

        Args:
            new_var: The new variable's name.
            base_var: The variable to recode.
            *category_defs: One list per category, of the base
                variable's codes and `RecodeRange`s.

        Returns:
            The builder, for chaining.

        Raises:
            ValueError: The base variable is unknown, or a value isn't
                valid for it.
            TypeError: A value isn't a string, an integer or a
                `RecodeRange`.
        """
        variable = self.dataset.variables.get(base_var)
        if not variable:
            raise ValueError(f'Unknown field "{base_var}"')
        _check_valid_recode_values(base_var, variable, category_defs)

        self.recodes[new_var] = RecodeValue(b=base_var, d=list(category_defs))
        return self

    def with_moe(self) -> Self:
        """Add margins of error, at the ACS's 90 percent confidence
        level, to a tabulation of the ACS Public Use Microdata Sample
        (PUMS).

        They are computed by the successive difference replicate method
        of the Census Bureau's
        [PUMS handbook](https://www.census.gov/content/dam/Census/library/publications/2021/acs/acs_pums_handbook_2021.pdf),
        from the 80 replicate weights of `set_weight`'s weight.  The
        Census Data API does not tabulate with those, so the query also
        downloads the records tabulated, in two or more requests: about
        500 bytes for each record.  That is 5 MB for Rhode Island's
        1-year sample of 10,000 people, but about 180 MB for
        California's, five times as much for 5-year samples, and well
        over a gigabyte for the whole country.  Select fewer records
        with `set_geo_for` and `add_predicate`.

        The result has the estimates and margins of error under
        `'estimate'` and `'moe'`: two columns if there are no column
        variables, otherwise the outer level of the columns, so that
        `df['moe']` has the usual layout.  Averages are not rounded,
        as the API's are.  A cell without records has an estimate and
        margin of 0, which does not mean that the estimate is certain.

        Returns:
            The builder, for chaining.  Running the query raises a
            ValueError if no weight is set, or it has no replicates, and
            a `uscensus.util.CensusError` if the records do not add up
            to the API's tabulation.

        Raises:
            ValueError: The dataset is not from the ACS, whose formula
                this is.

        Example:
            ```python
            by_sex = (TabulationQueryBuilder(pums)
                      .set_weight('PWGTP')
                      .set_rows('SEX')
                      .set_geo_for('state', '44')
                      .with_moe()
                      .query())
            by_sex[['estimate', 'moe']]
            ```
        """
        if self.dataset.c_dataset[0] != 'acs':
            raise ValueError('Margins of error are only available for ACS '
                             'microdata')
        self.moe = True
        return self

    def _record_param_sets(self) -> list[dict[str, str]]:
        """The query parameters to get the records tabulated."""
        if not self.weight:
            raise ValueError('Margins of error need a weight: use set_weight')
        if (self.weight not in RECORD_KEYS or
                replicate_names(self.weight)[-1] not in self.dataset.variables):
            raise ValueError(f'Weight {self.weight} has no replicate weights')
        variables = [self.recodes[name].b if name in self.recodes else name
                     for name in [*self.rows, *self.cols] if name != 'for']
        if self.avg:
            variables.append(self.avg)
        return [{'get': ','.join(fields)} | self._make_common_params()
                for fields in record_fields(self.weight, variables,
                                            MAX_GET_VARIABLES)]

    def _param_sets(self) -> list[dict[str, str]]:
        # A tabulation is a single request; its records are more.
        tabulation = self._make_common_params() | self._make_params()
        return [tabulation, *(self._record_param_sets() if self.moe else [])]

    def _response_dataframe(self, resp: httpx.Response,
                            params: dict[str, str]) -> pd.DataFrame:
        if 'tabulate' not in params:
            assert self.weight is not None
            # No records: only the names of the variables.
            data = (resp.json() if resp.content.strip()
                    else [params['get'].split(',')])
            return read_records(data, self.weight)
        if not resp.content.strip():
            return self._empty_dataframe(params)
        return self._make_dataframe(
            json.loads(_MISSING_COMMA.sub('","', resp.text)))

    def _combine(self, frames: list[pd.DataFrame]) -> pd.DataFrame:
        tabulation, *parts = frames
        if not parts or tabulation.empty:
            return tabulation
        assert self.weight is not None
        records = join_records(parts, self.weight)
        for name, recode in self.recodes.items():
            records[name] = _recoded(records[recode.b], recode)
        rows = list(tabulation.index.names) if self.rows else []
        cols = [self._col_name(col) for col in self.cols]
        return tabulate_with_moe(records, self.weight, self.avg, tabulation,
                                 cast(list[str], rows), cols)

    def _col_name(self, col: str) -> str:
        """The API's name for a column variable."""
        return self.geo_for_level if col == 'for' else col

    def _make_params(self) -> dict[str, str]:
        ret = {}

        self._check_required_variables(self.cols, self.rows)

        tabulate_args = []
        if self.weight:
            tabulate_args.append(f'weight({self.weight})')
        if self.avg:
            tabulate_args.append(f'avg({self.avg})')
        ret['tabulate'] = ','.join(tabulate_args)

        if not self.cols and not self.rows:
            raise ValueError('At least one of col or row must be specified')
        if ('for' in self.cols or 'for' in self.rows) and not self.geo_for_level:
            raise ValueError(
                'Disaggregation by geography requested without specifying geography')
        # The API expects e.g. "row+AGEP" and "recode+NEWVAR=..." with a
        # literal "+": it rejects "recode%2BNEWVAR".  httpx encodes a
        # space in a parameter name as "+", so use spaces here.
        for row in self.rows:
            ret[f'row {row}'] = ''
        for col in self.cols:
            ret[f'col {col}'] = ''

        for new_var, recode in self.recodes.items():
            if new_var not in self.cols and new_var not in self.rows:
                raise ValueError(f'Unused recode "{new_var}"')
            ret[f'recode {new_var}'] = recode.model_dump_json()

        return ret

    def _make_dataframe(self, data: list) -> pd.DataFrame:
        # The returned dataset column headers are the row variable
        # names along with JSON dictionaries with each combination of
        # column variables' names and values.
        #
        # First let's turn everything into strings.
        cols = [json.dumps(x)
                if isinstance(x, dict) else x
                for x in data[0]]
        ret = pd.DataFrame(data=data[1:], columns=cols)
        # And set the row index if rows were specified.  The API names
        # the "for" row by its geography columns, e.g. "state", or
        # "state" and "public use microdata area".
        if self.rows:
            geography = [x for x in data[0]
                         if isinstance(x, str) and x != 'tabulate'
                         and x not in self.rows]
            rows = []
            for row in self.rows:
                rows.extend(geography if row == 'for' else [row])
            ret = ret.set_index(rows)
        # If columns were specified, create a MultiIndex for the
        # values after turning each combo into a tuple in the order of
        # self.cols.  We could possibly do something here to show
        # categorical variable names instead of codes, but there are
        # quite a few mixed ones (enumerated special values plus a
        # range),
        if self.cols:
            col_headers = ret.columns.map(json.loads)
            col_tuples = []
            req_cols = [self._col_name(col) for col in self.cols]
            if self.avg:
                req_cols.append(self.avg)
            for header in col_headers:
                col_tuples.append(tuple(header[col] for col in req_cols))
            ret.columns = pd.MultiIndex.from_tuples(col_tuples, names=req_cols)
        return ret
