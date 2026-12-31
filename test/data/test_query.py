import json

import httpx
import pandas as pd
import pytest

from uscensus.data import filters, model, query, wrappers
from uscensus.data import specialvalues as sv
from uscensus.util.errors import CensusError
from uscensus.util.webcache import make_client


def test_tab_query_builder_on_non_microdata_raises(httpx_client_full_sync):
    catalog = wrappers.Catalog.get_catalog(httpx_client_full_sync)
    datasets = filters.filter_datasets(
        catalog.dataset,
        vintage=2022,
        title='Planning')
    ds = datasets[1]

    with pytest.raises(TypeError) as exc_info:
        query.TabulationQueryBuilder(ds)
    assert 'non-microdata' in str(exc_info.value)


def test_query_builder(httpx_client_full_sync):
    catalog = wrappers.Catalog.get_catalog(httpx_client_full_sync)
    datasets = filters.filter_datasets(
        catalog.dataset,
        vintage=2022,
        title='Planning')
    ds = datasets[1]

    df = query.QueryBuilder(
        ds,
    ).set_fields(
        'pct_US_Cit_Nat_ACSMOE_16_20',
    ).set_geo_for(
        'tract', '*',
    ).add_geo_in(
        'state', '36',
    ).query()

    assert df.shape == (5411, 4)
    assert all(df.columns == [
               'pct_US_Cit_Nat_ACSMOE_16_20', 'state', 'county', 'tract'])


def test_query_builder_unknown_field_raises(httpx_client_full_sync):
    catalog = wrappers.Catalog.get_catalog(httpx_client_full_sync)
    datasets = filters.filter_datasets(
        catalog.dataset,
        vintage=2022,
        title='Planning')
    ds = datasets[1]

    with pytest.raises(ValueError) as exc_info:
        query.QueryBuilder(
            ds,
        ).set_fields(
            'INVALID_FIELD',
        )
    assert 'Unknown field' in str(exc_info.value)


def test_query_builder_pred_only_field_raises(httpx_client_full_sync):
    catalog = wrappers.Catalog.get_catalog(httpx_client_full_sync)
    datasets = filters.filter_datasets(
        catalog.dataset,
        vintage=2022,
        title='Planning')
    ds = datasets[1]

    with pytest.raises(ValueError) as exc_info:
        query.QueryBuilder(
            ds,
        ).set_fields(
            'ucgid',
        )
    assert 'predicate-only' in str(exc_info.value)


@pytest.mark.parametrize('udata_httpx_client_sync',
                         ('query-results-tabulated-weighted',),
                         indirect=True)
def test_query_builder_no_weight_raises(udata_httpx_client_sync):
    catalog = wrappers.Catalog.get_catalog(udata_httpx_client_sync,
                                           catalog_subpath='data/1989/cps/basic/apr')
    ds = catalog.dataset[0]

    with pytest.raises(ValueError) as exc_info:
        query.QueryBuilder(
            ds,
        ).set_fields(
            'A_AGE',
        )
    assert 'weights not requested for microdata' in str(exc_info.value)


def test_query_builder_invalid_group_raises(httpx_client_full_sync):
    catalog = wrappers.Catalog.get_catalog(httpx_client_full_sync)
    datasets = filters.filter_datasets(
        catalog.dataset,
        vintage=2022,
        title='Planning')
    ds = datasets[1]

    with pytest.raises(ValueError) as exc_info:
        query.QueryBuilder(
            ds,
        ).set_group(
            'INVALID_GROUP',
        )
    assert 'Unknown group' in str(exc_info.value)


def test_query_builder_invalid_predicate_raises(httpx_client_full_sync):
    catalog = wrappers.Catalog.get_catalog(httpx_client_full_sync)
    datasets = filters.filter_datasets(
        catalog.dataset,
        vintage=2022,
        title='Planning')
    ds = datasets[1]

    with pytest.raises(ValueError) as exc_info:
        query.QueryBuilder(
            ds,
        ).add_predicate('INVALID', '*')
    assert 'Unknown predicate' in str(exc_info.value)


def test_query_builder_bad_string_predicate_raises(httpx_client_full_sync):
    catalog = wrappers.Catalog.get_catalog(httpx_client_full_sync)
    datasets = filters.filter_datasets(
        catalog.dataset,
        vintage=2022,
        title='Planning')
    ds = datasets[1]

    class BadType:
        pass

    with pytest.raises(TypeError) as exc_info:
        query.QueryBuilder(
            ds,
        ).add_predicate('Med_HHD_Inc_ACS_16_20', BadType())
    assert 'requires str value' in str(exc_info.value)


def test_query_builder_bad_int_predicate_raises(httpx_client_full_sync):
    catalog = wrappers.Catalog.get_catalog(httpx_client_full_sync)
    datasets = filters.filter_datasets(
        catalog.dataset,
        vintage=2022,
        title='Planning')
    ds = datasets[1]

    with pytest.raises(TypeError) as exc_info:
        query.QueryBuilder(
            ds,
        ).add_predicate('Tot_Occp_Units_ACSMOE_16_20', 'INVALID')
    assert 'requires int value' in str(exc_info.value)


def test_query_builder_non_geo_for_raises(httpx_client_full_sync):
    catalog = wrappers.Catalog.get_catalog(httpx_client_full_sync)
    datasets = filters.filter_datasets(
        catalog.dataset,
        vintage=2022,
        title='Planning')
    ds = datasets[1]

    with pytest.raises(ValueError) as exc_info:
        query.QueryBuilder(
            ds,
        ).add_predicate('for', '*')
    assert 'using set_geo_for and add_geo_in' in str(exc_info.value)


def test_query_builder_non_geo_in_raises(httpx_client_full_sync):
    catalog = wrappers.Catalog.get_catalog(httpx_client_full_sync)
    datasets = filters.filter_datasets(
        catalog.dataset,
        vintage=2022,
        title='Planning')
    ds = datasets[1]

    with pytest.raises(ValueError) as exc_info:
        query.QueryBuilder(
            ds,
        ).add_predicate('in', '*')
    assert 'using set_geo_for and add_geo_in' in str(exc_info.value)


def test_query_builder_missing_geo_for_raises(httpx_client_full_sync):
    catalog = wrappers.Catalog.get_catalog(httpx_client_full_sync)
    datasets = filters.filter_datasets(
        catalog.dataset,
        vintage=2022,
        title='Planning')
    ds = datasets[1]

    with pytest.raises(ValueError) as exc_info:
        query.QueryBuilder(
            ds,
        ).query()
    assert 'Geography is required' in str(exc_info.value)


def test_query_builder_bad_geo_for_raises(httpx_client_full_sync):
    catalog = wrappers.Catalog.get_catalog(httpx_client_full_sync)
    datasets = filters.filter_datasets(
        catalog.dataset,
        vintage=2022,
        title='Planning')
    ds = datasets[1]

    with pytest.raises(ValueError) as exc_info:
        query.QueryBuilder(
            ds,
        ).set_geo_for(
            'INVALID', '*',
        ).query()
    assert 'Invalid "for" geography' in str(exc_info.value)


def test_query_builder_missing_geo_in_raises(httpx_client_full_sync):
    catalog = wrappers.Catalog.get_catalog(httpx_client_full_sync)
    datasets = filters.filter_datasets(
        catalog.dataset,
        vintage=2022,
        title='Planning')
    ds = datasets[1]

    with pytest.raises(query.NoMatchingGeoLevelError) as exc_info:
        query.QueryBuilder(
            ds,
        ).set_geo_for(
            'tract', '*',
        ).query()
    assert 'No matching geo level' in exc_info.value.message
    assert len(exc_info.value.exceptions) == 1
    assert isinstance(exc_info.value, ValueError)
    assert isinstance(exc_info.value, CensusError)
    assert isinstance(exc_info.value.exceptions[0], ValueError)
    assert 'Missing required' in str(exc_info.value.exceptions[0])


@pytest.mark.parametrize('udata_httpx_client_sync',
                         ('query-results-tabulated-weighted',),
                         indirect=True)
def test_udata_query_builder_weighted(udata_httpx_client_sync):
    catalog = wrappers.Catalog.get_catalog(udata_httpx_client_sync,
                                           catalog_subpath='data/1989/cps/basic/apr')
    ds = catalog.dataset[0]
    tqb = query.TabulationQueryBuilder(
        ds,
    ).set_weight(
        'A_FNLWGT',
    ).set_rows(
        'A_MARITL',
    ).set_cols(
        'A_LFSR',
    ).add_predicate(
        'A_HGA', 12,
    )
    df = tqb.query()

    assert df.columns.names == tqb.cols
    assert df.index.names == tqb.rows


@pytest.mark.parametrize('udata_httpx_client_sync',
                         ('query-results-tabulated-unweighted',),
                         indirect=True)
def test_udata_query_builder_unweighted(udata_httpx_client_sync):
    catalog = wrappers.Catalog.get_catalog(udata_httpx_client_sync,
                                           catalog_subpath='data/1989/cps/basic/apr')
    ds = catalog.dataset[0]
    tqb = query.TabulationQueryBuilder(
        ds,
    ).set_rows(
        'A_MARITL',
    ).set_cols(
        'A_LFSR',
    ).add_predicate(
        'A_HGA', 12,
    )
    df = tqb.query()

    assert df.columns.names == tqb.cols
    assert df.index.names == tqb.rows


@pytest.mark.parametrize('udata_httpx_client_sync',
                         ('query-results-tabulated-weighted-avg',),
                         indirect=True)
def test_udata_query_builder_weighted_avg(udata_httpx_client_sync):
    catalog = wrappers.Catalog.get_catalog(udata_httpx_client_sync,
                                           catalog_subpath='data/1989/cps/basic/apr')
    ds = catalog.dataset[0]
    tqb = query.TabulationQueryBuilder(
        ds,
    ).set_weight(
        'A_FNLWGT',
    ).set_avg(
        'A_AGE',
    ).set_rows(
        'A_MARITL',
    ).set_cols(
        'A_LFSR',
    ).add_predicate(
        'A_HGA', 12,
    )
    df = tqb.query()

    assert df.columns.names == [*tqb.cols, 'A_AGE']
    assert df.index.names == tqb.rows


@pytest.mark.parametrize('udata_httpx_client_sync',
                         ('query-results-tabulated-unweighted-avg',),
                         indirect=True)
def test_udata_query_builder_unweighted_avg(udata_httpx_client_sync):
    catalog = wrappers.Catalog.get_catalog(udata_httpx_client_sync,
                                           catalog_subpath='data/1989/cps/basic/apr')
    ds = catalog.dataset[0]
    tqb = query.TabulationQueryBuilder(
        ds,
    ).set_avg(
        'A_AGE',
    ).set_rows(
        'A_MARITL',
    ).set_cols(
        'A_LFSR',
    ).add_predicate(
        'A_HGA', 12,
    )
    df = tqb.query()

    assert df.columns.names == [*tqb.cols, 'A_AGE']
    assert df.index.names == tqb.rows


@pytest.mark.parametrize('udata_httpx_client_sync',
                         ('query-results-tabulated-weighted-nocols',),
                         indirect=True)
def test_udata_query_builder_weighted_nocols(udata_httpx_client_sync):
    catalog = wrappers.Catalog.get_catalog(udata_httpx_client_sync,
                                           catalog_subpath='data/1989/cps/basic/apr')
    ds = catalog.dataset[0]
    tqb = query.TabulationQueryBuilder(
        ds,
    ).set_weight(
        'A_FNLWGT',
    ).set_rows(
        'A_MARITL', 'A_LFSR',
    ).add_predicate(
        'A_HGA', 12,
    )
    df = tqb.query()

    assert df.columns.names == [None]
    assert df.index.names == tqb.rows


@pytest.mark.parametrize('udata_httpx_client_sync',
                         ('query-results-tabulated-weighted-norows',),
                         indirect=True)
def test_udata_query_builder_weighted_norow(udata_httpx_client_sync):
    catalog = wrappers.Catalog.get_catalog(udata_httpx_client_sync,
                                           catalog_subpath='data/1989/cps/basic/apr')
    ds = catalog.dataset[0]
    tqb = query.TabulationQueryBuilder(
        ds,
    ).set_weight(
        'A_FNLWGT',
    ).set_cols(
        'A_MARITL', 'A_LFSR',
    ).add_predicate(
        'A_HGA', 12,
    )
    df = tqb.query()

    assert df.columns.names == tqb.cols
    assert df.index.names == [None]


@pytest.mark.parametrize('udata_httpx_client_sync',
                         ('query-results-tabulated-weighted',),
                         indirect=True)
def test_udata_query_builder_raises_unknown_weight(udata_httpx_client_sync):
    catalog = wrappers.Catalog.get_catalog(udata_httpx_client_sync,
                                           catalog_subpath='data/1989/cps/basic/apr')
    ds = catalog.dataset[0]
    with pytest.raises(ValueError) as exc_info:
        query.TabulationQueryBuilder(
            ds,
        ).set_weight(
            'INVALID_FIELD',
        )
    assert 'Unknown field' in str(exc_info.value)


@pytest.mark.parametrize('udata_httpx_client_sync',
                         ('query-results-tabulated-weighted',),
                         indirect=True)
def test_udata_query_builder_raises_bad_weight(udata_httpx_client_sync):
    catalog = wrappers.Catalog.get_catalog(udata_httpx_client_sync,
                                           catalog_subpath='data/1989/cps/basic/apr')
    ds = catalog.dataset[0]
    with pytest.raises(ValueError) as exc_info:
        query.TabulationQueryBuilder(
            ds,
        ).set_weight(
            'A_AGE',
        )
    assert 'not a weight variable' in str(exc_info.value)


@pytest.mark.parametrize('udata_httpx_client_sync',
                         ('query-results-tabulated-weighted',),
                         indirect=True)
def test_udata_query_builder_raises_unknown_avg(udata_httpx_client_sync):
    catalog = wrappers.Catalog.get_catalog(udata_httpx_client_sync,
                                           catalog_subpath='data/1989/cps/basic/apr')
    ds = catalog.dataset[0]
    with pytest.raises(ValueError) as exc_info:
        query.TabulationQueryBuilder(
            ds,
        ).set_avg(
            'INVALID_FIELD',
        )
    assert 'Unknown field' in str(exc_info.value)


@pytest.mark.parametrize('udata_httpx_client_sync',
                         ('query-results-tabulated-weighted',),
                         indirect=True)
def test_udata_query_builder_raises_categorical_avg(udata_httpx_client_sync):
    catalog = wrappers.Catalog.get_catalog(udata_httpx_client_sync,
                                           catalog_subpath='data/1989/cps/basic/apr')
    ds = catalog.dataset[0]
    with pytest.raises(ValueError) as exc_info:
        query.TabulationQueryBuilder(
            ds,
        ).set_avg(
            'HG_FIPS',
        )
    assert 'average of categorical' in str(exc_info.value)


@pytest.mark.parametrize('udata_httpx_client_sync',
                         ('query-results-tabulated-weighted',),
                         indirect=True)
def test_udata_query_builder_raises_bad_row(udata_httpx_client_sync):
    catalog = wrappers.Catalog.get_catalog(udata_httpx_client_sync,
                                           catalog_subpath='data/1989/cps/basic/apr')
    ds = catalog.dataset[0]
    with pytest.raises(ValueError) as exc_info:
        query.TabulationQueryBuilder(
            ds,
        ).set_rows(
            'INVALID_FIELD',
        )
    assert 'Unknown field' in str(exc_info.value)


@pytest.mark.parametrize('udata_httpx_client_sync',
                         ('query-results-tabulated-weighted',),
                         indirect=True)
def test_udata_query_builder_raises_bad_col(udata_httpx_client_sync):
    catalog = wrappers.Catalog.get_catalog(udata_httpx_client_sync,
                                           catalog_subpath='data/1989/cps/basic/apr')
    ds = catalog.dataset[0]
    with pytest.raises(ValueError) as exc_info:
        query.TabulationQueryBuilder(
            ds,
        ).set_cols(
            'INVALID_FIELD',
        )
    assert 'Unknown field' in str(exc_info.value)


@pytest.mark.parametrize('udata_httpx_client_sync',
                         ('query-results-tabulated-weighted',),
                         indirect=True)
def test_udata_query_builder_raises_bad_recode_base(udata_httpx_client_sync):
    catalog = wrappers.Catalog.get_catalog(udata_httpx_client_sync,
                                           catalog_subpath='data/1989/cps/basic/apr')
    ds = catalog.dataset[0]
    with pytest.raises(ValueError) as exc_info:
        query.TabulationQueryBuilder(
            ds,
        ).add_recode(
            'RECODED_VAR', 'INVALID_FIELD', [],
        )
    assert 'Unknown field' in str(exc_info.value)


@pytest.mark.parametrize('udata_httpx_client_sync',
                         ('query-results-tabulated-weighted',),
                         indirect=True)
def test_udata_query_builder_raises_bad_recode_value(udata_httpx_client_sync):
    catalog = wrappers.Catalog.get_catalog(udata_httpx_client_sync,
                                           catalog_subpath='data/1989/cps/basic/apr')
    ds = catalog.dataset[0]
    with pytest.raises(ValueError) as exc_info:
        query.TabulationQueryBuilder(
            ds,
        ).add_recode(
            'RECODED_VAR', 'HG_FIPS', [query.RecodeRange(mn=25, mx=100)],
        )
    assert 'Invalid recode value' in str(exc_info.value)


@pytest.mark.parametrize('udata_httpx_client_sync',
                         ('query-results-tabulated-weighted',),
                         indirect=True)
def test_udata_query_builder_recode_range_ok(udata_httpx_client_sync):
    catalog = wrappers.Catalog.get_catalog(udata_httpx_client_sync,
                                           catalog_subpath='data/1989/cps/basic/apr')
    recode_range = query.RecodeRange(mn=1, mx=5)
    ds = catalog.dataset[0]
    tqb = query.TabulationQueryBuilder(
        ds,
    ).add_recode(
        'RECODED_VAR', 'A_UNTYPE', [recode_range],
    )
    assert tqb.recodes['RECODED_VAR'].b == 'A_UNTYPE'
    assert tqb.recodes['RECODED_VAR'].d == [[recode_range]]


@pytest.mark.parametrize('udata_httpx_client_sync',
                         ('query-results-tabulated-weighted',),
                         indirect=True)
def test_udata_query_builder_recode_col_ok(udata_httpx_client_sync):
    catalog = wrappers.Catalog.get_catalog(udata_httpx_client_sync,
                                           catalog_subpath='data/1989/cps/basic/apr')
    recode_range = query.RecodeRange(mn=1, mx=5)
    ds = catalog.dataset[0]
    tqb = query.TabulationQueryBuilder(
        ds,
    ).add_recode(
        'RECODED_VAR', 'A_UNTYPE', [-1], [recode_range],
    ).set_cols(
        'RECODED_VAR',
    )
    assert tqb.cols == ['RECODED_VAR']


# ---------------------------------------------------------------------------
# Helpers for the tests below
# ---------------------------------------------------------------------------

def _planning_dataset(client):
    catalog = wrappers.Catalog.get_catalog(client)
    return filters.filter_datasets(
        catalog.dataset, vintage=2022, title='Planning')[1]


def _udata_dataset(client):
    catalog = wrappers.Catalog.get_catalog(
        client, catalog_subpath='data/1989/cps/basic/apr')
    return catalog.dataset[0]


def _request_url(builder) -> httpx.URL:
    [args] = builder._prepare_fetch_args()
    return httpx.Request('GET', args['url'], params=args['params']).url


def _set_geography(ds, levels, has_default=False):
    ds.__dict__['geography'] = wrappers.Geography(
        levels=levels, has_default=has_default)


# ---------------------------------------------------------------------------
# Request construction
# ---------------------------------------------------------------------------

def test_query_builder_request_params(httpx_client_full_sync):
    ds = _planning_dataset(httpx_client_full_sync)
    qb = query.QueryBuilder(ds).set_fields(
        'pct_US_Cit_Nat_ACSMOE_16_20',
    ).set_geo_for('tract', '*').add_geo_in('state', '36')

    url = _request_url(qb)
    assert url.params['get'] == 'pct_US_Cit_Nat_ACSMOE_16_20'
    assert url.params['for'] == 'tract:*'
    assert url.params['in'] == 'state:36'


def test_query_builder_requires_required_variables(httpx_client_full_sync):
    ds = _planning_dataset(httpx_client_full_sync)
    ds.variables['REQ'] = model.Variable(label='required', required='true')
    qb = query.QueryBuilder(ds).set_fields(
        'pct_US_Cit_Nat_ACSMOE_16_20',
    ).set_geo_for('tract', '*').add_geo_in('state', '36')

    with pytest.raises(ValueError, match='missing required variables'):
        qb.query()
    qb.add_predicate('REQ', 'x')
    assert _request_url(qb).params['REQ'] == 'x'


def test_query_builder_default_displayed_not_required(httpx_client_full_sync):
    ds = _planning_dataset(httpx_client_full_sync)
    ds.variables['DEF'] = model.Variable(label='d', required='default displayed')
    assert 'DEF' not in ds.required_variables


@pytest.mark.parametrize('udata_httpx_client_sync',
                         ('query-results-tabulated-weighted',),
                         indirect=True)
def test_default_geography_omits_for(udata_httpx_client_sync):
    ds = _udata_dataset(udata_httpx_client_sync)
    assert ds.geography.has_default
    tqb = query.TabulationQueryBuilder(ds).set_rows('A_MARITL')
    params = _request_url(tqb).params
    assert 'for' not in params
    assert 'in' not in params


@pytest.mark.parametrize('udata_httpx_client_sync',
                         ('query-results-tabulated-weighted',),
                         indirect=True)
def test_in_without_for_raises(udata_httpx_client_sync):
    ds = _udata_dataset(udata_httpx_client_sync)
    tqb = query.TabulationQueryBuilder(ds).set_rows(
        'A_MARITL').add_geo_in('state', '36')
    with pytest.raises(ValueError, match='without "for"'):
        tqb.query()


def test_set_geo_for_without_values_raises(httpx_client_full_sync):
    ds = _planning_dataset(httpx_client_full_sync)
    with pytest.raises(ValueError, match='No values given'):
        query.QueryBuilder(ds).set_geo_for('tract')
    with pytest.raises(ValueError, match='No values given'):
        query.QueryBuilder(ds).add_geo_in('state')


def test_state_abbreviations(httpx_client_full_sync):
    ds = _planning_dataset(httpx_client_full_sync)
    qb = query.QueryBuilder(ds).set_fields(
        'pct_US_Cit_Nat_ACSMOE_16_20',
    ).set_geo_for('tract', '*').add_geo_in('state', 'vt')
    assert _request_url(qb).params['in'] == 'state:50'
    ds.geography.levels['state'] = ds.geography.levels['tract']
    qb = query.QueryBuilder(ds)
    assert qb.set_geo_for('state', 'NY', '50').geo_for_values == ['36', '50']
    assert qb.set_geo_for('state', '*').geo_for_values == ['*']
    # The API would answer these with no data.
    for state in ('ZZ', 'Vermont'):
        with pytest.raises(ValueError, match=f"Invalid state '{state}'"):
            qb.add_geo_in('state', state)
        with pytest.raises(ValueError, match=f"Invalid state '{state}'"):
            qb.set_geo_for('state', state)


def test_zcta_alias(httpx_client_full_sync):
    ds = _planning_dataset(httpx_client_full_sync)
    name = 'zip code tabulation area'
    ds.geography.levels[name] = ds.geography.levels['tract']
    qb = query.QueryBuilder(ds).set_geo_for('zcta', '02801')
    assert qb.geo_for_level == name


def test_geo_level_picks_variant_matching_in(httpx_client_full_sync):
    ds = _planning_dataset(httpx_client_full_sync)
    state_only = model.GeographyLevel(name='tract', requires=['state'])
    state_county = model.GeographyLevel(name='tract',
                                        requires=['state', 'county'])
    _set_geography(ds, {'tract': [state_only, state_county]})

    qb = query.QueryBuilder(ds).set_fields(
        'pct_US_Cit_Nat_ACSMOE_16_20',
    ).set_geo_for('tract', '1').add_geo_in('state', '36').add_geo_in(
        'county', '061')
    assert qb._determine_geo_level() is state_county
    assert _request_url(qb).params['in'] == 'state:36 county:061'


def test_no_matching_geo_level_is_value_error(httpx_client_full_sync):
    ds = _planning_dataset(httpx_client_full_sync)
    qb = query.QueryBuilder(ds).set_fields(
        'pct_US_Cit_Nat_ACSMOE_16_20').set_geo_for('tract', '*')
    with pytest.raises(ValueError) as exc_info:
        qb.query()
    assert isinstance(exc_info.value, ExceptionGroup)


# ---------------------------------------------------------------------------
# Tabulation details
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('udata_httpx_client_sync',
                         ('query-results-tabulated-weighted',),
                         indirect=True)
def test_recode_serialized(udata_httpx_client_sync):
    ds = _udata_dataset(udata_httpx_client_sync)
    tqb = query.TabulationQueryBuilder(ds).add_recode(
        'RECODED_VAR', 'A_UNTYPE', [-1], [query.RecodeRange(mn=1, mx=5)],
    ).set_cols('RECODED_VAR')
    url = _request_url(tqb)
    # The API requires a literal "+" in "recode+NAME" (not "%2B").
    assert b'recode+RECODED_VAR=' in url.query
    assert b'col+RECODED_VAR=' in url.query
    assert json.loads(url.params['recode RECODED_VAR']) == {
        'b': 'A_UNTYPE', 'd': [[-1], [{'mn': 1, 'mx': 5}]]}


@pytest.mark.parametrize('udata_httpx_client_sync',
                         ('query-results-tabulated-weighted',),
                         indirect=True)
def test_disaggregate_by_geography(udata_httpx_client_sync):
    ds = _udata_dataset(udata_httpx_client_sync)
    tqb = query.TabulationQueryBuilder(ds).set_cols('for')
    with pytest.raises(ValueError, match='without specifying geography'):
        tqb._make_params()
    tqb.set_geo_for('state', '*')
    assert b'col+for=' in _request_url(tqb).query


def test_recode_values_non_numeric_codes_and_large_ranges():
    variable = model.Variable(
        label='income',
        values=model.VariableValues(
            item={'b': 'N/A', '-1': 'Loss'},
            range=[model.VariableValueRange(
                min=0, max=9_999_999, description='Income')]))
    valid = [['b'], [-1, '-1'], [query.RecodeRange(mn=-1, mx=9_999_999)],
             [query.RecodeRange(mn=0, mx=50_000)], ['123']]
    assert query._check_valid_recode_values('INC', variable, valid)
    for bad in (['c'], [query.RecodeRange(mn=0, mx=10_000_000)],
                [query.RecodeRange(mn=-2, mx=5)], [-2]):
        with pytest.raises(ValueError, match='Invalid recode value'):
            query._check_valid_recode_values('INC', variable, [bad])


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def test_all_numeric():
    assert query._all_numeric([3, 3.0, '12', (1, 5)], int)
    assert not query._all_numeric([3.5], int)
    assert not query._all_numeric(['3.5'], int)
    assert not query._all_numeric([True], int)
    assert query._all_numeric([3.5, '2.5'], float)


def test_base_field():
    assert query._base_field('B01001_001M') == 'B01001_001E'
    assert query._base_field('B01001_001MA') == 'B01001_001E'
    with pytest.raises(ValueError):
        query._base_field('')


# ---------------------------------------------------------------------------
# Async
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_aquery(httpx_client_full_async):
    catalog = await wrappers.Catalog.aget_catalog(httpx_client_full_async)
    datasets = filters.filter_datasets(
        catalog.dataset, vintage=2022, title='Planning')
    ds = datasets[1]

    with pytest.raises(CensusError, match='await "avariables"'):
        query.QueryBuilder(ds).set_fields('pct_US_Cit_Nat_ACSMOE_16_20')

    await ds.aload()
    df = await query.QueryBuilder(ds).set_fields(
        'pct_US_Cit_Nat_ACSMOE_16_20',
    ).set_geo_for('tract', '*').add_geo_in('state', '36').aquery()
    assert df.shape == (5411, 4)


@pytest.mark.asyncio
@pytest.mark.parametrize('udata_httpx_client_async',
                         ('query-results-tabulated-weighted',),
                         indirect=True)
async def test_tabulation_aquery(udata_httpx_client_async):
    catalog = await wrappers.Catalog.aget_catalog(
        udata_httpx_client_async, catalog_subpath='data/1989/cps/basic/apr')
    ds = await catalog.dataset[0].aload()
    tqb = query.TabulationQueryBuilder(ds).set_weight(
        'A_FNLWGT').set_rows('A_MARITL').set_cols('A_LFSR').add_predicate(
        'A_HGA', 12)
    df = await tqb.aquery()
    assert df.columns.names == tqb.cols
    assert df.index.names == tqb.rows


def test_no_content_gives_empty_dataframe(httpx_client_full_sync, monkeypatch):
    ds = _planning_dataset(httpx_client_full_sync)
    qb = query.QueryBuilder(ds).set_fields(
        'pct_US_Cit_Nat_ACSMOE_16_20',
    ).set_geo_for('tract', '*').add_geo_in('state', '36')
    monkeypatch.setattr(query, 'fetch',
                        lambda **kwargs: httpx.Response(204))
    df = qb.query()
    assert df.empty
    assert list(df.columns) == [
        'pct_US_Cit_Nat_ACSMOE_16_20', 'state', 'tract']


# ---------------------------------------------------------------------------
# Coverage of further API features
# ---------------------------------------------------------------------------

def _fake_fetch(rows_by_geo, calls):
    """A stand-in for `fetch` that answers from the requested fields:
    one row per geography in `rows_by_geo` (a dict of geography code to
    a dict of field values; missing fields get "1").
    """
    def fetch(client, url, params):
        calls.append(params)
        fields = [f for f in params['get'].split(',') if f]
        header = fields + ['state']
        data = [header]
        if params.get('descriptive'):
            data.append([f'label {f}' for f in header])
        for geo, values in rows_by_geo.items():
            data.append([values.get(f, '1') for f in fields] + [geo])
        return httpx.Response(200, json=data)
    return fetch


def _as_program(ds, program):
    """Make `ds` look like a dataset of the given program (e.g. "acs")."""
    ds._model = ds._model.model_copy(update={'c_dataset': [program, 'x']})
    return ds


def _state_query_dataset(client, n_vars=0):
    ds = _planning_dataset(client)
    _set_geography(ds, {'state': [model.GeographyLevel(name='state')]})
    for i in range(n_vars):
        ds.variables[f'V{i:03d}'] = model.Variable(label=f'v{i}', predicateType='int')
    return ds


def test_implicit_name(httpx_client_full_sync):
    ds = _planning_dataset(httpx_client_full_sync)
    ds.variables.pop('NAME', None)
    assert query.QueryBuilder(ds).set_fields('NAME').fields == ['NAME']


@pytest.mark.parametrize('udata_httpx_client_sync',
                         ('query-results-tabulated-weighted',),
                         indirect=True)
def test_implicit_name_not_for_microdata(udata_httpx_client_sync):
    ds = _udata_dataset(udata_httpx_client_sync)
    with pytest.raises(ValueError, match='Unknown field "NAME"'):
        query.QueryBuilder(ds).set_fields('NAME')


def test_many_fields_split_and_joined(httpx_client_full_sync, monkeypatch):
    ds = _state_query_dataset(httpx_client_full_sync, n_vars=120)
    fields = [f'V{i:03d}' for i in range(120)]
    calls = []
    monkeypatch.setattr(query, 'fetch', _fake_fetch(
        {'36': {'V000': '5', 'V119': '7'}, '44': {}}, calls))

    df = query.QueryBuilder(ds).set_fields(*fields).set_geo_for(
        'state', '36', '44').query()

    assert [len(c['get'].split(',')) for c in calls] == [50, 50, 20]
    assert all(c['for'] == 'state:36,44' for c in calls)
    assert list(df.columns) == fields + ['state']
    assert df.shape == (2, 121)
    row = df.set_index('state').loc['36']
    assert (row['V000'], row['V119']) == (5, 7)


def test_group_only_in_first_chunk(httpx_client_full_sync):
    ds = _state_query_dataset(httpx_client_full_sync, n_vars=60)
    group = next(iter(ds.groups))
    qb = query.QueryBuilder(ds).set_fields(
        *[f'V{i:03d}' for i in range(60)]).set_group(group).set_geo_for(
        'state', '*')
    gets = [args['params']['get'] for args in qb._prepare_fetch_args()]
    assert gets[0].endswith(f',group({group})')
    assert 'group(' not in gets[1]


@pytest.mark.parametrize('udata_httpx_client_sync',
                         ('query-results-tabulated-weighted',),
                         indirect=True)
def test_microdata_field_limit(udata_httpx_client_sync):
    ds = _udata_dataset(udata_httpx_client_sync)
    names = [f'V{i:03d}' for i in range(51)]
    for name in names:
        ds.variables[name] = model.Variable(label=name, predicateType='int')
    with pytest.raises(ValueError, match='At most 50 fields'):
        query.QueryBuilder(ds).set_fields(*names)


def test_no_fields_raises(httpx_client_full_sync):
    ds = _state_query_dataset(httpx_client_full_sync)
    with pytest.raises(ValueError, match='No fields or group'):
        query.QueryBuilder(ds).set_geo_for('state', '*').query()


def test_ucgid_geography(httpx_client_full_sync):
    ds = _planning_dataset(httpx_client_full_sync)
    assert not ds.geography.has_default
    qb = query.QueryBuilder(ds).set_fields(
        'pct_US_Cit_Nat_ACSMOE_16_20').set_ucgid('0400000US36', '0400000US44')
    params = _request_url(qb).params
    assert params['ucgid'] == '0400000US36,0400000US44'
    assert 'for' not in params
    qb.set_geo_for('tract', '*')
    with pytest.raises(ValueError, match='Cannot combine a ucgid'):
        qb.query()


def test_descriptive_labels(httpx_client_full_sync, monkeypatch):
    ds = _state_query_dataset(httpx_client_full_sync, n_vars=2)
    calls = []
    monkeypatch.setattr(query, 'fetch', _fake_fetch({'36': {}}, calls))
    df = query.QueryBuilder(ds).set_fields('V000', 'V001').set_geo_for(
        'state', '36').set_descriptive().query()
    assert calls[0]['descriptive'] == 'true'
    assert df.attrs['labels'] == {
        'V000': 'label V000', 'V001': 'label V001', 'state': 'label state'}
    assert df.shape == (1, 3)


@pytest.mark.parametrize('special_values_as_na', [True, False])
def test_special_values(httpx_client_full_sync, monkeypatch,
                        special_values_as_na):
    ds = _as_program(_state_query_dataset(httpx_client_full_sync, n_vars=1), 'acs')
    monkeypatch.setattr(query, 'fetch', _fake_fetch(
        {'36': {'V000': '-666666666'}, '44': {'V000': '12'}}, []))
    df = query.QueryBuilder(
        ds, special_values_as_na=special_values_as_na,
    ).set_fields('V000').set_geo_for('state', '*').query()
    if special_values_as_na:
        assert df['V000'].isna().tolist() == [True, False]
    else:
        assert df['V000'].tolist() == [-666666666, 12]


@pytest.mark.parametrize(
    ('program', 'special_values_as_na', 'expected'),
    [
        # Only margins of error become 0; an estimate is still special.
        ('acs', True, ([None], [0])),
        # Without the conversion, every code stays as returned.
        ('acs', False, ([-555555555], [-555555555])),
        # The decennial census has no such code.
        ('dec', True, ([-555555555], [-555555555])),
    ])
def test_controlled_moe(httpx_client_full_sync, monkeypatch, program,
                        special_values_as_na, expected):
    ds = _as_program(_state_query_dataset(httpx_client_full_sync), program)
    ds.variables['X_001E'] = model.Variable(label='x', predicateType='int')
    monkeypatch.setattr(query, 'fetch', _fake_fetch(
        {'36': {'X_001E': '-555555555', 'X_001M': '-555555555'}}, []))
    df = query.QueryBuilder(
        ds, special_values_as_na=special_values_as_na,
    ).set_fields('X_001E', 'X_001M').set_geo_for('state', '36').query()
    actual = tuple(
        [None if pd.isna(value) else value for value in df[column]]
        for column in ('X_001E', 'X_001M'))
    assert actual == expected


def test_column_typing(httpx_client_full_sync, monkeypatch):
    ds = _state_query_dataset(httpx_client_full_sync)
    ds.variables['X_001E'] = model.Variable(label='x', predicateType='int')
    ds.variables['AGE'] = model.Variable(label='age', predicateType='int')
    monkeypatch.setattr(query, 'fetch', _fake_fetch(
        {'36': {'X_001E': '3', 'X_001M': '2', 'X_001EA': '(X)'}}, []))
    qb = query.QueryBuilder(ds).set_fields('X_001E', 'X_001M', 'X_001EA')
    df = qb.set_geo_for('state', '36').query()
    assert df['X_001E'].tolist() == [3]
    assert df['X_001M'].tolist() == [2]
    assert df['X_001EA'].tolist() == ['(X)']
    assert df['state'].tolist() == ['36']


def test_datetime_predicates():
    monthly = model.Variable(
        label='time', predicateType='datetime',
        datetime=model.VariableDatetime(year=True, month=True))
    for ok in ('2023', '2023-01', 2023, 'from 2022 to 2023',
               'from 2023-01', 'to 2023-06', 'from 2022-01 to 2023-06'):
        query._check_datetime_value('time', monthly, ok)
    for bad in ('in 2023', 'bogus', '23', 'from 2023 to', '2023-Q1'):
        with pytest.raises(ValueError):
            query._check_datetime_value('time', monthly, bad)
    with pytest.raises(TypeError):
        query._check_datetime_value('time', monthly, (2022, 2023))

    yearly = model.Variable(
        label='time', predicateType='datetime',
        datetime=model.VariableDatetime(year=True, quarter=True))
    query._check_datetime_value('time', yearly, '2023-Q2')
    with pytest.raises(ValueError, match='does not support months'):
        query._check_datetime_value('time', yearly, '2023-01')

    unknown = model.Variable(label='time', predicateType='datetime')
    query._check_datetime_value('time', unknown, '2023-Q2')


@pytest.mark.asyncio
async def test_aquery_chunked(httpx_client_full_async, monkeypatch):
    catalog = await wrappers.Catalog.aget_catalog(httpx_client_full_async)
    ds = filters.filter_datasets(
        catalog.dataset, vintage=2022, title='Planning')[1]
    await ds.aload()
    _set_geography(ds, {'state': [model.GeographyLevel(name='state')]})
    for i in range(60):
        ds.variables[f'V{i:03d}'] = model.Variable(label='v', predicateType='int')
    calls = []
    fake = _fake_fetch({'36': {}, '44': {}}, calls)

    async def afetch(**kwargs):
        return fake(**kwargs)

    monkeypatch.setattr(query, 'afetch', afetch)
    df = await query.QueryBuilder(ds).set_fields(
        *[f'V{i:03d}' for i in range(60)]).set_geo_for('state', '*').aquery()
    assert len(calls) == 2
    assert df.shape == (2, 61)


def test_required_for_means_geography(httpx_client_full_sync):
    ds = _planning_dataset(httpx_client_full_sync)
    ds.variables['for'] = ds.variables['for'].model_copy(update={'required': 'true'})
    _set_geography(ds, {'state': [model.GeographyLevel(name='state')]},
                   has_default=True)
    qb = query.QueryBuilder(ds).set_fields('pct_US_Cit_Nat_ACSMOE_16_20')
    with pytest.raises(ValueError, match='use set_geo_for or set_ucgid'):
        qb.query()
    assert _request_url(qb.set_geo_for('state', '*')).params['for'] == 'state:*'
    assert 'for' not in _request_url(
        query.QueryBuilder(ds).set_fields('pct_US_Cit_Nat_ACSMOE_16_20')
        .set_ucgid('0400000US36')).params


def test_set_fields_with_annotations(httpx_client_full_sync, monkeypatch):
    ds = _as_program(_state_query_dataset(httpx_client_full_sync), 'acs')
    ds.variables['X_001E'] = model.Variable(
        label='x', predicateType='int',
        attributes='X_001EA,X_001M,X_001MA')
    ds.variables['Y_001E'] = model.Variable(label='y', predicateType='int')
    qb = query.QueryBuilder(ds).set_fields(
        'X_001E', 'X_001M', 'Y_001E', 'X_001MA', annotations=True)
    # Annotations follow their fields; one requested explicitly keeps its
    # place and isn't repeated; none for Y (no attributes).
    assert qb.fields == ['X_001E', 'X_001EA', 'X_001M', 'Y_001E', 'X_001MA']
    assert query.QueryBuilder(ds).set_fields('X_001E').fields == ['X_001E']

    monkeypatch.setattr(query, 'fetch', _fake_fetch(
        {'36': {'X_001E': '-666666666', 'X_001EA': '-',
                'X_001M': '-222222222', 'X_001MA': '**'}}, []))
    df = qb.set_geo_for('state', '36').query()
    row = df.iloc[0]
    assert pd.isna(row['X_001E']) and row['X_001EA'] == '-'
    assert pd.isna(row['X_001M']) and row['X_001MA'] == '**'


def test_set_fields_rejects_duplicates(httpx_client_full_sync):
    ds = _state_query_dataset(httpx_client_full_sync, n_vars=2)
    with pytest.raises(ValueError, match=r"more than once: \['V000'\]"):
        query.QueryBuilder(ds).set_fields('V000', 'V001', 'V000')


ALL_ACS_CODES = ['-666666666', '-999999999', '-888888888',
                 '-222222222', '-333333333', '-555555555']


@pytest.mark.parametrize(('program', 'expected_na'), [
    ('acs', ALL_ACS_CODES),
    ('dec', ['-666666666']),
    ('pdb', []),
])
def test_special_values_by_program(httpx_client_full_sync, monkeypatch,
                                   program, expected_na):
    ds = _as_program(_state_query_dataset(httpx_client_full_sync, n_vars=1),
                     program)
    rows = {f'{i:02d}': {'V000': code} for i, code in enumerate(ALL_ACS_CODES)}
    monkeypatch.setattr(query, 'fetch', _fake_fetch(rows, []))
    df = query.QueryBuilder(ds).set_fields('V000').set_geo_for(
        'state', '*').query()
    converted = [code for code, value in zip(ALL_ACS_CODES, df['V000'], strict=True)
                 if pd.isna(value)]
    assert converted == expected_na


def test_special_values_lookup(httpx_client_full_sync, monkeypatch):
    ds = _as_program(_planning_dataset(httpx_client_full_sync), 'acs')
    values = sv.special_values(ds)
    assert sorted(values) == sorted(int(code) for code in ALL_ACS_CODES)
    assert values[-555555555].annotation == '*****'
    assert 'treated as zero' in values[-555555555].meaning

    # Other programs can be added.
    _as_program(ds, 'pdb')
    assert sv.special_values(ds) == {}
    monkeypatch.setitem(sv.SPECIAL_VALUES_BY_PROGRAM, 'pdb',
                        (sv.SpecialValue(-1, 'x', 'test'),))
    assert list(sv.special_values(ds)) == [-1]


@pytest.mark.parametrize('udata_httpx_client_sync',
                         ('query-results-tabulated-weighted',),
                         indirect=True)
def test_no_special_values_for_microdata(udata_httpx_client_sync):
    ds = _as_program(_udata_dataset(udata_httpx_client_sync), 'acs')
    assert ds.c_isMicrodata
    assert sv.special_values(ds) == {}


def _tract_query(ds):
    return query.QueryBuilder(ds).set_geo_for('tract', '*').add_geo_in('state', '36')


def test_fields_overlapping_group_rejected(httpx_client_full_sync):
    ds = _planning_dataset(httpx_client_full_sync)
    assert 'B17015_001E' in ds.groups['B17015'].variables
    qb = _tract_query(ds).set_group('B17015').set_fields('NAME', 'B17015_001E')
    with pytest.raises(ValueError, match=r"also in group B17015: \['B17015_001E'\]"):
        qb._prepare_fetch_args()
    # Fields outside the group are fine.
    [args] = _tract_query(ds).set_group('B17015').set_fields(
        'NAME')._prepare_fetch_args()
    assert args['params']['get'] == 'NAME,group(B17015)'


@pytest.mark.asyncio
async def test_fields_overlapping_group_rejected_async(httpx_client_full_async):
    catalog = await wrappers.Catalog.aget_catalog(httpx_client_full_async)
    ds = filters.filter_datasets(
        catalog.dataset, vintage=2022, title='Planning')[1]
    await ds.aload()
    qb = _tract_query(ds).set_group('B17015').set_fields('B17015_001E')
    # aquery loads the group's variables itself, so this is the overlap
    # error rather than "not loaded".
    with pytest.raises(ValueError, match='also in group B17015'):
        await qb.aquery()


def test_query_records_geography_columns(httpx_client_full_sync, monkeypatch):
    ds = _state_query_dataset(httpx_client_full_sync, n_vars=1)
    monkeypatch.setattr(query, 'fetch', _fake_fetch({'36': {'V000': '1'}}, []))
    df = query.QueryBuilder(ds).set_fields('V000').set_geo_for('state', '*').query()
    assert df.attrs['geography'] == ['state']
    assert df.attrs['level'] == 'state'
    assert df.attrs['dataset'] == '/'.join(ds.c_dataset)
    assert df.attrs['vintage'] == ds.c_vintage


# ---------------------------------------------------------------------------
# set_geo_within
# ---------------------------------------------------------------------------

class _GeoFilteringTransport(httpx.BaseTransport):
    """Answers data queries with the sample tracts the query's `for`
    and `in` clauses select, as the API would.
    """

    def __init__(self, inner):
        self.inner = inner

    def handle_request(self, request):
        response = self.inner.handle_request(request)
        params = request.url.params
        if 'for' not in params:
            return response
        rows = json.loads(response.content)
        header = rows[0]
        wanted = dict(clause.split(':') for clause in
                      params.get('in', '').split(' ') if clause)
        level, codes = params['for'].split(':')
        wanted[level] = codes
        keep = [row for row in rows[1:]
                if all(codes == '*' or row[header.index(name)]
                       in codes.split(',')
                       for name, codes in wanted.items())]
        return httpx.Response(200, json=[header, *keep])


class _AsyncGeoFilteringTransport(httpx.AsyncBaseTransport):
    def __init__(self, inner):
        self.sync = _GeoFilteringTransport(inner)

    async def handle_async_request(self, request):
        return self.sync.handle_request(request)


@pytest.fixture
def geo_filtering_client(httpx_transport_full_sync):
    return make_client(
        transport=_GeoFilteringTransport(httpx_transport_full_sync))


@pytest.fixture
def ageo_filtering_client(httpx_transport_full_sync):
    return make_client(
        sync=False,
        transport=_AsyncGeoFilteringTransport(httpx_transport_full_sync))


@pytest.fixture
def fake_contained_within(monkeypatch):
    """Stub out uscensus.geo.contained_within, recording its calls."""
    calls = []
    inside = pd.DataFrame({
        'GEOID': ['36001000100', '36005000200', '36005000100'],
        'NAME': '', 'WITHIN': '3651000', 'SHARE': [1.0, 0.75, 0.5]})

    def fake(client, level, within, *geoids, vintage, min_share,
             dataset=None):
        calls.append((level, within, geoids, vintage, min_share))
        return inside

    async def afake(client, *args, **kwargs):
        return fake(client, *args, **kwargs)

    monkeypatch.setattr(query, 'contained_within', fake)
    monkeypatch.setattr(query, 'acontained_within', afake)
    return calls


def test_set_geo_within(geo_filtering_client, fake_contained_within):
    ds = _planning_dataset(geo_filtering_client)
    df = (query.QueryBuilder(ds)
          .set_fields('pct_US_Cit_Nat_ACSMOE_16_20')
          .set_geo_within('tract', 'place', '3651000', min_share=0.4)
          .query())
    assert fake_contained_within == [
        ('tract', 'place', ('3651000',), 2022, 0.4)]
    assert df[['county', 'tract', 'SHARE']].values.tolist() == [
        ['001', '000100', 1.0], ['005', '000100', 0.5],
        ['005', '000200', 0.75]]
    assert list(df.columns) == ['pct_US_Cit_Nat_ACSMOE_16_20', 'state',
                                'county', 'tract', 'WITHIN', 'SHARE']
    assert df.attrs['geography'] == ['state', 'county', 'tract']
    assert df.attrs['level'] == 'tract'


def test_set_geo_within_zcta_alias(httpx_client_full_sync,
                                   fake_contained_within):
    ds = _planning_dataset(httpx_client_full_sync)
    builder = query.QueryBuilder(ds).set_geo_within('tract', 'zcta', '02901')
    assert builder.within.within == 'zip code tabulation area'


def test_set_geo_within_requests(httpx_client_full_sync,
                                 fake_contained_within):
    ds = _planning_dataset(httpx_client_full_sync)
    builder = (query.QueryBuilder(ds)
               .set_fields('pct_US_Cit_Nat_ACSMOE_16_20')
               .set_geo_within('tract', 'place', '3651000'))
    inside = query.contained_within(None, 'tract', 'place', '3651000',
                                     vintage=2022, min_share=0.5)
    params = [b._prepare_fetch_args()[0]['params']
              for b in builder._within_builders(inside)]
    # One request for both counties' tracts, filtered when joined.
    assert [(p['for'], p['in']) for p in params] == [
        ('tract:*', 'state:36 county:001,005')]
    # The original builder is unchanged.
    assert builder.geo_for_level == '' and builder.geo_in == {}


@pytest.mark.asyncio
async def test_set_geo_within_async(ageo_filtering_client,
                                    fake_contained_within):
    catalog = await wrappers.Catalog.aget_catalog(ageo_filtering_client)
    ds = filters.filter_datasets(
        catalog.dataset, vintage=2022, title='Planning')[1]
    await ds.aload()
    df = await (query.QueryBuilder(ds)
                .set_fields('pct_US_Cit_Nat_ACSMOE_16_20')
                .set_geo_within('tract', 'place', '3651000')
                .aquery())
    assert (df['county'] + df['tract']).tolist() == [
        '001000100', '005000100', '005000200']
    assert df.attrs['level'] == 'tract'


def test_set_geo_within_nothing_inside(httpx_client_full_sync, monkeypatch):
    monkeypatch.setattr(
        query, 'contained_within', lambda *args, **kwargs:
        pd.DataFrame(columns=['GEOID', 'NAME', 'WITHIN', 'SHARE']))
    ds = _planning_dataset(httpx_client_full_sync)
    df = (query.QueryBuilder(ds)
          .set_fields('pct_US_Cit_Nat_ACSMOE_16_20')
          .set_geo_within('tract', 'place', '3651000')
          .query())
    assert df.empty
    assert list(df.columns) == ['pct_US_Cit_Nat_ACSMOE_16_20', 'state',
                                'county', 'tract', 'WITHIN', 'SHARE']


def test_set_geo_within_invalid(httpx_client_full_sync,
                                fake_contained_within):
    ds = _planning_dataset(httpx_client_full_sync)
    builder = query.QueryBuilder(ds).set_fields('pct_US_Cit_Nat_ACSMOE_16_20')
    with pytest.raises(ValueError, match='Invalid geography "place"'):
        builder.set_geo_within('place', 'county', '36061')
    with pytest.raises(ValueError, match='Unsupported geography'):
        builder.set_geo_within('tract', 'city', '3651000')
    with pytest.raises(ValueError, match='min_share'):
        builder.set_geo_within('tract', 'place', '3651000', min_share=2)
    builder.set_geo_within('tract', 'place', '3651000').set_geo_for(
        'tract', '*')
    with pytest.raises(ValueError, match='replaces set_geo_for'):
        builder.query()


# ---------------------------------------------------------------------------
# with_geometry
# ---------------------------------------------------------------------------

@pytest.fixture
def fake_with_geometry(monkeypatch):
    """Stub out uscensus.geo.with_geometry, recording its calls."""
    calls = []

    def fake(client, data, *, vintage, simplify):
        calls.append((len(data), vintage, simplify))
        return data.assign(geometry='shape')

    async def afake(client, data, **kwargs):
        return fake(client, data, **kwargs)

    monkeypatch.setattr(query, 'with_geometry', fake)
    monkeypatch.setattr(query, 'awith_geometry', afake)
    return calls


def test_with_geometry(httpx_client_full_sync, fake_with_geometry):
    ds = _planning_dataset(httpx_client_full_sync)
    df = (query.QueryBuilder(ds)
          .set_fields('pct_US_Cit_Nat_ACSMOE_16_20')
          .set_geo_for('tract', '*')
          .add_geo_in('state', '36')
          .with_geometry(simplify=0.01)
          .query())
    assert fake_with_geometry == [(5411, None, 0.01)]
    assert (df['geometry'] == 'shape').all()


def test_with_geometry_after_set_geo_within(
        geo_filtering_client, fake_contained_within, fake_with_geometry):
    ds = _planning_dataset(geo_filtering_client)
    df = (query.QueryBuilder(ds)
          .set_fields('pct_US_Cit_Nat_ACSMOE_16_20')
          .set_geo_within('tract', 'place', '3651000', vintage=2020)
          .with_geometry()
          .query())
    # Once, for the joined result, with set_geo_within's vintage.
    assert fake_with_geometry == [(3, 2020, None)]
    assert list(df.columns[-3:]) == ['WITHIN', 'SHARE', 'geometry']


@pytest.mark.asyncio
async def test_with_geometry_async(ageo_filtering_client, fake_with_geometry):
    catalog = await wrappers.Catalog.aget_catalog(ageo_filtering_client)
    ds = filters.filter_datasets(
        catalog.dataset, vintage=2022, title='Planning')[1]
    await ds.aload()
    df = await (query.QueryBuilder(ds)
                .set_fields('pct_US_Cit_Nat_ACSMOE_16_20')
                .set_geo_for('tract', '*')
                .add_geo_in('state', '36')
                .add_geo_in('county', '001')
                .with_geometry()
                .aquery())
    assert fake_with_geometry == [(len(df), None, None)]
    assert 'geometry' in df.columns


# ---------------------------------------------------------------------------
# Validation and edge cases
# ---------------------------------------------------------------------------

def test_query_builder_needs_api_url(httpx_client_full_sync):
    ds = _planning_dataset(httpx_client_full_sync)
    ds.__dict__['api_url'] = ''
    with pytest.raises(ValueError, match='No API URL'):
        query.QueryBuilder(ds)


def test_wildcard_with_other_values_raises(httpx_client_full_sync):
    qb = query.QueryBuilder(_planning_dataset(httpx_client_full_sync))
    with pytest.raises(ValueError, match='wildcard "for"'):
        qb.set_geo_for('tract', '*', '000100')
    with pytest.raises(ValueError, match='wildcard "in"'):
        qb.add_geo_in('state', '*', '36')


def test_predicate_types_checked(httpx_client_full_sync):
    ds = _planning_dataset(httpx_client_full_sync)
    ds.variables['F'] = model.Variable(label='f', predicateType='float')
    ds.variables['U'] = model.Variable(label='u', predicateType='ucgid')
    ds.variables['T'] = model.Variable(label='t', predicateType='datetime')
    qb = query.QueryBuilder(ds)
    with pytest.raises(TypeError, match='requires float values'):
        qb.add_predicate('F', 'x')
    with pytest.raises(TypeError, match='requires UCGID values'):
        qb.add_predicate('U', (1, 2))
    with pytest.raises(ValueError):
        qb.add_predicate('T', 'bogus')
    qb.add_predicate('F', 1.5).add_predicate('T', '2023', 'from 2020 to 2021')
    assert qb.predicates == {'F': [1.5], 'T': ['2023', 'from 2020 to 2021']}


def _county_query(ds, levels):
    _set_geography(ds, levels)
    return query.QueryBuilder(ds).set_fields('pct_US_Cit_Nat_ACSMOE_16_20')


@pytest.mark.parametrize('geo_for, geo_in, message', [
    (('county', '001'), [('state', '*')], 'Unexpected wildcard'),
    (('county', '001'), [('state', '36', '44')], 'Multiple "in"'),
    (('tract', '*'), [('state', '36', '44'), ('county', '001')],
     'below multi-valued level'),
    (('tract', '*'), [('state', '*'), ('county', '001')],
     'below level with wildcard'),
])
def test_geo_combinations_checked(httpx_client_full_sync, geo_for, geo_in,
                                  message):
    qb = _county_query(_planning_dataset(httpx_client_full_sync), {
        'county': [model.GeographyLevel(name='county', requires=['state'])],
        'tract': [model.GeographyLevel(name='tract',
                                       requires=['state', 'county'],
                                       wildcard=['state', 'county'])],
    })
    qb.set_geo_for(*geo_for)
    for level in geo_in:
        qb.add_geo_in(*level)
    with pytest.raises(ValueError, match=message):
        qb._validate_geo()


@pytest.mark.parametrize('udata_httpx_client_sync',
                         ('query-results-tabulated-weighted',),
                         indirect=True)
def test_microdata_weight_requested(udata_httpx_client_sync):
    ds = _udata_dataset(udata_httpx_client_sync)
    qb = query.QueryBuilder(ds).set_fields('A_AGE', 'A_FNLWGT')
    assert qb.fields == ['A_AGE', 'A_FNLWGT']


def test_set_geo_within_needs_a_vintage(httpx_client_full_sync,
                                        fake_contained_within):
    ds = _planning_dataset(httpx_client_full_sync)
    ds._model = ds._model.model_copy(update={'c_vintage': None})
    builder = query.QueryBuilder(ds)
    with pytest.raises(ValueError, match='no vintage'):
        builder.set_geo_within('tract', 'place', '3651000')
    builder.set_geo_within('tract', 'place', '3651000', vintage=2020)
    assert builder.within.vintage == 2020


def test_no_content_with_default_geography(httpx_client_full_sync,
                                           monkeypatch):
    ds = _planning_dataset(httpx_client_full_sync)
    _set_geography(ds, {}, has_default=True)
    monkeypatch.setattr(query, 'fetch', lambda **kwargs: httpx.Response(204))
    df = query.QueryBuilder(ds).set_fields(
        'pct_US_Cit_Nat_ACSMOE_16_20').query()
    assert df.empty
    assert list(df.columns) == ['pct_US_Cit_Nat_ACSMOE_16_20']


def test_combine_needs_shared_columns(httpx_client_full_sync):
    qb = query.QueryBuilder(_planning_dataset(httpx_client_full_sync))
    qb.fields = ['A', 'B']
    with pytest.raises(ValueError, match='No shared columns'):
        qb._combine([pd.DataFrame({'A': [1]}), pd.DataFrame({'B': [2]})])


@pytest.mark.parametrize('udata_httpx_client_sync',
                         ('query-results-tabulated-weighted',),
                         indirect=True)
def test_tabulation_no_content(udata_httpx_client_sync, monkeypatch):
    ds = _udata_dataset(udata_httpx_client_sync)
    monkeypatch.setattr(query, 'fetch', lambda **kwargs: httpx.Response(204))
    df = query.TabulationQueryBuilder(ds).set_rows('A_MARITL').query()
    assert df.empty


@pytest.mark.parametrize('udata_httpx_client_sync',
                         ('query-results-tabulated-weighted',),
                         indirect=True)
def test_tabulation_rows_cols_and_recodes_checked(udata_httpx_client_sync):
    ds = _udata_dataset(udata_httpx_client_sync)
    tqb = query.TabulationQueryBuilder(ds)
    with pytest.raises(ValueError, match='At least one of col or row'):
        tqb._make_params()
    tqb.add_recode('UNTYPE', 'A_UNTYPE', [-1], [query.RecodeRange(mn=1, mx=5)])
    tqb.set_cols('A_LFSR')
    with pytest.raises(ValueError, match='Unused recode "UNTYPE"'):
        tqb._make_params()
    # A recode can be a row.
    tqb.set_rows('UNTYPE')
    assert 'recode UNTYPE' in tqb._make_params()


def test_recode_values_checked():
    plain = model.Variable(label='any')
    assert query._check_valid_recode_values('ANY', plain, [[1.5]])
    coded = model.Variable(
        label='coded',
        values=model.VariableValues(item={'1': 'One'}))
    with pytest.raises(TypeError, match='Unexpected recode value type: float'):
        query._check_valid_recode_values('CODED', coded, [[1.5]])


def test_value_helpers():
    assert query._format_predicate_values([(1, 5), 'x', 3]) == '1:5,x,3'
    assert not query._all_numeric([None], int)
    assert query._as_number(True) is None
    assert query._as_number(None) is None
    assert query._as_number('2.5') == 2.5
    assert query._base_field('pct_X_2016to2020_16SS') == 'pct_X_2020_16E'


def test_annotations_skip_unknown_fields(httpx_client_full_sync):
    ds = _planning_dataset(httpx_client_full_sync)
    assert query._with_annotations(ds, ['UNKNOWN']) == ['UNKNOWN']
