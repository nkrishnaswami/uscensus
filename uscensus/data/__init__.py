"""The Census Data API (https://www.census.gov/data/developers/data-sets.html).

1. Get a dataset by its path and year with `get_dataset`; or get the
   catalog of datasets with `Catalog.get_catalog`, and find one with
   `Catalog.search` or `filter_datasets`.
2. Find what to request with `Dataset.search_groups` and
   `Dataset.search_variables`, or look through `Dataset.groups`,
   `Dataset.variables` and `Dataset.geography`.
3. Build and run the query with `QueryBuilder` (or
   `TabulationQueryBuilder` for microdata tabulations, whose
   `with_moe` adds margins of error for the ACS PUMS).
4. Test differences between ACS estimates, and compute margins of
   error for estimates derived from them (sums, proportions, ratios),
   with `uscensus.data.moe`; or exact ones, for some tables of 5-year
   estimates, with `uscensus.data.replicates`.
5. Convert dollar estimates of different vintages to the same year's
   dollars with `uscensus.data.inflation`.
6. Follow a table's variables across vintages, whose IDs change, with
   `variable_history` (`uscensus.data.history`), and query each vintage
   with the same column names with `variable_renames`.

```python
client = make_client(key=api_key)
catalog = Catalog.get_catalog(client)
acs = catalog.search('acs 5-year detailed tables', vintage=2023).dataset.iloc[0]
acs.search_variables('median household income')
income = (QueryBuilder(acs)
          .set_fields('NAME', 'B19013_001E')
          .set_geo_for('county', '*')
          .add_geo_in('state', '36')
          .query())
```

With an async client, use `aget_dataset`, or `Catalog.aget_catalog` and
`await dataset.aload()` before searching or building queries; and
`aquery`.
"""
from uscensus.data.filters import filter_datasets
from uscensus.data.history import (
    avariable_history,
    variable_history,
    variable_renames,
)
from uscensus.data.inflation import (
    C_CPI_U,
    CPI_U,
    R_CPI_U_RS,
    BLSError,
    adjust_for_inflation,
    aget_cpi,
    get_cpi,
    inflation_factor,
)
from uscensus.data.moe import (
    coefficient_of_variation,
    confidence_interval,
    difference_p_value,
    difference_z_score,
    moe_percent_change,
    moe_product,
    moe_proportion,
    moe_ratio,
    moe_sum,
    period_overlap,
    replicate_moe,
    rescale_moe,
    significant_difference,
    standard_error,
)
from uscensus.data.query import (
    NoMatchingGeoLevelError,
    QueryBuilder,
    RecodeRange,
    TabulationQueryBuilder,
)
from uscensus.data.replicates import (
    aget_variance_replicates,
    combine_replicates,
    get_variance_replicates,
    replicate_ratio,
)
from uscensus.data.search import search_variables_across
from uscensus.data.specialvalues import SpecialValue, special_values
from uscensus.data.wrappers import Catalog, Dataset, Group, aget_dataset, get_dataset

__all__ = [
    'CPI_U',
    'C_CPI_U',
    'R_CPI_U_RS',
    'BLSError',
    'Catalog',
    'Dataset',
    'Group',
    'NoMatchingGeoLevelError',
    'QueryBuilder',
    'RecodeRange',
    'SpecialValue',
    'TabulationQueryBuilder',
    'adjust_for_inflation',
    'aget_cpi',
    'aget_dataset',
    'aget_variance_replicates',
    'avariable_history',
    'coefficient_of_variation',
    'combine_replicates',
    'confidence_interval',
    'difference_p_value',
    'difference_z_score',
    'filter_datasets',
    'get_cpi',
    'get_dataset',
    'get_variance_replicates',
    'inflation_factor',
    'moe_percent_change',
    'moe_product',
    'moe_proportion',
    'moe_ratio',
    'moe_sum',
    'period_overlap',
    'replicate_moe',
    'replicate_ratio',
    'rescale_moe',
    'search_variables_across',
    'significant_difference',
    'special_values',
    'standard_error',
    'variable_history',
    'variable_renames',
]
