"""The Census Data API (https://www.census.gov/data/developers/data-sets.html).

1. Get the catalog of datasets with `Catalog.get_catalog`, and find a
   dataset with `Catalog.search` or `filter_datasets`.
2. Find what to request with `Dataset.search_groups` and
   `Dataset.search_variables`, or look through `Dataset.groups`,
   `Dataset.variables` and `Dataset.geography`.
3. Build and run the query with `QueryBuilder` (or
   `TabulationQueryBuilder` for microdata tabulations).
4. Test differences between ACS estimates, and compute margins of
   error for estimates derived from them (sums, proportions, ratios),
   with `uscensus.data.moe`.

```python
client = make_client(cache='census-cache.db', key=api_key)
catalog = Catalog.get_catalog(client)
acs = catalog.search('acs 5-year detailed tables', vintage=2023).dataset.iloc[0]
acs.search_variables('median household income')
income = (QueryBuilder(acs)
          .set_fields('NAME', 'B19013_001E')
          .set_geo_for('county', '*')
          .add_geo_in('state', '36')
          .query())
```

With an async client, use `Catalog.aget_catalog`,
`await dataset.aload()` before searching or building queries, and
`aquery`.
"""
from uscensus.data.filters import filter_datasets
from uscensus.data.moe import (
    coefficient_of_variation,
    confidence_interval,
    difference_z_score,
    moe_percent_change,
    moe_product,
    moe_proportion,
    moe_ratio,
    moe_sum,
    period_overlap,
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
from uscensus.data.search import search_variables_across
from uscensus.data.specialvalues import SpecialValue, special_values
from uscensus.data.wrappers import Catalog, Dataset, Group

__all__ = [
    'Catalog',
    'Dataset',
    'Group',
    'NoMatchingGeoLevelError',
    'QueryBuilder',
    'RecodeRange',
    'SpecialValue',
    'TabulationQueryBuilder',
    'coefficient_of_variation',
    'confidence_interval',
    'difference_z_score',
    'filter_datasets',
    'moe_percent_change',
    'moe_product',
    'moe_proportion',
    'moe_ratio',
    'moe_sum',
    'period_overlap',
    'rescale_moe',
    'search_variables_across',
    'significant_difference',
    'special_values',
    'standard_error',
]
