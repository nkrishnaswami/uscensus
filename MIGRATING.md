# Upgrading from 0.2.x to 1.0

Version 1.0 replaces most of the interface of version 0.2. Versions 0.3.0
to 1.0.0 were not published to PyPI, so an installation from PyPI moves
directly from 0.2.4 to 1.0.1 or later. This guide describes that upgrade
task by task. [CHANGELOG.md](https://github.com/nkrishnaswami/uscensus/blob/main/CHANGELOG.md)
lists the changes in each intermediate version, including names that
existed only in those versions.

## Requirements

- Python 3.11 or later. Version 0.2.4 also supported Python 2.
- HTTP requests use [httpx](https://www.python-httpx.org/) instead of
  requests.
- Census Data API queries require an API key, which you can request at
  https://api.census.gov/data/key_signup.html.
- Maps require the optional `maps` extra: `pip install "uscensus[maps]"`.

## Imports

The top-level `uscensus` module no longer exports anything. Import each
name from its module:

| 0.2.4 | 1.0 |
|---|---|
| `from uscensus import DiscoveryInterface` | `from uscensus.data import Catalog, QueryBuilder` (see below) |
| `from uscensus import CensusBulkGeocoder` | `from uscensus.geocode import CensusBulkGeocoder` |
| `from uscensus import get_state_codes` | `from uscensus.geo import get_state_codes` |
| `from uscensus import CensusError` | `from uscensus.util import CensusError` |
| `from uscensus import NopCache, SqlAlchemyCache`, `from uscensus.util import DBAPICache` | `from uscensus.util import make_client` (see below) |
| `from uscensus.util import fetchjson, condget` | `from uscensus.util import fetch` |
| `from uscensus import DBError` | Removed; see [Errors](#errors). |

## Clients, keys and caching

In version 0.2.4, the API key and a cache object were passed to
`DiscoveryInterface`, and requests were made with a `requests.Session`.
In version 1.0, a single client from `make_client` holds the key and the
cache, and every function that makes requests takes that client as its
first argument.

```python
# 0.2.4
di = DiscoveryInterface(key, SqlAlchemyCache('sqlite:///census.db'))

# 1.0
from uscensus.util import make_client

client = make_client(key=key, cache='census-cache.db')
```

| 0.2.4 | 1.0 |
|---|---|
| `NopCache()` | `make_client(key=key)` (no cache is the default) |
| `SqlAlchemyCache('sqlite:///census.db')` | `make_client(key=key, cache='census-cache.db')` |
| `DBAPICache(sqlite3, ...)` | `make_client(key=key, cache='census-cache.db')` |
| `timeout=datetime.timedelta(days=7)` | `make_client(..., cache_days=7)` |
| `session=requests.Session()` | The client from `make_client` |
| `fetchjson(url, cache, session, params=...)` | `fetch(client, url, params=...).json()` |

The cache is now an SQLite file (or `':memory:'` for a cache that lasts
as long as the client). Version 1.0 does not read cache files from
version 0.2.4. Delete them: version 0.2.4 stored each request's full
address, so a cache passed to a query contains your API key. Version
1.0 never stores the key.

For asynchronous code, `make_client(..., sync=False)` returns an
`httpx.AsyncClient`, and each operation has a form whose name begins
with `a` (for example, `Catalog.aget_catalog` and `QueryBuilder.aquery`).

## Finding datasets

```python
# 0.2.4
di.search('title: income')
acs = di['2019/acs/acs5']

# 1.0
from uscensus.data import Catalog

catalog = Catalog.get_catalog(client)
catalog.search('american community survey 5-year detailed tables', vintage=2019)
acs = Catalog.get_catalog(client, catalog_subpath='2019/acs/acs5').dataset[0]
```

- `Catalog.search` ranks datasets by their title, API path and
  description, and returns a DataFrame whose `dataset` column holds the
  datasets. It takes plain words; the field prefixes and Boolean
  operators of version 0.2.4 (`title:`, `AND`, `OR`) are not supported.
  Use `vintage=` and `latest=True` to narrow the results.
- `filter_datasets(catalog.dataset, ...)` selects datasets by exact
  criteria, such as vintage, title or tag.
- `DiscoveryInterface(key, cache, vintage=2019)` corresponds to
  `Catalog.get_catalog(client, catalog_subpath='2019')`.

## Dataset metadata

`CensusDataEndpoint` is replaced by `Dataset`, whose metadata is
fetched when first used:

| 0.2.4 (`CensusDataEndpoint`) | 1.0 (`Dataset`) |
|---|---|
| `title`, `description`, `tags` | Unchanged |
| `keywords` | `keyword` |
| `dataset` (a tuple) | `c_dataset` (a list) |
| `vintage` | `c_vintage` |
| `endpoint` | `api_url` |
| `id`, e.g. `'2019/acs/acs5'` | `api_url.removeprefix('https://api.census.gov/data/')` |
| `variables` (a DataFrame) | `variables`, a dict of variable objects: `acs.variables['B19013_001E'].label` |
| `groups` (a DataFrame) | `groups`, a dict of `Group` objects, each with `description` and `variables` |
| `geographies` (a DataFrame) | `geography`; `geography.levels` maps each level to its requirements |
| `concepts` | `{v.concept for v in acs.variables.values()}` |
| `searchVariables(query)` | `search_variables(query)`; see also `search_groups` and `search_variables_across` |

To obtain the variables as a DataFrame, as in version 0.2.4:

```python
import pandas as pd

variables = pd.DataFrame({name: v.model_dump() for name, v in acs.variables.items()}).T
```

## Querying data

Calling an endpoint is replaced by `QueryBuilder`, which checks the
fields and geography against the dataset's metadata before it sends the
request:

```python
# 0.2.4
income = acs(['NAME', 'B19013_001E'], {'county': '*'}, geo_in={'state': '36'})
poverty = acs([], {'state': '36'}, groups=['B17015'])

# 1.0
from uscensus.data import QueryBuilder

income = (QueryBuilder(acs)
          .set_fields('NAME', 'B19013_001E')
          .set_geo_for('county', '*')
          .add_geo_in('state', '36')
          .query())
poverty = QueryBuilder(acs).set_group('B17015').set_geo_for('state', '36').query()
```

- Each enclosing geography is a separate `add_geo_in` call, in place of
  a dictionary with several entries.
- A query requests at most one group. For several groups, run one query
  for each and join the results.
- More than 50 fields are split across several requests automatically.
- `TabulationQueryBuilder` builds microdata tabulations, which version
  0.2.4 did not support.

The results differ from those of version 0.2.4:

- **Special values are missing values.** Codes such as `-666666666`,
  which the American Community Survey uses for estimates that could not
  be computed, become NaN, so that they do not distort calculations.
  Pass `QueryBuilder(acs, special_values_as_na=False)` to keep them.
- **Every known variable is numeric where its metadata says so**, not
  only the requested fields.
- **Each result describes itself** in `df.attrs`: the geography columns
  (`'geography'`), level, dataset and vintage.

## State codes

`get_state_codes` now takes the client and reads the Census Bureau's
cartographic boundary files (2025 by default; pass `vintage=` to choose
another year). Its columns are renamed:

| 0.2.4 | 1.0 |
|---|---|
| `FIPS` | `STATEFP` |
| `USPS` | `STUSPS` |
| `Name` | `NAME` |
| `GNSID` | `STATENS` |

```python
states = get_state_codes(client).rename(columns={
    'STATEFP': 'FIPS', 'STUSPS': 'USPS', 'NAME': 'Name', 'STATENS': 'GNSID'})
```

`STATEFP` and `STATENS` are strings with leading zeros, rather than
numbers. `get_county_codes` provides the corresponding table for
counties.

## Bulk geocoder

`CensusBulkGeocoder` takes the same constructor arguments as before,
plus `timeout`. The other changes are:

| 0.2.4 | 1.0 |
|---|---|
| `FilePersister(tempOut=..., finalOut=...)` | `FilePersister(chunk_template=..., path=...)` (positional arguments are unchanged) |
| A custom persister's `persistTemp`, `persistFinal` | Subclass `Persister` and implement `save_chunk` and `finish` |
| `geocode_cols(..., zip5=...)` | `geocode_cols(..., zip_code=...)` |

The result columns are renamed to match those of the single-address
geocoder. To restore the previous names:

```python
results = results.rename(columns={
    'KEY': 'Key', 'INPUT_ADDRESS': 'In.Address', 'MATCH_STATUS': 'Match',
    'MATCH_TYPE': 'Exact', 'MATCHED_ADDRESS': 'Geo.Address',
    'LON_LAT': 'Geo.Lon.Lat', 'TIGER_LINE_ID': 'Geo.TIGER.LineID',
    'SIDE': 'Geo.TIGER.Side', 'STATE': 'Geo.FIPS.State',
    'COUNTY': 'Geo.FIPS.County', 'TRACT': 'Geo.Tract', 'BLOCK': 'Geo.Block',
})
```

The geocoder also behaves differently:

- The blocking methods (`geocode_rows`, `geocode_cols`, `geocode_df`)
  work in Jupyter notebooks. Asynchronous forms are named
  `ageocode_rows`, `ageocode_cols` and `ageocode_df`.
- A chunk of addresses that still fails after its retries raises an
  error, rather than being omitted from the results.
- `to_geodataframe` reads the `LON_LAT` column, which is also the
  column to pass to `parse_lonlat`.

## Errors

Every error about a Census service is a `CensusError`, imported from
`uscensus.util`:

| Situation | 0.2.4 | 1.0 |
|---|---|---|
| The server returned an error | `requests.HTTPError` | `CensusHTTPError` |
| The connection failed or timed out | `requests.ConnectionError`, `requests.Timeout` | `CensusConnectionError` |
| The API key is missing or invalid | An unclear parsing error | `CensusKeyError` |
| A database error | `DBError` | Not applicable; removed |

Mistakes in arguments, such as an unknown variable or geography, raise
`ValueError` or `TypeError` before any request is sent.

## Removed without a replacement

- `DBAPIQueryHelper`, `ensuretext` and `DBError`.
- The text indexes (`TextIndex` and its Whoosh, MongoDB and SQLite
  versions), and the `whoosh` and `pymongo` extras. The search methods
  described above replace them.
- The `uscensus.tests` package, which was included in version 0.2.4's
  distribution.

## New in 1.0

Version 1.0 also provides features for work that previously had to be
done separately:

| Task | Version 1.0 |
|---|---|
| Joining results to boundaries | [`QueryBuilder.with_geometry()`](https://nkrishnaswami.github.io/uscensus/uscensus/data.html#QueryBuilder.with_geometry), [`geoid`](https://nkrishnaswami.github.io/uscensus/uscensus/geo.html#geoid), [`get_boundaries`](https://nkrishnaswami.github.io/uscensus/uscensus/geo.html#get_boundaries) |
| Selecting geographies within others that do not nest, such as the tracts in a city | [`QueryBuilder.set_geo_within()`](https://nkrishnaswami.github.io/uscensus/uscensus/data.html#QueryBuilder.set_geo_within) |
| Comparing results across census years or county code changes | [`harmonize`](https://nkrishnaswami.github.io/uscensus/uscensus/geo.html#harmonize), [`get_crosswalk`](https://nkrishnaswami.github.io/uscensus/uscensus/geo.html#get_crosswalk), [`recode_counties`](https://nkrishnaswami.github.io/uscensus/uscensus/geo.html#recode_counties) |
| Finding place and county subdivision codes from their names | [`match_names`](https://nkrishnaswami.github.io/uscensus/uscensus/geo.html#match_names), [`find_names`](https://nkrishnaswami.github.io/uscensus/uscensus/geo.html#find_names) |
| Checking variables and geographies before a query | Automatic in [`QueryBuilder`](https://nkrishnaswami.github.io/uscensus/uscensus/data.html#QueryBuilder) |
| Interpreting special values | [`set_fields(..., annotations=True)`](https://nkrishnaswami.github.io/uscensus/uscensus/data.html#QueryBuilder.set_fields), [`special_values`](https://nkrishnaswami.github.io/uscensus/uscensus/data.html#special_values) |
| Labeling result columns | [`QueryBuilder.set_descriptive()`](https://nkrishnaswami.github.io/uscensus/uscensus/data.html#QueryBuilder.set_descriptive) |
| Requesting more than 50 variables | Automatic in [`QueryBuilder`](https://nkrishnaswami.github.io/uscensus/uscensus/data.html#QueryBuilder) |
| Tabulating microdata | [`TabulationQueryBuilder`](https://nkrishnaswami.github.io/uscensus/uscensus/data.html#TabulationQueryBuilder) |
| Geocoding one address or point | [`geocode_address`](https://nkrishnaswami.github.io/uscensus/uscensus/geocode.html#geocode_address), [`geocode_point`](https://nkrishnaswami.github.io/uscensus/uscensus/geocode.html#geocode_point) |
| Drawing maps | [`plot_map`](https://nkrishnaswami.github.io/uscensus/uscensus/geo.html#plot_map), [`shift_states`](https://nkrishnaswami.github.io/uscensus/uscensus/geo.html#shift_states), [`erase_water`](https://nkrishnaswami.github.io/uscensus/uscensus/geo.html#erase_water) |

The [example notebooks](https://github.com/nkrishnaswami/uscensus/blob/main/README.md)
demonstrate each of these, and the
[API documentation](https://nkrishnaswami.github.io/uscensus/) describes
them in full.
