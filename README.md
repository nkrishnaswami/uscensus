# Census API helpers
[![CI](https://github.com/nkrishnaswami/uscensus/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/nkrishnaswami/uscensus/actions/workflows/ci.yml)
[![PyPI](https://img.shields.io/pypi/v/uscensus)](https://pypi.org/project/uscensus/)
[![Docs](https://img.shields.io/badge/docs-API-blue)](https://nkrishnaswami.github.io/uscensus/)

uscensus wraps the Census Bureau's web services (the Census Data API, TIGERweb, the geocoder and the LODES employment files) and returns pandas DataFrames and GeoDataFrames.

| | What uscensus provides |
|---|---|
| **Finding data** | The Census Data API catalog, with ranked full-text search of datasets, tables and variables (also across vintages), and exact filters on metadata |
| **Queries** | Query builders that check fields, tables and geographies against the dataset's metadata before sending; microdata tabulations with recodes; special values converted to NaN; geographies inside others (e.g. the tracts in a city) |
| **Variables across vintages** | `variable_history` follows a table's variables by their labels when IDs are renumbered, and flags IDs reused for other data; `variable_renames` queries each vintage under the same names |
| **Statistics** | The ACS handbook's methods: margins of error for sums, proportions, ratios, percent change and products (chapter 8); significance tests with an adjustment for overlapping periods, p-values, confidence intervals and multiple-comparison corrections (chapter 7); inflation adjustment with the R-CPI-U-RS or any BLS series (chapter 10); margins of error for microdata (PUMS) tabulations from replicate weights; exact margins for sums and ratios of 5-year estimates from the Variance Replicate Tables |
| **Changing geographies** | `harmonize` moves counts and margins of error between vintages: county code changes since 1990, Connecticut's planning regions, the 2010–2020 census crosswalks, and congressional and state legislative districts across redistricting (116th–120th Congress) |
| **Custom crosswalks** | Exact block-based crosswalks between places, county subdivisions, voting districts, school districts, American Indian areas, ZCTAs and district plans; crosswalks from a table of assignments, such as a city's list of the tracts in each neighborhood; weights by area or by block population for any other geographies, optionally scaled to population estimates |
| **Boundaries and maps** | Any TIGERweb layer for any vintage, layers of other ArcGIS servers by URL, or the cartographic boundary files; boundaries attached to query results, including American Indian, Alaska Native and Native Hawaiian areas; national maps with Alaska, Hawaii and Puerto Rico moved into view, water removed, and choropleth plotting |
| **Codes, names and ZIP codes** | State, county, county subdivision, place and GNIS code tables; land and water areas and internal points from the Gazetteer files; the counties of metropolitan areas in each delineation; fuzzy matching of place names to codes; ZCTA relationships and assigning ZIP codes to geographies |
| **Jobs and commutes** | LODES jobs by workplace, by home and between them, for every block from 2002, added up to tracts, counties, places, ZCTAs, CBSAs or districts while reading, so even California's gigabyte of commutes fits in memory |
| **Geocoding** | The Census bulk geocoder (chunked, concurrent, with results saved as it goes), plus single address and coordinate lookups |
| **Engineering** | Every operation in both synchronous and asynchronous forms; a SQLite cache that never stores the API key; one error hierarchy with retries; full type annotations; 100% line and branch test coverage; Python 3.11–3.15 |

The example notebooks show every part of the package:

* [End-to-end example.ipynb](https://github.com/nkrishnaswami/uscensus/blob/main/End-to-end%20example.ipynb): the parts
  used together to answer one question, whether low-wage jobs and residents in
  poverty moved apart in metropolitan Cleveland.
* [Data API example.ipynb](https://github.com/nkrishnaswami/uscensus/blob/main/Data%20API%20example.ipynb): finding, exploring and querying
  datasets with `uscensus.data`, margins of error, significance tests,
  inflation adjustment, variables across vintages, mapping the results,
  and tabulating microdata.
* [Geography example.ipynb](https://github.com/nkrishnaswami/uscensus/blob/main/Geography%20example.ipynb): boundaries, code lists,
  matching names, ZIP codes, county changes, crosswalks, `harmonize`, block
  assignments and district plans, and testing a change across vintages and
  geographies.
* [Custom geography example.ipynb](https://github.com/nkrishnaswami/uscensus/blob/main/Custom%20geography%20example.ipynb): ACS data
  for areas that cities define: New York City's Neighborhood Tabulation Areas
  and Houston's super neighborhoods.
* [Maps example.ipynb](https://github.com/nkrishnaswami/uscensus/blob/main/Maps%20example.ipynb): mapping Census Data API results:
  attaching boundaries, national maps with Alaska, Hawaii and Puerto Rico moved,
  removing water, and choropleth maps.
* [LODES example.ipynb](https://github.com/nkrishnaswami/uscensus/blob/main/LODES%20example.ipynb): jobs by
  workplace and home, commuting flows, and joining them to Census Data API
  results and Gazetteer areas.
* [Geocoder example.ipynb](https://github.com/nkrishnaswami/uscensus/blob/main/Geocoder%20example.ipynb): batch geocoding with
  `uscensus.geocode`.

See also the [API documentation](https://nkrishnaswami.github.io/uscensus/). To upgrade
from version 0.2.4, see the [migration guide](https://github.com/nkrishnaswami/uscensus/blob/main/MIGRATING.md).

# Installation
The package is on PyPI, so you can install the latest version using `pip`:
```bash
pip install uscensus
```
It requires Python 3.11 or newer.

`uscensus.geo.plot_map` also needs matplotlib, and mapclassify for classified
maps; the `maps` extra installs both:
```bash
pip install "uscensus[maps]"
```

`uscensus.data.get_cpi` needs python-calamine to read the Bureau of Labor Statistics'
R-CPI-U-RS spreadsheet; the `inflation` extra installs it:
```bash
pip install "uscensus[inflation]"
```

`uscensus.geo.get_delineation` and `metro_crosswalk` need python-calamine
too, to read the metropolitan area delineation files; the `metro` extra
installs it:
```bash
pip install "uscensus[metro]"
```

`uscensus.lodes` reads the LODES crosswalks about three times as fast with
pyarrow; the `lodes` extra installs it (the results are the same without it):
```bash
pip install "uscensus[lodes]"
```

To install a particular [GitHub release](https://github.com/nkrishnaswami/uscensus/releases),
or the latest development version from the `main` branch, install from GitHub:
```bash
pip install git+https://github.com/nkrishnaswami/uscensus@v1.10.0   # a release
pip install git+https://github.com/nkrishnaswami/uscensus           # main
pip install "uscensus[maps] @ git+https://github.com/nkrishnaswami/uscensus"   # main, with maps
```

## API Key
You will need an API key to invoke the census APIs.  You can request one here:  
  https://api.census.gov/data/key_signup.html

The example notebooks read an API key from a config file, `~/.census`, using `ConfigParser`.

# Census APIs
The official Census API documention is at
  https://www.census.gov/developers/

## Census Data API
The Census Data API covers the decennial census, the American Community Survey and other datasets, for many vintages. `uscensus.data` reads its [dataset catalog](https://api.census.gov/data.json) (in the [DCAT-US schema](https://resources.data.gov/resources/dcat-us/)), fetches each dataset's metadata (variables, groups, geographies) when it is needed, and caches responses in SQLite.

To find what to query, search at each level: `catalog.search('health insurance')`
ranks datasets, `dataset.search_groups('median household income')` ranks a
dataset's tables, and `dataset.search_variables('median gross rent')` ranks its
variables. Indexes are built in memory, with SQLite's full-text search, the
first time each is searched.

`uscensus.data.moe` tests whether ACS estimates differ significantly,
including estimates of overlapping multiyear periods, by chapter 7 of the
Census Bureau's ACS handbook
([Understanding Error and Determining Statistical Significance](https://www.census.gov/content/dam/Census/library/publications/2018/acs/acs_general_handbook_2018_ch07.pdf)).
For estimates derived from ACS estimates, such as sums across counties,
proportions and ratios, it approximates their margins of error by
chapter 8
([Calculating Measures of Error for Derived Estimates](https://www.census.gov/content/dam/Census/library/publications/2020/acs/acs_general_handbook_2020_ch08.pdf)).

`uscensus.data.inflation` converts dollar estimates of different vintages
to the same year's dollars, by chapter 10
([Using Dollar-Denominated Data](https://www.census.gov/content/dam/Census/library/publications/2020/acs/acs_general_handbook_2020_ch10.pdf)),
with price indexes from the Bureau of Labor Statistics. Its R-CPI-U-RS
spreadsheet needs the `inflation` extra (see Installation).

Variable IDs change between vintages: the Census Bureau renumbers a
table's variables when it adds or removes lines, and reuses the old IDs
for other lines. `variable_history` follows a table's variables across
vintages by their labels, and flags the vintages where the same ID
would return other data; `variable_renames` maps each vintage's IDs to
the base vintage's, so that results of different vintages get the same
column names.

For detailed documentation, see the [Census Data API User Guide (PDF)](https://www.census.gov/content/dam/Census/data/developers/api-user-guide/api-guide.pdf).

## Geocoder REST services
The Census Bureau offers REST Services for geocoding addresses to
canonical form, lon/lat, and Census geographies, based on the Master
Address File and TIGER data. These support single address queries as
well as a bulk interface, which the
[documentation](https://geocoding.geo.census.gov/geocoder/Geocoding_Services_API.html)
says takes up to 10,000 addresses at a time.

This package wraps the bulk interface: `CensusBulkGeocoder` geocodes a
pandas DataFrame of addresses in batches, with retries, saving each
batch's results to files or a database as it goes. It sends 1,000
addresses per batch by default (`chunksize`).

For one address or point, `geocode_address` and `geocode_point` use the
single-request services: `geocode_point` gives the Census geographies
(tract, block group, county, place, ...) containing a point, for the
current geographies or a given census's or ACS year's. They take exactly
one address or point per call, so the shared service isn't flooded.

## TIGERweb REST services
[TIGERweb](https://www.census.gov/data/developers/data-sets/TIGERweb-map-service.html)
serves the boundaries of Census geographies (states, counties, tracts,
block groups, places, ZCTAs, school and congressional districts, and
more) for each vintage. `uscensus.geo` queries its
[REST services](https://tigerweb.geo.census.gov/arcgis/rest/services/TIGERweb)
directly and returns GeoDataFrames:

```python
from uscensus.data import Catalog, QueryBuilder
from uscensus.geo import geoid, get_boundaries, query_features
from uscensus.util import make_client

client = make_client(key=api_key)  # cached in ~/.uscensus-cache.db

# Median gross rent for each tract in Manhattan (New York County)
catalog = Catalog.get_catalog(client, catalog_subpath='2023/acs/acs5')
# The path also lists the profiles, subject tables and microdata.
acs = next(d for d in catalog.dataset if d.c_dataset == ['acs', 'acs5'])
data = (QueryBuilder(acs)
        .set_fields('NAME', 'B25064_001E')
        .set_geo_for('tract', '*')
        .add_geo_in('state', '36')
        .add_geo_in('county', '061')
        .query())

# Join the results to the tract boundaries by GEOID
tracts = get_boundaries(client, 'Census Tracts', vintage=2023,
                        state='NY', county='061', fields=('GEOID',))
gdf = tracts.join(data.set_index(geoid(data)), how='inner')

# The tract containing a point
query_features(client, 'Census Tracts', vintage=2023,
               point=(-73.9857, 40.7484), geometry=False)
```

Results are paged automatically. Pass `generalized=True` with
`resolution='500K'`, `'5M'` or `'20M'` for cartographic boundaries, or
`simplify` to generalize geometry on the server. `get_state_boundaries`
and `get_county_boundaries` download the cartographic boundary files
instead.

## Caching, timeouts and proxies

Clients from `make_client` keep responses for 30 days in
`~/.uscensus-cache.db`, which all sessions share. To change that:

```python
from uscensus.util import SqliteCache, default_cache_path, make_client

make_client(cache='census.db', cache_days=7)  # another file, another age
make_client(cache=':memory:')                 # only as long as the client
make_client(cache=None)                       # no cache
make_client(refresh=True)                     # new copies of everything

# Remove responses older than 30 days from the default file
with SqliteCache(default_cache_path()) as cache:
    cache.prune(30)
```

Clients wait up to two minutes for data (`timeout=` changes this), try failed
requests again, and use the proxies that `HTTPS_PROXY` and similar environment
variables name.

## Geography codes and names

`uscensus.geo` also downloads code lists: states and counties
(`get_state_codes`, `get_county_codes`), county subdivisions and places
(`get_county_subdivision_codes`, `get_place_codes`, from the 2020
reference files), and GNIS features with their Census codes
(`get_gnis_codes`). `match_names` matches names as people write them
("St. Albans", "LaSalle", "City of Caro", "Dona Ana") to those codes:

```python
import pandas as pd
from uscensus.geo import get_county_subdivision_codes, match_names

towns = pd.DataFrame({'st': ['VT', 'MI', 'WI'],
                      'county': ['Franklin', 'Berrien', 'Vilas'],
                      'town': ['Enosburg', 'Coloma Township', 'Land O Lakes']})
cousubs = get_county_subdivision_codes(client)
matched = match_names(towns, cousubs, name='town', state='st', county='county')
towns.join(matched[['GEOID', 'NAME', 'match', 'score']])
```

Each match says how it was made (`exact`, `normalized`, `compact` or
`fuzzy`, with a score). A name that fits several areas equally well, such
as a city and a township of the same name, is left `ambiguous` unless you
pass `prefer`; `find_names` lists the candidates.

`get_gazetteer` reads the Gazetteer files: every geography's land and
water area and internal point, for a level and year (e.g. for population
densities without downloading boundaries).

`assign_zips` assigns ZIP codes to the county, county subdivision or place
with the most of their ZIP Code Tabulation Area's land, and
`get_zcta_relationships` lists every overlap.

`recode_counties` puts county data on a later year's counties (e.g.
Connecticut's 2021 counties on its 2022 planning regions), splitting count
columns by population where a county split; `county_changes` lists the
changes since 1990.

`get_crosswalk` gives the weights between 2010 and 2020 tracts, block
groups, county subdivisions, places and ZCTAs, by land area or (for tracts
and block groups) by population, and `apply_crosswalk` moves data with
them, including margins of error (`moes=`).

`harmonize` puts these together to join results across years: it moves
one query's results onto another's geographies, e.g. 2019 ACS tracts (2010
tracts, in Connecticut's old counties) onto 2023's (2020 tracts, in its
planning regions):

```python
moved = harmonize(client, tracts_2019, tracts_2023, counts=['B01003_001E'],
                  moes=['B01003_001M'])
joined = moved.merge(tracts_2023, on=['state', 'county', 'tract'])
```

For geographies made of 2020 census blocks (places, county subdivisions,
school districts, and every congressional and state legislative district
plan since 2020), `block_crosswalk` builds exact crosswalks from the Census
Bureau's block assignment and equivalency files, e.g. from West Virginia's
three districts of the 116th Congress to the two of the 118th.  For other
boundaries, such as areas drawn locally, `area_weights` and
`population_weights` build a crosswalk from the boundaries: by the area of
each overlap, or by the census population (or housing units) of the blocks
in it.

## Development
Run the tests with `uv run pytest`. Tests that call live Census services
(real boundary file downloads and the geocoder) are marked `network` and skipped by
default; run them with `uv run pytest -m network`, or everything with
`uv run pytest -m ""`. Add `--cov` for line and branch coverage. CI runs only
the offline tests.

Build the API documentation with `uv run docs/build.py` (into `docs/_build`). It's
published to GitHub Pages from `main` by `.github/workflows/docs.yml`.

[ARCHITECTURE.md](https://github.com/nkrishnaswami/uscensus/blob/main/ARCHITECTURE.md) explains the
package's design: requests and retries, caching, sync and async forms, and
moving data between geographies.

## License
Licensed under the [Apache License, Version 2.0](https://github.com/nkrishnaswami/uscensus/blob/main/LICENSE.txt).
