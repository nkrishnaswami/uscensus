# Census API helpers
[![Build Status](https://travis-ci.org/nkrishnaswami/uscensus.svg?branch=master)](https://travis-ci.org/nkrishnaswami/uscensus)

This module fetches metadata for the Census Data API to make it easier to find relevant data sets and variables to query, and returns data as a Pandas dataframe. It also wraps the Census geocoder and the TIGERweb boundary services.

See the example notebook, [Data API example.ipynb](Data%20API%20example.ipynb), for usage.

# Installation
The package is available on PyPi, so you can install the latest version using `pip`:
```bash
pip install uscensus
```

## API Key
You will need an API key to invoke the census APIs.  You can request one here:  
  http://api.census.gov/data/key_signup.html

The example notebook reads an API key from a config file, `~/.census`, using `ConfigParser`.

# Census APIs
The official Census API documention is at
  https://www.census.gov/developers/

## Census Data API
The Census Data API is the first set of interfaces to which this package provides access. It covers the decennial census, American Community Survey, and other data sets for a variety of vintages.

This package's `uscensus.data` module reads the Census Data API's [dataset catalog](https://api.census.gov/data.json) to identify the currently available data sets, fetches each data set's metadata (variables, groups, geographies) as it is needed, and caches responses in a database (e.g. SQLite). The catalog follows the [Project Open Data metadata schema](https://project-open-data.cio.gov/v1.1/schema/).

To find what to query, search at each level: `catalog.search('health insurance')`
ranks datasets, `dataset.search_groups('median household income')` ranks a
dataset's tables, and `dataset.search_variables('median gross rent')` ranks its
variables. Indexes are built in memory, with SQLite's full-text search, the
first time each is searched.

For detailed documentation, see the [Census Data API User Guide (PDF)](https://www.census.gov/content/dam/Census/data/developers/api-user-guide/api-guide.pdf).

## Geocoder REST services
The Census Bureau offers REST Services for geocoding addresses to
canonical form, lon/lat, and Census geographies, based on the Master
Address File and TIGER data. These support single address queries as
well as a bulk interface for up to 1000 addresses at a time.

This package wraps the bulk interface: `CensusBulkGeocoder` geocodes a
pandas DataFrame of addresses in batches, with retries, saving each
batch's results to files or a database as it goes.

## TIGERweb REST services
[TIGERweb](https://www.census.gov/data/developers/data-sets/TIGERweb-map-service.html)
serves the boundaries of Census geographies (states, counties, tracts,
block groups, places, ZCTAs, school and congressional districts, and
more) for each vintage. `uscensus.tiger` queries its
[REST services](https://tigerweb.geo.census.gov/arcgis/rest/services/TIGERweb)
directly and returns GeoDataFrames:

```python
from uscensus.tiger import find_layer, geoid, get_boundaries, query_features

tracts = get_boundaries(client, 'Census Tracts', vintage=2023,
                        state='NY', county='061')
gdf = tracts.join(data.set_index(geoid(data)), how='inner')  # Census Data API results

# The tract containing a point
query_features(client, 'Census Tracts', vintage=2023,
               point=(-73.9857, 40.7484), geometry=False)
```

Results are paged automatically. Pass `generalized=True` with
`resolution='500K'`, `'5M'` or `'20M'` for cartographic boundaries, or
`simplify` to generalize geometry on the server. `get_state_boundaries`
and `get_county_boundaries` download the cartographic boundary files
instead.

## TODOs
* generate API documentation
* replace the Travis CI configuration (travis-ci.org has shut down, and it
  targets Python 3.8) with GitHub Actions running the tests, ruff and mypy
* wrap the geocoder's single-address queries
* mark the tests that need network access (the boundary download tests), so
  the suite can run offline

## License
<a rel="license" href="http://creativecommons.org/licenses/by-sa/4.0/"><img alt="Creative Commons License" style="border-width:0" src="https://i.creativecommons.org/l/by-sa/4.0/88x31.png" /></a><br />This work is licensed under a <a rel="license" href="http://creativecommons.org/licenses/by-sa/4.0/">Creative Commons Attribution-ShareAlike 4.0 International License</a>.
