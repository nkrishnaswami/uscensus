"""Wrappers for US Census Bureau web services.

- `uscensus.data`: the Census Data API.  `Catalog` reads the API's
  dataset catalog (https://api.census.gov/data.json, in the
  [DCAT-US schema](https://resources.data.gov/resources/dcat-us/)) and
  fetches each dataset's metadata on demand; `Catalog.search`,
  `Dataset.search_groups` and `Dataset.search_variables` find what to
  query; and `QueryBuilder` and `TabulationQueryBuilder` build and run
  validated queries, returning pandas DataFrames.
- `uscensus.geo`: boundaries of Census geographies as GeoDataFrames,
  from TIGERweb or the cartographic boundary files, with `geoid` to
  join them to Census Data API results; state, county, county
  subdivision, place and GNIS codes; and matching names to those codes.
- `uscensus.geocode`: `CensusBulkGeocoder`, for geocoding many
  addresses.
- `uscensus.util`: `make_client`, which creates the caching HTTP
  clients the rest of the package uses.

Heavy use of the Census Data API needs a key, which you can request at
https://api.census.gov/data/key_signup.html; pass it to `make_client`.

This module also exports `CensusError`, the base class of the package's
errors, `CensusBulkGeocoder`, and the state and county helpers
`get_state_codes`, `get_county_codes`, `get_state_boundaries` and
`get_county_boundaries`.
"""
from uscensus.geo import (
    get_county_boundaries,
    get_county_codes,
    get_state_boundaries,
    get_state_codes,
)
from uscensus.geocode.bulk import CensusBulkGeocoder
from uscensus.util import CensusError

__all__ = [
    'CensusBulkGeocoder',
    'CensusError',
    'get_county_boundaries',
    'get_county_codes',
    'get_state_boundaries',
    'get_state_codes',
]
