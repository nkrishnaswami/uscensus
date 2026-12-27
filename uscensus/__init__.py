"""Wrappers for US Census Bureau web services.

- `uscensus.data`: the Census Data API.  `Catalog` reads the API's
  dataset catalog (https://api.census.gov/data.json, in the
  [DCAT-US schema](https://project-open-data.cio.gov/v1.1/schema)) and
  fetches each dataset's metadata on demand; `Catalog.search`,
  `Dataset.search_groups` and `Dataset.search_variables` find what to
  query; and `QueryBuilder` and `TabulationQueryBuilder` build and run
  validated queries, returning pandas DataFrames.
- `uscensus.geo`: boundaries of Census geographies as GeoDataFrames,
  from TIGERweb or the cartographic boundary files, with `geoid` to
  join them to Census Data API results; state, county, county
  subdivision, place, GNIS and ZIP code (ZCTA) tables, and matching
  names to them; and county code changes, 2010-2020 crosswalks and
  `harmonize`, for joining results across years.
- `uscensus.lodes`: the LEHD Origin-Destination Employment Statistics
  (LODES): jobs by workplace, by home and by both, for every census
  block, added up to larger geographies.
- `uscensus.geocode`: `CensusBulkGeocoder`, for geocoding many
  addresses, and `geocode_address` and `geocode_point`, for one.
- `uscensus.util`: `make_client`, which creates the caching HTTP
  clients the rest of the package uses, and `CensusError`, the base
  class of the package's errors.

Census Data API queries need a key, which you can request at
https://api.census.gov/data/key_signup.html; pass it to `make_client`.
Import what you use from those modules; this one exports nothing.
To upgrade from version 0.2.4, see the
[migration guide](https://github.com/nkrishnaswami/uscensus/blob/main/MIGRATING.md).
"""

# Nothing: import from the modules above.
__all__: list[str] = []
