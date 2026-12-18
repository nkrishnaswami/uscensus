"""Wrappers for US Census Bureau web services.

Census Data API access is in `uscensus.data`: `Catalog` reads
the API's dataset catalog (https://api.census.gov/data.json) and
fetches each dataset's metadata on demand, and `QueryBuilder` and
`TabulationQueryBuilder` build and run validated queries, returning
pandas DataFrames.

The fields in the dataset catalog are described at
https://project-open-data.cio.gov/v1.1/schema/ .

Geography boundaries and codes are in `uscensus.tiger`: TIGERweb
boundaries for any geography, with `geoid` to join them to Census Data
API results, and the state and county helpers below.

Heavy use of the Census Data API requires a key, which you can request
at https://www.census.gov/developers/ .

Exceptions:
 * CensusError(Exception): base class for module exceptions
 * DBError(CensusError): errors accessing databases

Classes:
 * CensusBulkGeocoder: geocodes batches of addresses

Functions:
 * get_state_codes, get_county_codes: retrieve state and county
   codes/names/abbreviations
 * get_state_boundaries, get_county_boundaries: retrieve boundaries

"""
from uscensus.tiger import (
    get_county_boundaries,
    get_county_codes,
    get_state_boundaries,
    get_state_codes,
)
from uscensus.geocode.bulk import CensusBulkGeocoder
from uscensus.util import (
    CensusError,
    DBError,
)

__all__ = [
    'CensusBulkGeocoder',
    'CensusError',
    'DBError',
    'get_county_boundaries',
    'get_county_codes',
    'get_state_boundaries',
    'get_state_codes',
]
