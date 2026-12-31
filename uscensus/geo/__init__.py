"""Census geography boundaries and codes.

 * `uscensus.geo.tigerweb`: boundaries of any Census geography, for
   any vintage, from the TIGERweb REST services, and layers of other
   ArcGIS servers, such as a city's neighborhoods.
 * `uscensus.geo.assignments`: the geographies of census blocks (places,
   county subdivisions, school districts, and every congressional and
   state legislative district plan since 2020), and exact crosswalks
   built from them.
 * `uscensus.geo.boundaries`: state and county codes and boundaries from
   the cartographic boundary files.
 * `uscensus.geo.codes`: county subdivision and place codes, and GNIS
   feature IDs with their Census codes.
 * `uscensus.geo.containment`: geographies inside others by area, e.g.
   the tracts in a city.
 * `uscensus.geo.counties`: county code changes since 1990, and
   recoding county data to a later year's counties.
 * `uscensus.geo.crosswalk`: crosswalks between 2010 and 2020 census
   geographies, by land or population, or from a table of assignments,
   and moving data with them.
 * `uscensus.geo.gazetteer`: the land and water area and internal point
   of every geography of a level, for a year (the Gazetteer files).
 * `uscensus.geo.harmonization`: moving Census Data API results onto another
   year's geographies, to join them.
 * `uscensus.geo.interpolation`: weights for moving data between
   geographies that no crosswalk covers, by area or block population.
 * `uscensus.geo.maps`: attaching boundaries to Census Data API results,
   national maps, removing water, and choropleth maps.
 * `uscensus.geo.metro`: the counties of metropolitan and micropolitan
   statistical areas, metropolitan divisions and combined statistical
   areas, in each revision, and crosswalks from counties to them.
 * `uscensus.geo.names`: matching names, as people write them, to
   those codes.
 * `uscensus.geo.zcta`: how ZIP Code Tabulation Areas overlap counties,
   county subdivisions and places, and assigning ZIP codes to them.

American Indian, Alaska Native and Native Hawaiian areas:

The Census Data API's level for these areas is `'american indian
area/alaska native area/hawaiian home land'`
(`AIANNH`).  An area's code covers its
reservation, or statistical area, and any off-reservation trust land.
The Census Bureau's
[handbook for users of these data](https://www.census.gov/content/dam/Census/library/publications/2021/acs/acs_aian_handbook_2021.pdf)
gives more advice, including:

 * **The area is not the population.** Many areas have large populations
   that are neither American Indian nor Alaska Native, so an estimate
   for everyone in an area, such as its poverty rate, does not describe
   its American Indian and Alaska Native residents.  Use the ACS tables
   repeated by race: those ending in C, such as B17001C for B17001, are
   for people who are American Indian and Alaska Native alone.
 * **"Alone" and "alone or in combination" are different populations.**
   The first is people who reported no other race, and the second adds
   those who also reported others.  Table B02010 counts the second.  Say
   which one an estimate is for, and do not compare one with the other.
 * **Most areas have only 5-year estimates**, since the 1-year estimates
   are for areas of 65,000 people or more.  Compare 5-year estimates only
   with each other, preferably for periods that do not overlap.
 * **Boundaries change.** The ACS uses boundaries on January 1 of an
   estimate's last year.  `with_geometry` and `contained_within` use the
   vintage's own; `get_block_assignments` has only the 2020 census's.
"""
from uscensus.geo.assignments import (
    ablock_crosswalk,
    aget_block_assignments,
    block_crosswalk,
    get_block_assignments,
)
from uscensus.geo.boundaries import (
    aget_county_boundaries,
    aget_county_codes,
    aget_state_boundaries,
    aget_state_codes,
    get_county_boundaries,
    get_county_codes,
    get_state_boundaries,
    get_state_codes,
)
from uscensus.geo.codes import (
    aget_county_subdivision_codes,
    aget_gnis_codes,
    aget_place_codes,
    get_county_subdivision_codes,
    get_gnis_codes,
    get_place_codes,
)
from uscensus.geo.containment import (
    AIANNH,
    AIANNH_RESERVATION,
    AIANNH_TRUST_LAND,
    URBAN_AREA,
    acontained_within,
    contained_within,
)
from uscensus.geo.counties import (
    county_changes,
    county_crosswalk,
    recode_counties,
)
from uscensus.geo.crosswalk import (
    aget_crosswalk,
    apply_crosswalk,
    assignment_crosswalk,
    chain_crosswalks,
    get_crosswalk,
)
from uscensus.geo.gazetteer import aget_gazetteer, get_gazetteer
from uscensus.geo.harmonization import (
    aharmonize,
    census_geography,
    district_plan,
    harmonize,
)
from uscensus.geo.interpolation import (
    apopulation_weights,
    area_weights,
    population_weights,
)
from uscensus.geo.maps import (
    aerase_water,
    awith_geometry,
    erase_water,
    plot_map,
    shift_states,
    with_geometry,
)
from uscensus.geo.metro import (
    CBSA,
    CSA,
    METRO_DIVISION,
    aget_delineation,
    ametro_crosswalk,
    get_delineation,
    metro_crosswalk,
    metro_delineation,
)
from uscensus.geo.names import find_names, match_names, normalize_name
from uscensus.geo.tigerweb import (
    Layer,
    TigerWebError,
    afind_layer,
    aget_boundaries,
    alist_layers,
    aquery_features,
    find_layer,
    geoid,
    get_boundaries,
    list_layers,
    query_features,
)
from uscensus.geo.zcta import (
    aassign_zips,
    aget_zcta_relationships,
    assign_zips,
    get_zcta_relationships,
    normalize_zip,
)

__all__ = [
    'AIANNH',
    'AIANNH_RESERVATION',
    'AIANNH_TRUST_LAND',
    'CBSA',
    'CSA',
    'METRO_DIVISION',
    'URBAN_AREA',
    'Layer',
    'TigerWebError',
    'aassign_zips',
    'ablock_crosswalk',
    'acontained_within',
    'aerase_water',
    'afind_layer',
    'aget_block_assignments',
    'aget_boundaries',
    'aget_county_boundaries',
    'aget_county_codes',
    'aget_county_subdivision_codes',
    'aget_crosswalk',
    'aget_delineation',
    'aget_gazetteer',
    'aget_gnis_codes',
    'aget_place_codes',
    'aget_state_boundaries',
    'aget_state_codes',
    'aget_zcta_relationships',
    'aharmonize',
    'alist_layers',
    'ametro_crosswalk',
    'apopulation_weights',
    'apply_crosswalk',
    'aquery_features',
    'area_weights',
    'assign_zips',
    'assignment_crosswalk',
    'awith_geometry',
    'block_crosswalk',
    'census_geography',
    'chain_crosswalks',
    'contained_within',
    'county_changes',
    'county_crosswalk',
    'district_plan',
    'erase_water',
    'find_layer',
    'find_names',
    'geoid',
    'get_block_assignments',
    'get_boundaries',
    'get_county_boundaries',
    'get_county_codes',
    'get_county_subdivision_codes',
    'get_crosswalk',
    'get_delineation',
    'get_gazetteer',
    'get_gnis_codes',
    'get_place_codes',
    'get_state_boundaries',
    'get_state_codes',
    'get_zcta_relationships',
    'harmonize',
    'list_layers',
    'match_names',
    'metro_crosswalk',
    'metro_delineation',
    'normalize_name',
    'normalize_zip',
    'plot_map',
    'population_weights',
    'query_features',
    'recode_counties',
    'shift_states',
    'with_geometry',
]
