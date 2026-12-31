# Changelog

All notable changes to this project are documented here. The format is based
on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

To upgrade from version 0.2.4, the last release on PyPI before 1.0.1, see
[MIGRATING.md](https://github.com/nkrishnaswami/uscensus/blob/main/MIGRATING.md), which describes the changes by task.

## [1.11.0] - 2026-12-31

### Added
- `chain_crosswalks` combines crosswalks that follow one another into one, to
  apply once.  Applying them in turn makes margins of error too small wherever
  one splits a geography and a later one puts its parts back together.
- `assignment_crosswalk` takes `missing`, the codes that mean "in no area",
  such as the all-nines codes in LODES crosswalks, which would otherwise be
  areas of their own.
- `make_client` takes `timeout`, and `refresh`, to fetch new copies of cached
  responses.
- `SqliteCache.prune` removes old responses and makes the file smaller, and
  caches are context managers.
- `CensusResponseError`, for a web page that a Census service sends in place of
  data.
- Query builders accept states' postal abbreviations, and `'zcta'` for
  `'zip code tabulation area'`; `apply_crosswalk`, `block_crosswalk`,
  `get_block_assignments` and `harmonize` accept `'zcta'` too.
- `get_dataset` returns one dataset by its path and year, e.g.
  `get_dataset(client, 'acs/acs5', 2023)`.
- `apply_crosswalk`, `recode_counties`, `area_weights` and
  `population_weights` accept Census Data API results without a `GEOID` column,
  and add one.
- Crosswalks record the level and vintage of their targets in `attrs`, and
  `apply_crosswalk` uses them unless it is given others.  Its results then have
  the targets' geography codes, and can go on to `with_geometry`.
- `Persister.begin_run`, which `CensusBulkGeocoder` calls when it is used again.

### Changed
- `add_geo_in` and `set_geo_for` raise `ValueError` for a state that is neither
  a code nor a postal abbreviation, and `get_state_boundaries`,
  `get_county_boundaries` and `get_county_codes` for one that is not in the
  file.  These returned no rows.
- Clients wait up to 60 seconds for more data instead of 5, 10 to connect or send
  instead of 5, and as long as needed for a free connection.
- Failed requests are tried four times instead of three, about 2, 6 and 18
  seconds apart instead of 1 and 3.  The waits vary at random, and are as long
  as the service asks for with `Retry-After`; if that is more than 60 seconds,
  the error is raised at once.  `CensusBulkGeocoder` waits in the same way.
- Requests identify the package, its version and its web page in their
  `User-Agent` header, instead of httpx.
- `make_client` uses the proxies that `HTTPS_PROXY`, `HTTP_PROXY` and
  `ALL_PROXY` name, except for the hosts in `NO_PROXY`; it ignored them.
- `SqliteCache.clear` makes the file smaller.
- With `cache=None`, tables of codes, boundary files and relationship files are
  downloaded each time they are requested.  To keep them for the length of a
  session, use `cache=':memory:'`.

### Fixed
- State and county boundaries, and tables of codes and relationships, were also
  kept in memory until Python exited, whatever the client's cache settings, and
  changes to a table of states appeared in later results.
- `~` in the path of a cache is the home directory; it made a directory named
  `~`.  `SqliteCache(None)` explains the mistake.
- `fetch` raises `CensusHTTPError` for a redirect that a client does not follow;
  it returned the redirect as if it were the data.
- The limits on concurrent requests to TIGERweb and LODES hold for each async
  client, not only within each call, so calls gathered together keep to them.
- `get_state_boundaries`, `get_county_boundaries` and `get_county_codes` ignore
  the case of states.
- A web page sent with status 200 in place of data, such as a maintenance
  notice, is no longer cached.  It is retried, and then raises
  `CensusResponseError`; it caused unrelated errors.
- TIGERweb queries whose answers are too large for the server, such as every
  state's full-resolution boundary, are retried with smaller pages again.
  TIGERweb now sends a "Request Rejected" web page for them, not an empty
  response.
- A `CensusBulkGeocoder` that is used again returns only the new results, not
  those of its earlier calls as well.
- `census_geography` accepts `'zcta'`; it returned `None`.

## [1.10.0] - 2026-12-31

### Added
- `query_features` reads a layer of any public ArcGIS server, given its URL,
  so boundaries that cities and states publish can be used like TIGERweb's.
- `assignment_crosswalk` makes a crosswalk from a table that assigns each
  tract (or other geography) to one area, such as New York City's
  Neighborhood Tabulation Areas.
- An example notebook that estimates ACS data for New York City's Neighborhood
  Tabulation Areas and Houston's super neighborhoods
  (`Custom geography example.ipynb`).

### Fixed
- Errors from TIGERweb are no longer cached.  TIGERweb sends them with status
  200, so a temporary one was returned again for up to 30 days.  Those already
  in a cache are ignored.

## [1.9.1] - 2026-12-30

### Added
- An example notebook that uses the whole package to answer one research
  question: whether low-wage jobs and residents in poverty moved apart in
  metropolitan Cleveland (`End-to-end example.ipynb`).

### Fixed
- `get_cpi` now says why the BLS API returned no data for a series, e.g.
  "Series does not exist" for a retired series ID; it said only that
  there were no annual averages.

## [1.9.0] - 2026-12-27

### Added
- Results pass from one function to the next without more arguments or columns:
  - `combine_replicates` and `replicate_ratio` keep the level, vintage and dataset
    in `attrs`, for `with_geometry`.
  - `get_lodes` records its dataset, and the year of places, ZCTAs, metropolitan
    areas and districts, for `with_geometry` and `harmonize`.
  - `harmonize` uses a `GEOID` column when `df` has no geography code columns, and
    keeps the column, with the new GEOIDs, instead of dropping it.
  - `geoid` and `with_geometry` find geography codes or `GEOID` in the index, as in
    tabulations by geography.
- `harmonize`, `apply_crosswalk` and `recode_counties` have a `by` argument, for
  data with several rows for a geography, e.g. `by='VARIABLE'` for a table from
  `get_variance_replicates`.

### Fixed
- `combine_replicates` and `replicate_ratio` gave a margin of error of 0, or an
  error, for estimates that `harmonize` or `apply_crosswalk` had split or merged,
  whose `CONTROLLED` is missing.  They no longer count as controlled.

## [1.8.1] - 2026-12-27

### Fixed
- `harmonize`, `apply_crosswalk` and `recode_counties` raise a `ValueError` for
  data with more than one row for a geography, such as a table from
  `get_variance_replicates` with several variables.  `harmonize` kept only the
  first row for each geography, and the others added the variables together.
  If the rows are parts of a geography, add them up first.

## [1.8.0] - 2026-12-27

### Added
- `TabulationQueryBuilder.with_moe`: margins of error for tabulations of
  the ACS Public Use Microdata Sample (PUMS), by the successive
  difference replicate method of the Census Bureau's PUMS handbook.  It
  downloads the records tabulated, with their 80 replicate weights, and
  checks them against the Census Data API's tabulation.
- `replicate_moe`: the method's formula, for other statistics computed
  from microdata, or from the ACS Variance Replicate Tables.
- `with_geometry`, `contained_within` and `QueryBuilder.set_geo_within`
  support American Indian, Alaska Native and Native Hawaiian areas,
  joining each one's reservation and off-reservation trust land, and
  either part by itself.  The documentation of `uscensus.geo` has the
  Census Bureau's advice on using data for these areas.
- They also support urban areas, with the boundaries of the definition the
  data uses: the 2010 census's or the 2020 census's.  `contained_within` has a
  `dataset` argument for 2010 and 2020, when the ACS and the census differ.
- `get_variance_replicates`, `combine_replicates` and `replicate_ratio`
  (`uscensus.data.replicates`): exact margins of error for sums and ratios of ACS
  5-year estimates, from the Census Bureau's Variance Replicate Tables.
- Documentation of urban and rural data (`GEOCOMP`), of changes that make ACS
  years less comparable, and of the ACS data quality tables.

### Fixed
- Tabulations by geography (`'for'` in `set_rows` or `set_cols`) raised
  a `KeyError`.  They are now indexed by the geography's code columns,
  e.g. `state`, and the invalid JSON the Census Data API returns for
  geographies inside others, such as PUMAs, is read.
- In the 2019 ACS, the Census Data API gives every reservation the code `R`, and
  all trust land `T`.  `QueryBuilder` now returns their whole codes, and can
  select them by code.
- Requests failed with `database is locked` when another session took more
  than 5 seconds to write to the shared cache file.  They now wait up to a
  minute.

## [1.7.0] - 2026-12-27

### Added
- `get_lodes` and `get_lodes_crosswalk` (`uscensus.lodes`, with async
  twins): the LEHD Origin-Destination Employment Statistics (LODES 8),
  jobs by workplace (`wac`), home (`rac`) and both (`od`, with the
  `main` and `aux` parts) for every 2020 block from 2002, by job type
  and segment.  `level=` adds blocks up while reading, by GEOID prefix
  (block groups, tracts, counties, states) or each state's LODES
  crosswalk (places, county subdivisions, ZCTAs, CBSAs, congressional
  and state legislative districts), and `within`, `home_within` and
  `work_within` keep blocks by GEOID prefix, so files larger than
  memory can be used.  The new `lodes` extra installs pyarrow, which
  reads the crosswalks about three times as fast.

## [1.6.0] - 2026-12-27

### Added
- `get_gazetteer` and `aget_gazetteer` (`uscensus.geo.gazetteer`): the
  Census Bureau's Gazetteer files, with each geography's land and water
  area (square meters and square miles) and internal point, for the
  2010 census and every year from 2012: states, counties, county
  subdivisions, places, tracts, ZCTAs, congressional, state legislative
  and school districts, CBSAs, urban areas and American Indian areas.
  `state=` uses a state's own file where there is one.  Results record
  their level and year in `attrs`, so `with_geometry` accepts them.
- `get_delineation` and `metro_crosswalk` (`uscensus.geo.metro`, with
  async twins): the counties of every metropolitan and micropolitan
  statistical area (CBSA), metropolitan division and combined
  statistical area in each delineation from 2013 to 2023, and crosswalks
  from counties to them for `apply_crosswalk`.  `metro_delineation`
  gives the delineation a dataset's vintage uses (ACS from 2013, the
  2020 census), like `district_plan` and `census_geography`.  Reading
  the spreadsheets needs the new `metro` extra (python-calamine).
- Support for Python 3.15, tested in CI.
- The `'metropolitan division'` level, whose GEOIDs are the CBSA's code
  followed by the division's, for `apply_crosswalk`, `with_geometry` and
  `contained_within`.

### Changed
- `make_client` caches responses by default, in `~/.uscensus-cache.db`
  (shared by every session), so repeated work sends few requests to the
  Census Bureau's shared services.  The `USCENSUS_CACHE` environment
  variable names another file, or turns the default off when empty;
  `cache=None` still means no cache.  `DEFAULT_CACHE` and
  `default_cache_path` (`uscensus.util`) name the default.
- `QueryBuilder.set_geo_within` sends one Census Data API request for
  geographies in several counties of a state (or block groups in
  several tracts), listing the counties with a wildcard for the tracts,
  instead of one request per county.
- The `inflation` extra installs python-calamine instead of openpyxl, to
  read the R-CPI-U-RS spreadsheet: the same reader as the metropolitan
  area delineation files, which include old `.xls` files that openpyxl
  cannot read.

## [1.5.0.post1] - 2026-12-27

A post-release: only the documentation changed, not the code.

### Changed
- The README opens with a table of the package's features, after a
  one-sentence summary, in place of a paragraph that listed some of them.
  The Geography notebook's description covers everything it shows, and
  the Census Data API section's first paragraphs are shorter.

## [1.5.0] - 2026-12-27

### Changed
- **Breaking:** the functions of two estimates take their margins of
  error only by keyword: `moe_proportion` and `moe_ratio`
  (`numerator_moe=`, `denominator_moe=`), `moe_percent_change`
  (`current_moe=`, `earlier_moe=`), `moe_product` (`first_moe=`,
  `second_moe=`), and `difference_z_score`, `difference_p_value` and
  `significant_difference` (`moe1=`, `moe2=`).  Passing an estimate
  followed by its own margin, as the functions of one estimate take
  them, gave plausible but wrong results; it now raises `TypeError`.
  Write, for example, `significant_difference(e1, e2, moe1=m1, moe2=m2)`.

## [1.4.0] - 2026-12-27

### Added
- `variable_renames` turns a `variable_history` result into each
  vintage's variable IDs mapped to the base vintage's, margins of error
  included, to query each vintage with the same column names.
  `matches=` limits it to the steps to trust.
- `apply_crosswalk(..., level=..., vintage=...)` records the targets'
  level and year in the result's `attrs` and fills in its geography
  code columns from the new GEOIDs, so the result can go on to
  `with_geometry` or `harmonize`.  `recode_counties` does so for its
  counties, and takes `moes=`.

### Changed
- `apply_crosswalk` and `recode_counties` keep the data's `attrs`
  (they returned none), except the level, geography and vintage, which
  the crosswalk may have changed.  The data's own year moves to
  `attrs['source_vintage']`, which `harmonize` now records too, since it
  sets `attrs['vintage']` to the year of the target geographies.  Use
  `source_vintage` for inflation adjustment and `period_overlap`: two
  results harmonized to the same geographies otherwise look like the
  same year.
- `apply_crosswalk` keeps the geography code columns, `GEO_ID` and
  `ucgid` only for a target with its source's GEOID: a renamed county
  kept its old codes.
- `geoid` uses a `GEOID` column when there is no `GEO_ID` or `ucgid`
  column and no recorded geography columns.

### Fixed
- `get_cpi(..., email=...)` no longer fails when uscensus is imported
  from a source tree that was never installed (no package metadata for
  the version in its User-Agent).

## [1.3.0] - 2026-12-26

### Added
- `variable_history` and `avariable_history` follow a table's variables
  across vintages by their labels (same, normalized, a heading added or
  removed, or a flagged fuzzy suggestion), since the Census Bureau
  renumbers variables and reuses their IDs: `REUSED` marks where the
  same ID means other data.
- `get_block_assignments` and `block_crosswalk` (with async twins;
  `uscensus.geo.assignments`): each 2020 census block's place, county
  subdivision, voting district, school districts, and districts in
  every congressional plan (116th through 120th Congress) and state
  legislative plan (2018 through 2026), from the 2020 block assignment
  files and the Redistricting Data Office's block equivalency files; and
  exact crosswalks by block population between any two of those levels,
  counties, tracts and block groups.  District levels need an explicit
  plan.
- `get_block_assignments` and `block_crosswalk` support American Indian,
  Alaska Native and Native Hawaiian areas (the Census Data API's three
  levels of them) and ZCTAs (by each block's internal point, from
  TIGERweb's 2020 boundaries, which is exact).  `block_crosswalk`
  accepts several states, for geographies that cross state lines.
- `harmonize` moves congressional and state legislative district data
  between plans (on 2020 blocks: the 116th Congress and the 2018
  legislatures onward), and `district_plan` says which plan each ACS
  and census vintage uses, as the Census Data API names its districts.
- `area_weights` and `population_weights`/`apopulation_weights`
  (`uscensus.geo.interpolation`): crosswalks between geographies that
  no relationship file covers, such as school districts or areas drawn
  locally, by the area of each overlap or by the 2010 or 2020 census
  population (or housing units) of the blocks in it, from TIGERweb.
  `controls=` scales each county's (or county subdivision's) blocks to a
  year's population estimates, for years between censuses.
- `apply_crosswalk(..., moes=...)` and `harmonize(..., moes=...)` move
  margins of error of counts: each is scaled by its weight, and a
  target's margin is the square root of the sum of their squares
  (handbook chapter 8, formula 1).

### Changed
- TIGERweb queries of more than one page request the rest up to four
  pages at a time (`MAX_CONCURRENT_PAGES`), after the first and a count:
  Texas's block ZCTAs take about 60 seconds instead of 130.
- `harmonize` combines its steps into one crosswalk before applying it.
  Counts are unchanged; a geography that one step splits and another
  puts back together now keeps its other columns, and its whole margin
  of error.

## [1.2.0] - 2026-12-26

### Added
- `difference_p_value`: the two-sided p-value of the difference between
  two ACS estimates.
- `significant_difference(..., method=...)` corrects for multiple
  comparisons: `'holm'`, `'bonferroni'` or `'fdr_bh'`
  (Benjamini-Hochberg), applied across the comparisons in the arrays or
  Series given.  The results match statsmodels' `multipletests`, which
  is not a dependency; pass `difference_p_value`'s p-values to it for
  other corrections.

## [1.1.0.post1] - 2026-12-26

A post-release: only the documentation changed, not the code.

### Changed
- The README describes the margin of error, significance test and
  inflation features in its summary and notebook list, and the
  `inflation` extra under Installation.  Its margin of error and
  inflation paragraphs are separate, rather than run together.

## [1.1.0] - 2026-12-26

### Added
- `uscensus.data.moe`: margins of error for estimates derived from ACS
  estimates, by the formulas in chapter 8 of the Census Bureau's
  [ACS handbook](https://www.census.gov/content/dam/Census/library/publications/2020/acs/acs_general_handbook_2020_ch08.pdf):
  `moe_sum`, `moe_proportion`, `moe_ratio`, `moe_percent_change` and
  `moe_product`, with `standard_error`, `coefficient_of_variation` and
  `rescale_moe`.  They work on numbers, NumPy arrays and pandas Series.
- Tests of the difference between ACS estimates, by chapter 7 of the
  [ACS handbook](https://www.census.gov/content/dam/Census/library/publications/2018/acs/acs_general_handbook_2018_ch07.pdf):
  `significant_difference` and `difference_z_score`, with an `overlap`
  argument for estimates of overlapping multiyear periods, the fraction
  of shared years that `period_overlap` computes; and
  `confidence_interval`, with optional natural limits.
- `uscensus.data.inflation`: inflation adjustment of dollar estimates,
  by chapter 10 of the
  [ACS handbook](https://www.census.gov/content/dam/Census/library/publications/2020/acs/acs_general_handbook_2020_ch10.pdf).
  `adjust_for_inflation` and `inflation_factor` take any price index's
  annual averages.  `get_cpi` (and `aget_cpi`) gets them: the R-CPI-U-RS
  the handbook recommends, from the Bureau of Labor Statistics
  spreadsheet, which needs a contact email address and the new
  `inflation` extra (openpyxl); or any series from the BLS API, such as
  `CPI_U`, with an optional registration key.  BLS errors are
  `BLSError`.
- `fetch` and `afetch` take a `method`, e.g. `'POST'`; only GET
  responses are cached.

### Changed
- `QueryBuilder` returns an ACS margin of error of -555555555
  (annotation "*****") as 0 rather than NaN.  The code marks an
  estimate controlled to an independent estimate, whose margin of error
  the Census Bureau says may be treated as zero, so sums of margins
  that include one are no longer NaN.  The annotation column still
  identifies controlled estimates.  With `special_values_as_na=False`,
  the code is returned unchanged, as before.

## [1.0.4] - 2026-12-25

### Added
- The package metadata links to the repository, API documentation,
  changelog, migration guide and issue tracker, which PyPI lists on the
  project page.

## [1.0.3] - 2026-12-25

### Added
- [MIGRATING.md](https://github.com/nkrishnaswami/uscensus/blob/main/MIGRATING.md): a guide to upgrading from version 0.2.4.

### Changed
- The source distribution is a pax tar archive, the format PyPI will
  require, rather than GNU tar.

## [1.0.2] - 2026-12-25

### Changed
- The `query` docs explain when pandas drops a result's `attrs`, or
  leaves them out of date.
- The README links to the example notebooks and license with full GitHub
  URLs, so they work on PyPI as well as GitHub.

## [1.0.1] - 2026-12-21

### Security
- A client from `make_client(key=...)` adds the Census Data API key only
  as it sends a request, and only to `https://api.census.gov`.  The key
  used to be a default parameter of the client, so it was:
  - in the URLs httpx logs at INFO level;
  - sent to other hosts by requests not made with `fetch` or `afetch`,
    including the geocoder's when `CensusBulkGeocoder` was given such a
    client;
  - sent unencrypted if an `http:` URL was requested; and
  - in the request attached to responses and errors, and in some of the
    bulk geocoder's error messages.

  If you may have shared logs with the key in them, request a new one.
- Error messages leave out an API key that a server's response repeats.
- `with_geometry` ignores values that can't be GEOIDs, which could have
  changed its TIGERweb query.

### Fixed
- `FilePersister` takes its paths literally: with `[`, `*` or `?` in
  them, it could delete or merge files in other directories.

## [1.0.0] - 2026-12-21

### Added
- `uscensus.geo.contained_within` (and `acontained_within`): the
  geographies of one level inside others by area, for those that don't
  nest, e.g. the tracts or ZCTAs in a city.  Each gets its share of area
  inside, from TIGERweb's full-resolution boundaries for the vintage, and
  those with at least `min_share` (by default 0.5) are kept.
- Maps (`uscensus.geo.maps`):
  - `with_geometry` (and `awith_geometry`) attaches each row's boundary,
    from TIGERweb for the data's vintage, to Census Data API results;
    `QueryBuilder.with_geometry()` returns a GeoDataFrame from the query.
  - `shift_states` moves Alaska, Hawaii and Puerto Rico (with the Virgin
    Islands) under the contiguous states, for national maps.
  - `erase_water` (and `aerase_water`) removes lakes, rivers and coastal
    water, which TIGERweb's boundaries include.
  - `plot_map` draws a choropleth map with sensible defaults. It needs
    matplotlib (and mapclassify for `scheme`): install `uscensus[maps]`.
- `QueryBuilder.set_geo_within`: query data for those geographies
  directly, e.g. `.set_geo_within('tract', 'place', '4459000')`, adding
  `WITHIN` and `SHARE` columns.
- `uscensus.geocode` exports `Persister`, the base class for your own
  persisters.

### Changed
- The bulk geocoder's blocking methods (`geocode_rows`, `geocode_cols`,
  `geocode_df`) no longer run the async ones with `asyncio.run`: they
  send chunks from a pool of threads with an `httpx.Client`, so they
  also work where an event loop is running, as in Jupyter.  Every
  method takes `retries=` and `client=` (an `httpx.Client` for the
  blocking methods, an `httpx.AsyncClient` for the async ones), and
  refuses the other kind of client.
- Renamed arguments, for consistency:

  | Before | Now |
  |---|---|
  | `filter_datasets(vintages=[2022])` | `filter_datasets(vintage=2022)` (or a list of years, as for `Catalog.search`) |
  | `filter_datasets(tags=...)` | `filter_datasets(tag=...)` |
  | `geoid(data=...)` | `geoid(df=...)` |

- `simplify=0` means full resolution in every function that takes it
  (`query_features` and `get_boundaries` used to send it to TIGERweb).
- Clients from `make_client` use the package's own cache, replacing
  httpx-caching (an unmaintained alpha):
  - Successful (200) responses to GETs are kept for `cache_days` days,
    except those marked `no-store` (the geocoder's).
  - The servers' other caching headers are ignored, so TIGERweb
    responses, which say `max-age=0`, are now cached too.
  - Error responses and redirects are never cached.

  `make_client`'s `cache` is now the path of an SQLite file (or
  `':memory:'`), a `Cache` (`SqliteCache`, or your own subclass), or None
  (the default) for no cache. `sync=True` (the default) makes an
  `httpx.Client` and `sync=False` an `httpx.AsyncClient`, whatever the
  cache.

  | Before | Now |
  |---|---|
  | `make_client(cache=SyncSqlAlchemyDataStore('sqlite:///census-cache.db'))` | `make_client(cache='census-cache.db')` |
  | `make_client(cache=AsyncSqlAlchemyDataStore('sqlite+aiosqlite://'))` | `make_client(cache=':memory:', sync=False)` |
  | `make_client(cache=SyncNopDataStore())` | `make_client()` |

- `fetch` and `afetch` work with any `httpx.Client` or `httpx.AsyncClient`,
  not only ones from `make_client`.

### Removed
- `uscensus.util.datastores` and its datastores
  (`SyncSqlAlchemyDataStore`, `AsyncSqlAlchemyDataStore`,
  `SyncNopDataStore`, `AsyncNopDataStore`), and the dependencies on
  httpx-caching and aiosqlite (SQLAlchemy no longer needs its `asyncio`
  extra).
- The dependency on async-property, which looks unmaintained: the
  `a`-prefixed properties (`await dataset.avariables`, ...) use a small
  descriptor of the package's own, and type checkers now see the
  awaited value's type.

### Fixed
- A request retried after a connection error or timeout is logged as a
  warning, rather than as an error with an empty traceback
  (`NoneType: None`).
- `CensusBulkGeocoder.geocode_rows` (and the other geocoding methods)
  raise `ValueError` for negative `retries`, which used to skip every
  chunk and return no results.

### Security
- The cache no longer stores the Census Data API key.  httpx-caching
  keyed responses by their whole URL, so cache files from earlier
  versions contain the key in plain text: delete them (the new cache
  doesn't read them anyway).

## [0.6.0] - 2026-12-20

### Added
- `uscensus.util` exports the sync datastores (`SyncSqlAlchemyDataStore`,
  `SyncNopDataStore`) as well as the async ones.
- Every error the package raises about a Census service is a
  `CensusError` (from `uscensus.util`), so one `except CensusError`
  catches them all:
  - `CensusHTTPError`: an error status, after any retries, with `url`,
    `status_code` and the raw `response`;
  - `CensusConnectionError`: no usable answer (a connection failure,
    timeout or unreadable response) after the retries;
  - `CensusKeyError`: the Census Data API turned a request away for a
    missing or invalid key;
  - `NoMatchingGeoLevelError` is now a `CensusError` as well as a
    `ValueError`.

  The httpx error, where there was one, is the `__cause__`.

### Changed
- API names and signatures are made uniform before 1.0:

  | Before | Now |
  |---|---|
  | `make_client(cache=..., sync=True)` | `make_client(cache=...)`: the client is sync or async to match the datastore; `cache` is optional (no caching), and `sync` is only needed without one (sync by default) |
  | `make_client(heuristic=ExpiresAfterHeuristic(days=30))` | `make_client(cache_days=30)` |
  | `fetch(url, session)`, `afetch(url, session)` | `fetch(client, url)`, `afetch(client, url)` |
  | `session=` (boundaries, codes, ZCTA, crosswalk, `harmonize`, single geocoding) | `client=`, as in the rest of the package |
  | `CensusBulkGeocoder.async_geocode_rows`, `async_geocode_cols`, `async_geocode_df` | `ageocode_rows`, `ageocode_cols`, `ageocode_df` |
  | `geocode_cols(..., zip5)` | `geocode_cols(..., zip_code)` |
  | `Persister.persistTemp`, `persistFinal` | `save_chunk`, `finish` |
  | `FilePersister(tempOut, finalOut)` | `FilePersister(chunk_template, path)` |
  | `Dataset.weight_avariables`, `required_avariables` | `aweight_variables`, `arequired_variables` |

- The bulk geocoder's result columns are renamed to match the single
  geocoder's.  To get the old names back:

  ```python
  results.rename(columns={
      'KEY': 'Key', 'INPUT_ADDRESS': 'In.Address', 'MATCH_STATUS': 'Match',
      'MATCH_TYPE': 'Exact', 'MATCHED_ADDRESS': 'Geo.Address',
      'LON_LAT': 'Geo.Lon.Lat', 'TIGER_LINE_ID': 'Geo.TIGER.LineID',
      'SIDE': 'Geo.TIGER.Side', 'STATE': 'Geo.FIPS.State',
      'COUNTY': 'Geo.FIPS.County', 'TRACT': 'Geo.Tract', 'BLOCK': 'Geo.Block',
  })
  ```

- State and county boundaries and codes default to the newest boundary
  files (2025, `uscensus.geo.boundaries.DEFAULT_VINTAGE`) rather than
  2021.  Pass `vintage=` to keep another.
- `TabulationQueryBuilder.add_recode` raises `TypeError`, not
  `ValueError`, for a value that isn't a string, an integer or a
  `RecodeRange`.
- Dependencies are refreshed (pandas 3.1, geopandas 1.2, SQLAlchemy 2.1,
  httpx 0.29, aiosqlite 0.22), and `numpy`, which the package imports, is
  declared.
- Requests no longer raise httpx's errors: catch `CensusHTTPError`
  instead of `httpx.HTTPStatusError`, and `CensusConnectionError`
  instead of `httpx.TransportError` or `httpx.HTTPError` (including
  from `CensusBulkGeocoder`, which now also retries the other httpx
  request errors).

### Removed
- The top-level `uscensus` module no longer re-exports `CensusError`,
  `CensusBulkGeocoder`, `get_state_codes`, `get_county_codes`,
  `get_state_boundaries` and `get_county_boundaries`.  Import them from
  their modules: `from uscensus.util import CensusError`,
  `from uscensus.geocode import CensusBulkGeocoder`, and
  `from uscensus.geo import get_state_codes` (and the rest).
- The `uscensus.tiger` alias of `uscensus.geo`, deprecated in 0.5.0, and
  its old module names (`uscensus.tiger.states` and the rest).  Import
  from `uscensus.geo` instead (`uscensus.geo.boundaries` for
  `uscensus.tiger.states`).

## [0.5.0] - 2026-12-20

### Added
- County subdivision and place codes (`get_county_subdivision_codes`,
  `get_place_codes`), from the Census Bureau's 2020 reference files, and
  GNIS feature IDs with their Census codes (`get_gnis_codes`), from the
  USGS Geographic Names Information System, in `uscensus.geo.codes`.
- Matching names as people write them to those codes, or to county
  codes, in `uscensus.geo.names`: `match_names` for a DataFrame of
  names within their states and counties, `find_names` to list the
  candidates for one name, and `normalize_name`. It handles accents,
  "St."/"Saint", "&"/"and", spacing ("LaSalle"), descriptors ("City
  of", "charter township", "County") and spelling variants, and leaves
  names that match several areas ambiguous unless told what to prefer.
- `get_county_codes` returns `NAMELSAD` ("Richmond city", "Richmond
  County") too.
- County code changes, in `uscensus.geo.counties`: `county_changes` lists
  the changes of county codes since 1990 (renames, merges, splits, and
  Connecticut's 2022 planning regions) with population weights;
  `county_crosswalk` gives the weights between two years, following
  chains of changes; and `recode_counties` recodes county data to a
  later year's counties, splitting and adding up count columns.
- Crosswalks between 2010 and 2020 census geographies, in
  `uscensus.geo.crosswalk`: `get_crosswalk` gives the weights for tracts,
  block groups, county subdivisions, places and ZCTAs, by land area from
  the Census Bureau's relationship files or, for tracts and block groups,
  by population (each block's census population split by land among the
  blocks it became); `apply_crosswalk` moves data with them, splitting
  and adding up count columns.
- Geocoding one address or point, in `uscensus.geocode.single`:
  `geocode_point` returns the Census geographies containing a point (any
  vintage's: e.g. the 2020 census's tracts), and `geocode_address` an
  address's location and geographies, from the Census Geocoder's
  single-request services.  Each call takes exactly one point or
  address, so it can't flood the shared service; many addresses go to
  `CensusBulkGeocoder`.
- Joining results across years, in `uscensus.geo.harmonization`:
  `harmonize` moves Census Data API results onto another result's (or
  year's) geographies, working out the steps from the results' `attrs`:
  county code changes in GEOIDs, Connecticut's planning regions, and the
  2010-2020 crosswalks.  `census_geography` says which census's tracts,
  block groups or ZCTAs a dataset's vintage uses (the ACS switched tracts
  in 2020 and ZCTAs in 2021).
- `QueryBuilder` results record their level, dataset and vintage in
  `df.attrs['level']`, `df.attrs['dataset']` and `df.attrs['vintage']`.
- ZIP codes, in `uscensus.geo.zcta`: `get_zcta_relationships` lists how
  2020 ZIP Code Tabulation Areas overlap counties, county subdivisions and
  places, with land shares, from the Census Bureau's relationship files;
  `assign_zips` assigns ZIP codes to the geography with the most of their
  land (optionally only above `min_share`); and `normalize_zip` cleans up
  ZIP+4 codes and ZIP codes that lost their leading zeros.
- Example notebooks for geography (`Geography example.ipynb`) and the
  geocoder (`Geocoder example.ipynb`); the Census Data API notebook now
  also shows special values, validation errors, `search_variables_across`,
  `set_descriptive`, `set_avg` and `fetch`.

### Changed
- `uscensus.tiger` is renamed `uscensus.geo`, since it covers more than
  TIGERweb, and `uscensus.tiger.states` is renamed
  `uscensus.geo.boundaries`.

### Deprecated
- `uscensus.tiger` and its modules (`uscensus.tiger.tigerweb`,
  `uscensus.tiger.states`) still work, as aliases of the new names, but
  warn when imported.

### Fixed
- A request the Census Data API turns away for a missing or invalid key
  raises `CensusError` saying so, rather than failing to parse the page
  it redirects to.  Data queries need a key now; `make_client`'s
  documentation no longer says light use works without one.
- An async client with an in-memory SQLite cache (`sqlite+aiosqlite://`)
  failed with "no such table" when requests ran concurrently: each
  connection had its own empty database. The datastore now keeps one
  connection for an in-memory database and runs one operation at a time.
- `parse_lonlat` and `to_geodataframe` failed on results with unmatched
  addresses; those now have no geometry.

## [0.4.0] - 2026-12-18

### Removed
- The legacy Discovery interface: `DiscoveryInterface`,
  `AsyncDiscoveryInterface`, `CensusDataEndpoint` and
  `AsyncCensusDataEndpoint`. Use `uscensus.data` (`Catalog`,
  `QueryBuilder`, `TabulationQueryBuilder`) instead; see
  [Data API example.ipynb](Data%20API%20example.ipynb).
- The Whoosh and MongoDB text indexes, and the `whoosh` and `pymongo` extras.
- The `Census-example` and `Census-async-example` notebooks, which used the
  Discovery interface.
- `uscensus.tiger.tiger_api.get_tigerweb_catalog()` and the `arcgis` extra,
  replaced by `uscensus.tiger` below.
- `setup.py` and `setup.cfg`; the package builds from `pyproject.toml` (with
  uv's build backend).
- `GetCountyShapes.ipynb`, which fetched county shapes from a 2015 TIGERweb
  layer by hand; use `uscensus.tiger.get_boundaries`.
- `uscensus.util.DBAPIQueryHelper`, `uscensus.util.ensuretext`,
  `uscensus.util.types` and `DBError`, which nothing in the package used.
- `uscensus.util.textindex` (`TextIndex`, `AsyncTextIndex`, `SqliteFts5Index`),
  which only the Discovery interface used. Use the search methods below.

### Added
- API documentation, built with pdoc (`uv run docs/build.py`) and published at
  https://nkrishnaswami.github.io/uscensus/.
- `uscensus.data` exports `Dataset` and `Group`.
- Full-text search at each step towards a query (`uscensus.data.search`):
  `Catalog.search` ranks datasets by title, API path and description (with
  `vintage` and `latest` filters); `Dataset.search_groups` ranks a dataset's
  tables; `Dataset.search_variables` ranks its variables, preferring a table's
  totals and the tables that best match; `search_variables_across` searches
  several datasets. Each returns a DataFrame and builds an in-memory SQLite
  FTS5 index the first time it is used.
- `uscensus.tiger`: TIGERweb boundaries as GeoDataFrames, queried directly
  through the package's caching clients (sync and async), without `arcgis`.
  `list_layers` and `find_layer` find a geography's layer by name and vintage
  (full resolution, or generalized at 500K/5M/20M); `query_features` filters by
  state, county, SQL `where`, point or bounding box, pages automatically and
  retries smaller pages when a response is too large, and can simplify
  geometry; `get_boundaries` returns boundaries indexed by GEOID.
- `uscensus.tiger.geoid()` computes TIGERweb GEOIDs for Census Data API
  results (from `GEO_ID`/`ucgid` or the geography columns), and query results
  record their geography columns in `DataFrame.attrs['geography']`, so data
  joins to boundaries in one line.
- `Dataset.aload()` loads a dataset's metadata with an async client, so the
  query builders, filters and `aquery()` work with an `httpx.AsyncClient`.
- `QueryBuilder` splits field lists longer than the API's 50-variable limit
  across requests and joins the results.
- `QueryBuilder.set_ucgid()` selects geographies by UCGID.
- `QueryBuilder.set_descriptive()` returns column labels in
  `DataFrame.attrs['labels']`.
- `QueryBuilder.set_fields(..., annotations=True)` also requests the
  annotation field of each field that has one (e.g. `B19013_001EA` for an ACS
  estimate, `P13E_001NA` for a decennial count), which explains special values
  and qualifies others (e.g. `250,000+`).
- `uscensus.data.specialvalues`: each program's special values
  (`SpecialValue`: code, annotation and meaning), and `special_values(dataset)`
  to look them up. Add an entry to `SPECIAL_VALUES_BY_PROGRAM` to handle
  another program.
- `NAME` is accepted on aggregate datasets that don't list it in their
  variables.
- Validation of `time` predicates against the forms the API accepts.
- `Dataset.examples` and `Dataset.sorts` (and their async forms).
- `Persister.close()` and context-manager support for geocoder persisters.
- `NoMatchingGeoLevelError`, which is both an `ExceptionGroup` and a
  `ValueError`.

### Changed
- Continuous integration runs on GitHub Actions (tests on Python 3.11 to 3.14,
  plus ruff and mypy), replacing the defunct Travis CI configuration.
- Docstrings follow Google style, with Markdown, so API documentation can be
  generated (e.g. `pdoc --docformat google`); the main classes and functions
  now document their arguments, results and errors. The geocoder's sync methods
  are named `geocode_rows` etc. in tracebacks and docs, rather than
  `async_geocode_rows`.
- Coverage: `uv run pytest --cov` reports line and branch coverage
  (pytest-cov is a dev dependency), and CI shows a coverage summary.
- Tests that call live Census services are marked `network` and skipped by
  default (run them with `pytest -m network`). CI runs only the offline tests.
- The lockfile installs on Python 3.14: pyproj, shapely, pyogrio, pydantic and
  greenlet were locked at releases without 3.14 wheels.
- `uscensus.data` is now the Census Data API wrapper (`Catalog`,
  `QueryBuilder`, `TabulationQueryBuilder`, `filter_datasets`, ...), in place
  of the Discovery interface it held before. It was developed as
  `uscensus.incremental`, which no release contained.
- The state and county code and boundary helpers moved from
  `uscensus.data.states` to `uscensus.tiger.states`, and are exported from
  `uscensus.tiger`. Importing them from `uscensus` works as before.
- Special values become NaN in numeric columns by default, so they cannot
  distort arithmetic: the six ACS codes (e.g. -666666666) in ACS datasets, and
  -666666666 in decennial census datasets. Other programs and microdata have
  none. Pass `QueryBuilder(..., special_values_as_na=False)` to keep them. The
  reason for each is in the field's annotation column; request those with
  `annotations=True`. An ACS margin of error of -555555555 (annotation
  `*****`) marks a controlled estimate, whose margin of error is effectively
  zero rather than unknown.
- `QueryBuilder` rejects fields requested more than once, and fields also in
  the requested group (which includes `NAME` and `GEO_ID`), since the API
  would return them twice.
- Every result column matching a known variable is typed, not only requested
  fields; annotation (`EA`/`MA`) columns stay strings.
- The sync and async forms of `fetch` and of the state and county helpers
  share their logic, so they no longer drift apart (as the two bugs above
  did). The `async-cache` dependency is gone.
- The client's API key is sent only to `api.census.gov`, not to TIGERweb,
  `www2.census.gov` or other hosts.
- HTTP errors raise at once for 4xx responses (only 5xx and 429 are retried),
  and their messages include the server's error text without the API key.
- The bulk geocoder raises `httpx.HTTPStatusError` when a chunk still fails
  after its retries, instead of returning results without it.
- `FilePersister.prepare()` deletes chunk files left by earlier runs.
- Variables marked `required: "default displayed"` are no longer treated as
  required.

### Fixed
- `CensusBulkGeocoder` failed every full-size batch: its client used httpx's
  5-second default timeout, but the service takes 10-20 seconds for the default
  1000-address chunk. Its client now allows 10 minutes to read a response (the
  new `timeout` argument changes this).
- `CensusBulkGeocoder` retried only error responses; it now also retries
  connection errors and timeouts.
- The async state and county helpers (`aget_state_boundaries`,
  `aget_county_boundaries`, `aget_state_codes`, `aget_county_codes`) always
  failed with `RecursionError`: their cache (`async-cache`'s `AsyncLRU`)
  recursed forever hashing the httpx client.
- `get_county_boundaries` and `get_county_codes` raised `KeyError` when given a
  state name (e.g. `state='Alabama'`); they looked for a nonexistent
  `STATENAME` column.
- `get_state_boundaries`, `get_county_boundaries` and the code lookups failed
  for any vintage but 2021: the download URL hard-coded the 2021 folder.
- The API key given to `make_client` was never sent with requests.
- The Census Data API wrapper could not parse the current catalog format, so no
  catalog loaded.
- Queries on datasets with a default geography sent `for=:`, which the API
  rejects.
- Tabulation recodes failed: they were serialized with a nonexistent method
  and sent as `recode%2BNAME`, which the API rejects.
- Recode validation failed on non-numeric value codes and built huge sets for
  large value ranges.
- Empty (204 No Content) results raised a JSON decode error.
- Geography level selection ignored the `in` geographies given.
- Copying a dataset wrapper recursed forever.
- Dataset filters failed on missing metadata fields.
- A required `for` variable (e.g. in 1986 County Business Patterns) was
  treated as a field to request.
- `SqlAlchemyPersister` failed on any geocoding chunk of more than one
  address.
- The bulk geocoder failed on empty input and left its HTTP client open.
- `FilePersister` failed on paths without a directory component.

## [0.3.0] and earlier

No changelog was kept for these versions.
