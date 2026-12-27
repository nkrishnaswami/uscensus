# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

`uscensus` wraps Census Bureau web services: the Census Data API (`uscensus.data`),
TIGERweb boundaries and cartographic boundary files (`uscensus.geo`), and the bulk
geocoder (`uscensus.geocode`). Results come back as pandas DataFrames or GeoDataFrames.
Call it the "Census Data API", its proper name, rather than "the data API".

## Commands

The project uses uv; the dev tools are in the default dependency group.

```bash
uv sync                                   # install, including dev tools
uv run pytest                             # offline tests (network tests are deselected)
uv run pytest -m network                  # only the tests that call live Census services
uv run pytest -m ""                       # everything
uv run pytest --cov                       # with line and branch coverage of uscensus
uv run pytest test/data/test_search.py::test_dataset_search_ranks_and_filters
uv run ruff check .
uv run mypy uscensus
uv run docs/build.py                      # API docs (pdoc) into docs/_build
uv build
```

- **Lockfile:** CI runs `uv sync --locked` on Python 3.11–3.14, so after changing dependencies run `uv lock` and commit `uv.lock`.
- **CI:** `.github/workflows/ci.yml` runs ruff, mypy and the offline tests with coverage, failing below 100% line and branch coverage (summary on the 3.13 job). Cover new code with offline tests; exclude only typing overloads and `raise AssertionError('unreachable...')` after loops whose last pass returns or raises (`[tool.coverage.report] exclude_also`). Branch protection on `main` requires the `lint` and `test (3.11)`–`test (3.14)` checks to pass before merging; if the Python matrix changes, update the required checks too. The pre-commit hooks run the locked ruff and mypy through `uv run`, so they match CI; don't pin separate tool versions there.
- **Packaging:** `pyproject.toml`, with the uv build backend (0.14 or newer, which writes sdists in the pax tar format PyPI will require).
- **Releases:** `.github/workflows/publish.yml` uploads to PyPI by trusted publishing (no token) when a GitHub release is published, or by hand (`gh workflow run publish.yml -f tag=vX.Y.Z`). It fails unless the tag is `v` plus the `pyproject.toml` version. PyPI trusts only that filename in the `pypi` environment, which deploys only from `v*` tags and `main`, so don't rename either.
- **API docs:** `docs/build.py` runs pdoc over the modules in its `MODULES` list (add new public submodules there); `.github/workflows/docs.yml` publishes them to GitHub Pages (https://nkrishnaswami.github.io/uscensus/) on pushes to `main`.

## Tests

- **Network marker:** mark every test that reaches a live service `@pytest.mark.network`. `--strict-markers` is on, and the offline suite has to pass with no network. Right now that's the three live tests in each of `test/geo/test_boundaries.py` and `test/geocode/test_bulk.py`, one in `test/data/test_history.py`, two in `test/data/test_inflation.py` (the BLS API, which uses `[bls] api_key` from `~/.census` as the registration key if there is one, and skips when the API refuses, e.g. at the daily limit; and the R-CPI-U-RS spreadsheet, which needs `[bls] email` in `~/.census` and skips without one), two in each of `test/geo/test_harmonization.py` and `test/geo/test_assignments.py`, and one in each of `test/geo/test_codes.py`, `test/geo/test_containment.py`, `test/geo/test_maps.py`, `test/geo/test_zcta.py`, `test/geo/test_crosswalk.py`, `test/geo/test_interpolation.py` and `test/geocode/test_single.py`. The live tests in `test_crosswalk.py` and `test_harmonization.py` need a key in `~/.census` and skip without one; the rest of those files use fakes.
- **No network in unit tests:** use `httpx.MockTransport` or a fake service class, as in `FakeTigerWeb` (`test/geo/test_tigerweb.py`, and a geometric one in `test/geo/test_containment.py`), `FakeBoundaryServer` (`test/geo/test_boundaries.py`, which writes a small boundary-file geodatabase at test time), `FakeReferenceServer` (`test/geo/test_codes.py`), `FakeRelationshipServer` (`test/geo/test_zcta.py`), `FakeServer` (`test/geo/test_crosswalk.py`, relationship files plus block populations from the Census Data API), `FakeTigerWeb` for counties and blocks (`test/geo/test_interpolation.py`), `FakeServer` for block assignment and equivalency zips built in memory plus TIGERweb blocks (`test/geo/test_assignments.py`), `FakeApi` (`test/data/test_history.py`, group documents built in memory), `MockGeocoder` (`test/geocode/test_bulk.py`) and `FakeGeocoder` (`test/geocode/test_single.py`). Use separate sync and async transports: one object that implements both makes the caching client treat it as async.
- **Sample data:** `test/sample_data/` holds real API documents (catalog `data.json`, ACS `variables.json`/`groups.json`, geography, microdata). `test/conftest.py` serves them through mock-transport clients (e.g. `httpx_client_full_sync` and `httpx_client_full_async`).
- **pytest-asyncio:** it runs in strict mode, so async tests need `@pytest.mark.asyncio`.
- **No stray files:** tests mustn't write into the working tree. Use `tmp_path` or an in-memory cache (`':memory:'`). `test_boundaries.py` caches downloads in `testing.db`, which is gitignored.

## Architecture

**HTTP and caching (`uscensus/util/webcache.py`):**
- `make_client(cache=..., key=..., sync=...)` builds a plain `httpx.Client` (or `httpx.AsyncClient` with `sync=False`). `cache` is a path, `':memory:'`, a `Cache` or None.
- **Cache (`uscensus/util/cache.py`):** the package's own cache, not an HTTP-caching library. Transport wrappers (`_CachingTransport`, `_AsyncCachingTransport`) share one `_Policy`:
  - It keeps 200 responses to GETs for `cache_days`, skipping `no-store`, and ignores the servers' other caching headers. The Census Data API and TIGERweb send no usable lifetimes or validators.
  - Cache keys are the URL without the API key, so the key is never stored. Keep it that way.
  - Storage is a `Cache` (`SqliteCache`: `sqlite3` with a lock); async clients call it through `asyncio.to_thread`.
- All requests go through `fetch(client, url, ...)` and `afetch`. These retry, and raise `CensusHTTPError` with the server's explanation from the response body, leaving the key out of messages and logs, or `CensusConnectionError` (from the httpx error) once the retries are used up. The Census Data API answers data queries without a valid key by redirecting to `missing_key.html` or `invalid_key.html`, which raises `CensusKeyError`.
- **Errors (`uscensus/util/errors.py`):** everything raised about a service is a `CensusError`; argument mistakes stay `ValueError`/`TypeError`. Don't let httpx errors escape or subclass them: raise a `CensusError` `from` the httpx error, so httpx stays an implementation detail.
- The API key is added by `_KeyTransport`/`_AsyncKeyTransport` as a request is sent, only for `https://api.census.gov`. Never put it in the client's params or a request the client sees: httpx logs those URLs at INFO, and they're reachable from responses and errors. `_build_request` still strips a `key` from other clients' params for other hosts.
- The sync and async paths share helpers (`_prepare`, `_attempts`, `_outcome`). Keep them paired rather than duplicating the logic.

**Census Data API (`uscensus/data/`):**
- **`model.py`:** pydantic v2 models of the API's JSON documents (`USCensusBaseModel`).
- **`wrappers.py`:** wraps the models (`_ModelDelegate`) and fetches linked documents lazily. `Catalog` → `Dataset` → variables, groups, geography, tags, examples. Each linked document is a pair: a `cached_property` (e.g. `variables`) and an `_async_cached_property` (`avariables`), the package's own descriptor.
  - With an `AsyncClient`, call `await dataset.aload()` first. That fills the sync caches, so the sync-only consumers (query builders, filters, search) then work. Without it they raise a `CensusError` saying the document hasn't been loaded.
- **`query.py`:** builds and checks queries.
  - `QueryBuilder` (aggregate data) and `TabulationQueryBuilder` (microdata tabulation and recodes) check fields, groups and `for`/`in` geographies against the dataset's metadata before fetching. `query()` and `aquery()` share `_prepare_fetch_args`.
  - The geography columns are recorded in `df.attrs['geography']`, and the level, dataset and vintage in `attrs['level']`, `attrs['dataset']` and `attrs['vintage']` (for `harmonize`).
- **`specialvalues.py`:** special values that differ by program (ACS and decennial; e.g. ACS `-666666666`). They become NaN unless `special_values_as_na=False`.
- **`moe.py`:** significance tests for ACS estimates (with the overlap adjustment for multiyear periods, `period_overlap`) and confidence intervals, by the ACS handbook's chapter 7 (2018), with p-values and multiple-comparison corrections (`significant_difference(method=...)`: Bonferroni, Holm, Benjamini-Hochberg, implemented here and checked against statsmodels' `multipletests`, which is deliberately not a dependency), and margins of error for derived estimates (sums, proportions, ratios, percent change, products), by chapter 8 (2020). Docstrings cite formulas as "chapter N, formula M", since the chapters number them separately. Pure, element-wise functions on numbers, arrays and Series, with no requests, so no async twins. `QueryBuilder` returns the controlled-estimate margin (`specialvalues.CONTROLLED_MOE`) as 0 rather than NaN, so they can use it.
- **`inflation.py`:** chapter 10's inflation adjustment (`adjust_for_inflation` takes any index's annual averages) and `get_cpi`/`aget_cpi`.
  - The R-CPI-U-RS the handbook recommends is only a spreadsheet on bls.gov, which blocks automated clients that do not identify a contact, so it needs the caller's email address (sent in the User-Agent; never use the user's own without asking) and openpyxl (the optional `inflation` extra; pandas imports it). Any other series is a BLS API series ID: keep series dynamic, with constants (`CPI_U`, `C_CPI_U`) for common ones.
  - BLS API requests are POSTs with the registration key in the JSON body, so it is neither logged (httpx logs URLs) nor cached (only GETs are).
- **`search.py`:** ranked full-text search: `Catalog.search`, `Dataset.search_groups`, `Dataset.search_variables`, `search_variables_across`.
  - It builds in-memory SQLite FTS5 indexes (porter stemming, BM25) lazily, the first time each is searched.
  - Ranking depends on tuned constants, each explained in a comment: program-name expansion, `DESCRIPTION_WEIGHT`, `DEPTH_PENALTY`, group and variable priors, group-rank weighting. Re-check results against live data after changing them.
- **`history.py`:** `variable_history` follows a table's estimate (`E`) and percent (`PE`) variables across vintages by label, from each vintage's group document (`/data/{year}/{dataset}/groups/{group}.json`), chaining adjacent vintages outward from the base. Steps: `same`, `normalized` (case, spacing, hyphens between words, apostrophes, trailing colons, years, a percent's leading 'percent'), `ancestors` (same leaf, one's ancestors a subset of the other's), `fuzzy` (`difflib`, `DEFAULT_CUTOFF`, estimates must agree on being a percent); a step sees only targets no earlier match took, competing claims go to the most similar and the rest retry, ties are `ambiguous`. A later vintage's `MATCH` is the weakest step on the way; `REUSED` marks the base ID meaning other data. A 404 means no such table that vintage (skipped, logged). Checked against DP02 2013–2023 (renumbered 2019) and B19001. `variable_renames` turns a history into per-vintage `{that vintage's ID: base ID}` maps (margins of error by `E`→`M`, `PE`→`PM`) for `set_fields` and `rename`.
- **`filters.py`:** `filter_datasets` (exact filters on the catalog and metadata).

**Geography (`uscensus/geo/`):**
- **`tigerweb.py`:** calls the TIGERweb ArcGIS REST services directly, with no arcgis dependency.
  - Request logic is written as generators that yield `(url, params)` and receive the parsed response. `_run` drives them with a sync client and `_arun` with an async client, so the logic exists once.
  - It handles paging (`resultOffset`/`exceededTransferLimit`): the first page alone, then, if there are more, a count (`returnCountOnly`) and the rest as one list of requests, which `_run` sends from a thread pool and `_arun` with `asyncio.gather`, at most `MAX_CONCURRENT_PAGES` (4: TIGERweb is shared, and 8 dropped connections) at a time. It shrinks the page on empty or oversized responses, and ArcGIS errors returned with status 200 (`TigerWebError`).
  - `geoid()` builds GEOIDs from Census Data API geography columns, for joins.
- **`boundaries.py`:** downloads cartographic boundary files (GENZ geodatabases on www2.census.gov) for states and counties, with state lookup by FIPS, USPS code, name or GNIS ID.
- **`codes.py`:** county subdivision and place code tables from the 2020 reference files (`codes2020/`, pipe-delimited), and GNIS Federal Codes (USGS staged downloads; national or per-state zips). The Census `*NS` codes are GNIS IDs, so `GNIS_ID` is zero-padded to 8 digits to join on.
- **`names.py`:** `match_names` and `find_names` match names to any of those tables (or county codes) in steps: exact, normalized, compact, then fuzzy (`difflib`, `DEFAULT_CUTOFF`). The first step with a match decides, ties are left `'ambiguous'` unless the name's own descriptor or `prefer` breaks them, and a county that doesn't match falls back to the state. It never falls back from one geography (e.g. places) to another (county subdivisions).
- **`counties.py`:** county code changes since 1990 as a hand-kept table (`_CHANGES`, each weight's source in its comment), `county_crosswalk` (chains them between years) and `recode_counties`. Years are data years: a change effective in year Y first appears in Y+1.
- **`crosswalk.py`:** 2010↔2020 crosswalks (`get_crosswalk`) from the `rel2020/` level files (land weights) or the `t10t20/` block files plus each county's block populations (population weights; tracts and block groups only), and `apply_crosswalk`, which `recode_counties` also uses.
  - The files are organized by 2020 state, so weights are shares of the source geography's own total. Whatever no target accounts for (outside every place or ZCTA, or in another state's file) is a row with no `TO_GEOID`, so each source's weights add up to 1.
- **`harmonization.py`:** `harmonize` (named so the module isn't shadowed by the function `uscensus.geo` exports) chains steps worked out from results' `attrs`: Connecticut regions back, county codes back to the source census's (merges checked against the census crosswalk's GEOIDs), the census crosswalk, county codes forward, Connecticut regions forward.
  - `district_plan` encodes which district plan each ACS and census vintage uses (ACS: 113th Congress for 2012–13, 114th 2014–15, 115th 2016–17, 116th 2018–21, 118th 2022–23, 119th 2024; legislatures 2012, 2014, 2016, 2018, 2022, 2024 likewise; the 2020 census uses the 116th and 2018), checked against the districts' names in the Census Data API; past the table, the plan in the results' `NAME` column. Plans before the 116th/2018 are on 2010 blocks and not supported.
  - `census_geography` encodes which census's tracts and ZCTAs a vintage uses (ACS: tracts 2010 for 2010–2019, 2020 from 2020; ZCTAs 2010 through 2020, 2020 from 2021), checked against the live API. Places and ZCTAs are never recoded by county prefix.
- **`assignments.py`:** `get_block_assignments` reads each 2020 block's geography: places, county subdivisions, voting districts, school districts and the plans in effect at the 2020 census (116th Congress, 2018 legislatures, as TIGERweb and the Census Data API name them) from the `baf2020/` block assignment files; later plans (`PLANS`: 118–120th Congress, 2022–2026 legislatures) from the Redistricting Data Office's block equivalency files, whose zips hold the redrawn states' files and (except the 118th and 2022) a national file, filtered by streaming lines. District levels require an explicit `plan` (117 is an alias of 116); never default one, since the right plan depends on the data's year. Blank and all-`Z` codes mean no geography. American Indian areas (`AIANNH`, and its reservation and trust-land levels, by `COMPTYP`) come from the assignment files; ZCTAs, whose only block file is national (about 1 GB), by each block's internal point in TIGERweb's 2020 ZCTA boundaries (exact, since 2020 ZCTAs are whole blocks), queried by each state's bounding box in pages of `_ZCTA_PAGE_SIZE`. Their GEOIDs don't begin with the state's code. `block_crosswalk` joins two levels (or GEOID-prefix levels: county, tract, block group, block) on TIGERweb's 2020 block populations for the state, falling back to land, then equal shares. The control helpers (`_check_controls`, `_scaled`; county or county subdivision totals) live here and `interpolation.py` imports them.
- **`interpolation.py`:** `area_weights` (overlap areas in `EQUAL_AREA`) and `population_weights` (2010 or 2020 census blocks from TIGERweb's block layers, `POP100` or `HU100`, assigned by internal point; counties found by a bounding-box query of simplified county boundaries) return crosswalks for `apply_crosswalk`, with a row without `TO_GEOID` for any part outside every target, so each source's weights add up to 1. Sources without people fall back to area. `controls` (county totals, e.g. from `pep/charv`) scale each county's blocks uniformly, so they change only the weights of sources that span counties.
- **`attrs` through crosswalks:** `apply_crosswalk` keeps `attrs` but drops `level`, `geography` and `vintage` unless given `level=`/`vintage=` (then it fills the geography code columns `df` has from the new GEOIDs, and records `geography` only if all are present; otherwise `geoid` falls back to the `GEOID` column). The data's own year moves to `attrs['source_vintage']`, set once and never overwritten; `harmonize` and `recode_counties` record it too. `attrs['vintage']` is the year of the geographies (for `with_geometry`); inflation adjustment and `period_overlap` need `source_vintage`. Geography code columns and `GEO_ID`/`ucgid` survive only for targets with their source's GEOID, since a renamed geography's would be stale.
- **Margins of error through crosswalks:** `apply_crosswalk(moes=...)` scales each margin by its weight and combines them in quadrature. `harmonize` chains its steps into one crosswalk (`crosswalk._chain`) and applies it once, so a split followed by a merge keeps the whole margin; keep it that way.
- **`containment.py`:** `contained_within` finds geographies of one level inside others by area share (e.g. tracts in a place), from TIGERweb's full-resolution boundaries, projected to an equal-area CRS. `LAYERS` maps Census Data API levels to TIGERweb layer names (places and CBSAs span two layers) and `GEOID_PARTS` splits GEOIDs into `for`/`in` codes.
  - `QueryBuilder.set_geo_within` runs it, then queries copies of the builder, one per enclosing geography (a wildcard above `MAX_CODES` codes), and joins on the GEOID, adding `WITHIN` and `SHARE`.
- **`maps.py`:** `with_geometry` (TIGERweb boundaries for results, by GEOID, from `attrs['level']`/`attrs['vintage']`; GEOID lists of up to `_MAX_GEOIDS`, else whole states; simplified by level), `shift_states` (Alaska, Hawaii, Puerto Rico and the Virgin Islands moved by location, each in its own projection, into `EQUAL_AREA` coordinates; Pacific territories dropped), `erase_water` (TIGERweb's `Hydro` areal water, current only) and `plot_map`.
  - matplotlib and mapclassify are the optional `maps` extra (and dev dependencies): import matplotlib only inside `plot_map`. `QueryBuilder.with_geometry` calls `with_geometry` after the query (once, after any `set_geo_within` join).
- **`zcta.py`:** ZCTA relationships (2020 `rel2020/zcta520/` files) with land shares, and `assign_zips` (largest land share; for places, the part outside every place, with no `GEOID`, is never chosen).

**Single geocoding (`uscensus/geocode/single.py`):**
- `geocode_point` and `geocode_address` (plus their async twins) use the single-request `geographies/coordinates`, `onelineaddress` and `address` services, returning one row per geography layer.
- They take exactly one point or address, and refuse lists, arrays and Series. That's deliberate, so the shared service can't be flooded: don't add DataFrame or concurrent fan-out versions. Volume goes through `CensusBulkGeocoder`.

**Geocoder (`uscensus/geocode/bulk.py`):**
- `CensusBulkGeocoder` chunks addresses and posts the chunks concurrently.
- It retries error responses and transport errors, and saves each chunk's results through a `Persister` (`FilePersister` or `SqlAlchemyPersister`).
- The service is slow (about 10–20s per 1,000 addresses), hence `DEFAULT_TIMEOUT`'s long read timeout.
- The blocking methods send chunks from a `ThreadPoolExecutor` with an `httpx.Client`, never `asyncio.run` (so they work in Jupyter); the async ones use `asyncio.as_completed`. Both save each chunk on the calling thread (an in-memory SQLite database is per connection, so worker threads would each see an empty one) and share `_requests`, `_outcome` and `_check_arguments`.

## Conventions

These match the existing code:
- **Quotes:** single quotes for strings, double for docstrings (enforced by ruff).
- **Docstrings:** Google style (`Args:`, `Returns:`, `Raises:`, `Example:` with fenced ```` ```python ```` blocks) and Markdown, for doc generators such as pdoc (`--docformat google`) or Sphinx with napoleon. Constructor arguments go in the class docstring; async twins say "See `name`."; implementations of an abstract method inherit its docstring.
- **Imports:** at the top of the file (ruff's `PLC0415`), except optional dependencies (matplotlib, in `plot_map`).
- **Annotations:** don't use `from __future__ import annotations` (ruff bans it; Python 3.14's lazy annotations supersede it). Import what annotations use normally. Only imports that would be circular (`wrappers.Dataset` and `Group` in `query.py`, `search.py` and `specialvalues.py`) or optional (matplotlib) go under `if TYPE_CHECKING:`, with their annotations quoted, as are references to classes defined later; use `Self` for a class's own type.
- **Multi-line signatures:** one parameter per line, with the closing `) -> T:` dedented.
- **Constants:** a comment above each explaining its value.
- **Module sections:** separated by `# ----` banner comments.
- **Internal helpers:** plain classes (e.g. `_ValueDomain`), not dataclasses. Reuse shared constants (e.g. `query._GEOGRAPHY_VARIABLES`) rather than redefining them.
- **Sync and async APIs:** every public operation has both forms (`foo`/`afoo`, `query`/`aquery`, `variables`/`avariables`), sharing one implementation. The async twin is always the name with an `a` prefix, for methods and properties too (`ageocode_rows`, `aweight_variables`).
- **Clients:** a function or method that makes requests takes the httpx client as its first parameter, named `client` (never `session`).
- **Names:** snake_case throughout, including arguments, methods and DataFrame columns the package names itself (upper snake case, e.g. `MATCHED_ADDRESS`); keep the Census APIs' own names where results come straight from them.
- **Changelog:** record user-visible changes in `CHANGELOG.md` under the unreleased version.
- **Example notebooks:** `Data API example.ipynb`, `Geography example.ipynb`, `Maps example.ipynb` and `Geocoder example.ipynb` demonstrate every public API; demonstrate new ones there. They're executed against the live services before committing (with matplotlib and mapclassify for the maps), in the project's environment: `uv run --extra maps --extra inflation --with ipykernel --with nbconvert jupyter nbconvert --to notebook --execute --inplace <notebook>` (a `jupyter` outside it runs a kernel that imports uscensus from the source tree, without its dependencies' versions or its metadata). Make sure no API key or email address ends up in their outputs.
- **Default branch:** `main`.
