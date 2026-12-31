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

- **Lockfile:** CI runs `uv sync --locked` on Python 3.11–3.15, so after changing dependencies run `uv lock` and commit `uv.lock`.
- **CI:** `.github/workflows/ci.yml` runs ruff, mypy and the offline tests with coverage, failing below 100% line and branch coverage (summary on the 3.13 job). Cover new code with offline tests; exclude only typing overloads and `raise AssertionError('unreachable...')` after loops whose last pass returns or raises (`[tool.coverage.report] exclude_also`). Branch protection on `main` requires the `lint` and `test (3.11)`–`test (3.15)` checks to pass before merging; if the Python matrix changes, update the required checks too. The pre-commit hooks run the locked ruff and mypy through `uv run`, so they match CI; don't pin separate tool versions there.
- **Packaging:** `pyproject.toml`, with the uv build backend (0.14 or newer, which writes sdists in the pax tar format PyPI will require).
- **Releases:** `.github/workflows/publish.yml` uploads to PyPI by trusted publishing (no token) when a GitHub release is published, or by hand (`gh workflow run publish.yml -f tag=vX.Y.Z`). It fails unless the tag is `v` plus the `pyproject.toml` version. PyPI trusts only that filename in the `pypi` environment, which deploys only from `v*` tags and `main`, so don't rename either.
- **API docs:** `docs/build.py` runs pdoc over the modules in its `MODULES` list (add new public submodules there); `.github/workflows/docs.yml` publishes them to GitHub Pages (https://nkrishnaswami.github.io/uscensus/) on pushes to `main`.

## Tests

- **Network marker:** mark every test that reaches a live service `@pytest.mark.network`. `--strict-markers` is on, and the offline suite has to pass with no network. Right now that's the three live tests in each of `test/geo/test_boundaries.py` and `test/geocode/test_bulk.py`, one in `test/data/test_history.py`, one in `test/data/test_microdata.py`, one in `test/data/test_replicates.py`, one in `test/geo/test_gazetteer.py`, one in `test/geo/test_metro.py`, one in `test/geo/test_tigerweb.py`, one in `test/test_lodes.py`, two in `test/data/test_inflation.py` (the BLS API, which uses `[bls] api_key` from `~/.census` as the registration key if there is one, and skips when the API refuses, e.g. at the daily limit; and the R-CPI-U-RS spreadsheet, which needs `[bls] email` in `~/.census` and skips without one), two in each of `test/geo/test_harmonization.py` and `test/geo/test_assignments.py`, and one in each of `test/geo/test_codes.py`, `test/geo/test_containment.py`, `test/geo/test_maps.py`, `test/geo/test_zcta.py`, `test/geo/test_crosswalk.py`, `test/geo/test_interpolation.py` and `test/geocode/test_single.py`. The live tests in `test_microdata.py`, `test_crosswalk.py` and `test_harmonization.py` need a key in `~/.census` and skip without one; the rest of those files use fakes.
- **No network in unit tests:** use `httpx.MockTransport` or a fake service class, as in `FakeTigerWeb` (`test/geo/test_tigerweb.py`, and a geometric one in `test/geo/test_containment.py`), `FakeBoundaryServer` (`test/geo/test_boundaries.py`, which writes a small boundary-file geodatabase at test time), `FakeReferenceServer` (`test/geo/test_codes.py`), `FakeGazetteerServer` (`test/geo/test_gazetteer.py`, directory listings and files built in memory), `FakeRelationshipServer` (`test/geo/test_zcta.py`), `FakeLodesServer` (`test/test_lodes.py`, gzipped files and crosswalks built in memory), `FakeServer` (`test/geo/test_metro.py`, delineation spreadsheets written with openpyxl plus Gazetteer counties), `FakeServer` (`test/geo/test_crosswalk.py`, relationship files plus block populations from the Census Data API), `FakeTigerWeb` for counties and blocks (`test/geo/test_interpolation.py`), `FakeServer` for block assignment and equivalency zips built in memory plus TIGERweb blocks (`test/geo/test_assignments.py`), `FakeApi` (`test/data/test_history.py`, group documents built in memory, and `test/data/test_area_parts.py`, the three forms of reservation codes), `FakePums` (`test/data/test_microdata.py`, which tabulates a few made-up records as the Census Data API does), `MockGeocoder` (`test/geocode/test_bulk.py`) and `FakeGeocoder` (`test/geocode/test_single.py`). Use separate sync and async transports: one object that implements both makes the caching client treat it as async.
- **Sample data:** `test/sample_data/` holds real API documents (catalog `data.json`, ACS `variables.json`/`groups.json`, geography, microdata). `test/conftest.py` serves them through mock-transport clients (e.g. `httpx_client_full_sync` and `httpx_client_full_async`).
- **pytest-asyncio:** it runs in strict mode, so async tests need `@pytest.mark.asyncio`.
- **No stray files:** tests mustn't write into the working tree. Use `tmp_path` or an in-memory cache (`':memory:'`). `test_boundaries.py` caches downloads in `testing.db`, which is gitignored.

## Architecture

Read [`ARCHITECTURE.md`](ARCHITECTURE.md) before changing how requests, caching, sync/async pairs, crosswalks or result `attrs` work: it explains the design, the reasons and the rejected alternatives. Each module's docstring and comments cover its own data sources and constants. The rules to keep:

**Requests (`uscensus/util/`):**
- Send requests with `fetch`/`afetch`, which retry and translate errors. Only the bulk geocoder has its own retry loop.
- Everything raised about a service is a `CensusError`; argument mistakes stay `ValueError`/`TypeError`. Never let httpx errors escape or subclass them: raise a `CensusError` `from` the httpx error.
- Never put the API key in a client's params or in a request the client sees: httpx logs URLs. `_KeyTransport`/`_AsyncKeyTransport` add it as a request is sent, only for `https://api.census.gov`. Cache keys omit it. The BLS key goes only in the POST body.
- `test/conftest.py` sets `USCENSUS_CACHE` empty for every test (autouse), so fake responses never reach a real cache; keep it that way.
- Limit concurrent requests to shared services (`MAX_CONCURRENT_PAGES`, `MAX_CONCURRENT_DOWNLOADS`).

**Sync and async:**
- Write the logic once: shared helpers for a fixed request, or a generator of requests with a sync and an async driver when later requests depend on earlier responses (`tigerweb.py`, `gazetteer.py`, `lodes.py`). Check arguments before the first request.
- With an `AsyncClient`, the sync-only consumers (query builders, filters, search) need `await dataset.aload()` first.
- Never use `asyncio.run` in the package: it fails in Jupyter.

**Census Data API (`uscensus/data/`):**
- `moe.py`: functions of two estimates take the estimates positionally and the margins keyword-only. Docstrings cite the ACS handbook as "chapter N, formula M". Do not add statsmodels as a dependency.
- `replicates.py`: replicates that do not vary mean a margin of 0 only for controlled estimates. Otherwise use a published margin, or leave it missing; never return 0.
- `inflation.py`: the R-CPI-U-RS needs a contact email address in the User-Agent; never use the user's own without asking. Keep BLS series IDs dynamic.
- `search.py`: re-check results against live data after changing the ranking constants.

**Geography (`uscensus/geo/`):**
- Results record `level`, `vintage` (of the geographies), `source_vintage` (of the data; never overwritten), `geography` and `dataset` in `attrs`. Drop what a step cannot know.
- Crosswalks have `FROM_GEOID`, `TO_GEOID` and `WEIGHT`. Each source's weights add up to 1, with a row without `TO_GEOID` for any part outside every target. `apply_crosswalk` passes unmatched sources through, so list every source. It refuses several rows for a geography unless `by` tells them apart.
- `harmonize` chains its steps into one crosswalk and applies it once, so margins of error stay right; keep it that way.
- `census_geography`, `district_plan` and `metro_delineation` hold hand-kept tables of the boundaries each vintage uses. Extend them for new ACS vintages, checking against the live API.
- `get_block_assignments` requires an explicit `plan` for district levels; never default one.
- Name matching never falls back from one level (e.g. places) to another (county subdivisions).
- County changes (`counties.py`): years are data years, so a change effective in year Y first appears in Y+1. Give each weight's source in its comment.
- `harmonization.py` is named so that the function `harmonize`, which `uscensus.geo` exports, does not shadow the module.
- Import matplotlib only inside `plot_map`.

**LODES (`uscensus/lodes.py`):**
- Never use the national crosswalk (4 GB uncompressed): read the states needed.
- Filter and add up each chunk before reading the next. LODES files are cached like other downloads; the user decided against a bypass.

**Geocoder (`uscensus/geocode/`):**
- The functions in `single.py` take exactly one point or address and refuse lists, arrays and Series, so the shared service cannot be flooded: do not add DataFrame or concurrent versions. Volume goes through `CensusBulkGeocoder`.
- `bulk.py` saves chunks only on the calling thread: worker threads would each see an empty in-memory SQLite database.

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
- **Where documentation goes:** design that spans modules, with its reasons, in `ARCHITECTURE.md`; what is needed to change one file, in its docstring and comments; behavior users rely on, in public docstrings; short rules, here. Explain each thing once and link to it. Update `ARCHITECTURE.md` when a change makes it wrong.
- **Changelog:** record user-visible changes in `CHANGELOG.md` under the unreleased version.
- **Example notebooks:** `Data API example.ipynb`, `Geography example.ipynb`, `Custom geography example.ipynb`, `Maps example.ipynb`, `LODES example.ipynb` and `Geocoder example.ipynb` demonstrate every public API; demonstrate new ones there. `End-to-end example.ipynb` uses them together to answer one research question: when rerunning it, check that the numbers quoted in its text still match its outputs. They're executed against the live services before committing (with matplotlib and mapclassify for the maps, and python-calamine for the spreadsheets), in the project's environment: `uv run --extra maps --extra inflation --extra metro --extra lodes --with ipykernel --with nbconvert jupyter nbconvert --to notebook --execute --inplace --ExecutePreprocessor.record_timing=False <notebook>` (a `jupyter` outside it runs a kernel that imports uscensus from the source tree, without its dependencies' versions or its metadata). `record_timing=False` leaves out the time each cell ran, which would change every cell's metadata in every diff. Make sure no API key or email address ends up in their outputs. In a PR preparing a minor version (e.g. 1.6.0), clear the cache first (delete `~/.uscensus-cache.db`, or set `USCENSUS_CACHE` to a new file), so the notebooks run against the live services rather than cached responses.
- **Default branch:** `main`.
