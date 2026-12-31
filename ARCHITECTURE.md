# Architecture

This document explains the design of uscensus: how the parts fit together, why they work as they do, which alternatives were rejected, and the known limits. It is for people changing the package. For using it, see the [README](README.md) and the [API documentation](https://nkrishnaswami.github.io/uscensus/).

Values of constants and lists of functions are left to the code, where comments explain them.

## Overview

| Package | Purpose |
|---|---|
| `uscensus.util` | HTTP clients, the cache, retries and errors. Everything else depends on it |
| `uscensus.data` | The Census Data API: catalog, metadata, search, queries, and statistics on the results |
| `uscensus.geo` | Boundaries, geography codes, and moving data between geographies |
| `uscensus.lodes` | The LODES employment files |
| `uscensus.geocode` | The Census geocoder, in bulk and one address at a time |

Results are ordinary pandas DataFrames and geopandas GeoDataFrames. What later steps need to know about a result, such as its geography level and year, travels in `df.attrs` (see [Result attributes](#result-attributes)).

## Requests

Requests go through `fetch` or `afetch` (`uscensus/util/webcache.py`), usually with a client from `make_client`. The exception is the bulk geocoder, which has its own retry loop because it reports failures by chunk.

`make_client` returns a plain `httpx.Client` or `httpx.AsyncClient`. The package's behavior is added in transports, so it also applies to requests a caller makes directly with the client:

```
fetch / afetch              retries, error translation
  httpx client              redirects
    _CachingTransport       answers from the cache, stores responses
      _KeyTransport         adds the API key
        _ProxyTransport     the proxies the environment names, if any
          HTTPTransport     the network
```

### Retries

`_outcome` decides what to do with each attempt, for both `fetch` and `afetch`:

| Result | Action |
|---|---|
| Success | Returned |
| Connection error or timeout | Retried, then `CensusConnectionError` |
| 5xx or 429 (rate limiting) | Retried, then `CensusHTTPError` |
| Other 4xx | `CensusHTTPError` at once: a request for an unknown variable will not succeed later |
| Redirect to the missing or invalid key page | `CensusKeyError` at once |

`fetch` makes three attempts by default, and waits about 5 and 20 seconds between them (`_wait`; later waits are about 60): long enough to outlast a short busy period. More attempts would add to the load of a service that is struggling. Each wait varies at random by up to a quarter, so that requests that fail together are not all sent again together.

- The `retries` argument of `fetch` is the total number of attempts. In the bulk geocoder it is the number of attempts after the first.
- The bulk geocoder retries every error response, including 4xx. When a chunk fails for good it raises an error, so that results are never silently missing addresses.
- A `Retry-After` header makes the wait at least as long as the service asks, up to 60 seconds. If it asks for more, the error is raised at once and gives the wait, because a call that is silent for minutes looks as if it has stopped.
- The bulk geocoder uses the same waits.
- TIGERweb signals a response too large for it with status 200 and an empty body or a web page titled "Request Rejected". That is not a transport failure, so `tigerweb.py` handles it separately, by requesting smaller pages.

### Identification

Clients from `make_client`, and those the bulk geocoder creates, send a `User-Agent` with the name, version and web page of the package, so that the services can tell where the requests come from and report a problem. It says nothing about the user. The R-CPI-U-RS download gives an email address in place of the web page, because the BLS requires a contact.

### Timeouts and proxies

Clients wait 60 seconds for more data by default. The largest answers timed paused for up to 15 seconds, and httpx's limit is 5. A request that always takes longer than the limit fails, so there is a wide margin, but a much longer limit would delay retrying the requests that hang when the Census Data API is busy. Waiting for a free connection is not limited: when many requests are made at once, the last ones wait for all the others, which is not a failure.

httpx applies the proxy environment variables only when it creates the transport itself. `make_client` supplies one, so `_ProxyTransport` applies them, with the standard library's reading of `NO_PROXY`.

### Errors

Everything raised about a service is a `CensusError`; mistakes in arguments are `ValueError` or `TypeError`. httpx errors are never raised to callers or subclassed. They are the `__cause__` of a `CensusError`, so httpx remains an implementation detail that can change without breaking callers.

Services report errors in different ways, and each is translated where it is read:

- The Census Data API explains bad requests in the response body, which is included in the message.
- It answers a data query without a valid key by redirecting to an HTML page.
- TIGERweb returns errors with status 200 (`TigerWebError`).
- A web page from one of the services the package reads, though its URL is not a page's, is a notice such as one about maintenance. It is retried, and then a `CensusResponseError`.

### The API key

The key must not reach logs, error messages, the cache or other hosts. httpx logs the URL of each request, and requests are reachable from responses and exceptions, so a key in the client's default parameters would leak. `_KeyTransport` therefore adds it to a copy of the request as it is sent, and only for HTTPS requests to `api.census.gov`. The cache is outside that transport, so it never sees the key.

As further protection for clients not made by `make_client`, `fetch` removes a `key` parameter from requests to other hosts, cache keys omit it, and it is redacted from logged URLs and from error text.

The BLS registration key is sent in a POST body, which is neither logged nor cached.

### The cache

`uscensus/util/cache.py` is a small cache written for this package. HTTP caching libraries follow the servers' caching headers, which are of no use here: the Census Data API sends no lifetime, TIGERweb declares yearly data stale at once, and neither supports revalidation. The policy is instead to keep every 200 response to a GET for a fixed time, unless the response says `no-store`, as the geocoder's do, or its body is an ArcGIS error report, or a web page in place of data, such as a maintenance notice. ArcGIS servers, such as TIGERweb, send errors with status 200, and a temporary one would otherwise be repeated until it expired.

- The default cache is one file in the home directory, shared by all sessions, so that rerunning a notebook sends few requests to shared public services.
- Storage is behind the `Cache` class. `SqliteCache` uses one connection and a lock; async clients call it in worker threads, so it does not block the event loop. Other processes sharing the file wait for each other's writes.
- Responses are stored and read whole. Expired entries are ignored, and replaced when fetched again, but are not otherwise deleted, because another client that shares the file may accept older ones. `SqliteCache.prune` deletes them.
- `refresh=True` ignores entries stored before the client was made, rather than all entries, so a client still fetches each URL only once.

## One implementation for sync and async

Every public operation that makes requests has a sync and an async form (`foo` and `afoo`). The logic is written once. Three techniques are used, according to how the requests depend on each other.

### Shared helpers

For a fixed request, both forms call the same functions to build the request and to interpret the response, and differ only in the line that sends it. `fetch` and `afetch` themselves, `metro.get_delineation` and the single geocoder work this way. It is the default choice.

### Generators of requests

Where later requests depend on earlier responses, the logic is a generator that performs no I/O. It yields what it needs and receives the content:

```python
def steps(self) -> Generator[str, bytes, pd.DataFrame]:
    listing = yield directory
    name = _find(listing, self.level, self.year, self.state)
    ...
    return _read((yield f'{directory}{name}'))
```

A small driver sends the requests. There is one for each kind of client, called `_run` and `_arun` in `tigerweb.py` and `lodes.py`, and written in the public functions in `gazetteer.py`. In outline:

```python
def _run(client, steps):
    try:
        url = next(steps)
        while True:
            url = steps.send(fetch(client, url).content)
    except StopIteration as done:
        return done.value
```

| Module | Yields | Receives |
|---|---|---|
| `geo/tigerweb.py` | A `(url, params)` pair, or a list of them to send at once | Parsed JSON, or a list |
| `geo/gazetteer.py` | A URL | The body |
| `lodes.py` | A list of URLs to send at once | A list of bodies |

The generator decides what to request. The driver owns the policy: concurrency limits and the translation of errors, such as a missing LODES file becoming a `ValueError`.

In `gazetteer.py` and `lodes.py`, a `_Request` class checks and normalizes the arguments in its constructor, and `steps` is a method. Both forms therefore reject bad arguments in the same way, before any request is sent. (In `tigerweb.py`, `_Request` is only the type of a yielded pair.)

### Paired lazy properties

Dataset metadata is fetched on first use. Each linked document has a `cached_property` (`variables`) and an async counterpart (`avariables`), sharing a parser. A property cannot await, so with an async client the sync property raises a `CensusError` unless the document is loaded. `await dataset.aload()` loads the documents that the query builders, filters and search need; the async properties fill the sync ones, so that code is not duplicated.

### Alternatives considered

- **Wrapping async code with `asyncio.run`:** fails in Jupyter, where an event loop is already running.
- **Two copies of the logic:** they drift apart.
- **A generic driver in `uscensus.util`:** the three drivers are similar, but differ in what they yield and how they decode it. This was deferred until another module needs one.

### Limits

A generator receives each response whole, so compressed files must fit in memory. LODES reads the decompressed data in chunks, which is where the size is. Streaming downloads would need a different interface, because a plain generator cannot consume an async iterator.

## Consideration for shared services

The Census Bureau's services are public and shared, which shapes several decisions:

- Concurrent requests are limited to a few at a time in each module. For async clients, the limits on TIGERweb and LODES are kept for each client, so they hold however many calls are gathered. TIGERweb dropped connections at higher numbers. The first page of a TIGERweb query is requested alone, because most queries need no more.
- Requests are combined where the API allows it. `set_geo_within` sends one request for many counties of a state, not one for each.
- The single geocoding functions accept exactly one address or point and refuse lists. Volume belongs in `CensusBulkGeocoder`, which sends addresses in batches.
- The BLS website blocks automated clients that do not identify a contact, so the R-CPI-U-RS spreadsheet requires the caller to supply an email address.

## The Census Data API

- **Models and wrappers:** `model.py` has pydantic models of the API's documents, and `wrappers.py` adds behavior around them (`Catalog`, `Dataset`). Attributes not defined on a wrapper come from its model.
- **Queries:** the builders check fields, tables and geographies against the dataset's metadata, so that mistakes are found before a request for data is sent.
- **Combining enclosing geographies:** the API accepts a list of enclosing codes only when the `for` clause is a wildcard, so `set_geo_within` requests all geographies in the enclosing ones and joins on the GEOID.
- **Special values:** the API encodes missing and annotated estimates as particular numbers, which differ by program. They become NaN by default. The exception is the margin of a controlled estimate, which becomes 0, since such an estimate has no sampling error.
- **Statistics:** `moe.py` implements the ACS handbook's formulas as functions of numbers, arrays or Series, with no requests. Where a function takes two estimates, the margins are keyword-only: passing estimate, margin, estimate, margin by position would otherwise give wrong results silently. Multiple-comparison corrections are implemented here, and checked against statsmodels, to avoid that dependency.
- **Microdata margins of error:** the API tabulates microdata only with the main weights, so `with_moe` downloads the records with their 80 replicate weights and repeats the tabulation locally (`microdata.py`). It also requests the API's own tabulation, for the layout and as a check: an error is raised unless the records reproduce it. The API leaves out records in which a requested variable is blank, so housing units are identified without the person number, which vacant units lack. The handbook's other method, design factors, was not implemented: it is less accurate, and needs a table of factors for each year.
- **Search:** SQLite full-text indexes, built in memory on first use and ranked by BM25. The ranking has tuned adjustments, each explained in a comment; results must be compared with live data after changing them.
- **History:** `variable_history` follows variables between adjacent vintages by label, not ID, since IDs are renumbered and reused. It tries progressively looser comparisons. A looser step sees only what the stricter ones left unmatched, and ties are reported as ambiguous, not guessed.

## Geography

### Result attributes

| Attribute | Meaning |
|---|---|
| `level` | The geography level, by its Census Data API name |
| `geography` | The columns with the geography codes |
| `vintage` | The year of the geographies |
| `source_vintage` | The year of the data, where it differs from the geographies |
| `dataset` | The Census Data API dataset |

The two years differ once data has been moved to other boundaries. 2015 estimates on 2020 tracts need 2020 boundaries for a map, but 2015 dollars for an inflation adjustment. `source_vintage` is set once and never overwritten. A step that cannot know an attribute removes it, because a stale one would produce wrong joins.

### Crosswalks

Everything that moves data between geographies produces the same table, applied by `apply_crosswalk`: `FROM_GEOID`, `TO_GEOID` and `WEIGHT`, the share of the source that belongs to the target.

- **The weights of each source add up to 1.** A part outside every target has a row without a `TO_GEOID`. Without that row, the loss would be invisible.
- **Sources missing from the crosswalk pass through unchanged.** This lets county recodes list only the changes. It also means that a crosswalk must include the sources that have no target; `metro_crosswalk` therefore lists every county, and `assignment_crosswalk` takes the data's GEOIDs as `sources`.
- **Local areas are not built in.** `query_features` reads any ArcGIS layer by URL, and `assignment_crosswalk` accepts any table, so the package holds no city's codes or addresses, which would need upkeep. `apply_crosswalk` still accepts only Census Data API levels as `level`, so that a misspelled one is an error; leave it out for local areas.
- **Targets are recorded** in a crosswalk's `attrs` (`level` and `vintage`), which `apply_crosswalk` copies to its result. District crosswalks record only the level, because a plan covers several vintages.
- **Margins of error** are scaled by the weights and combined in quadrature. `harmonize` first chains its steps into one crosswalk, then applies it once, and `chain_crosswalks` does the same for crosswalks that users combine. Applied separately, a split followed by a merge would shrink the margin, as though the parts were independent.

Weights come from several sources, in decreasing order of precision:

1. Whole census blocks, by assignment files (`assignments.py`).
2. Block populations, with blocks placed by internal point (`interpolation.py`, and `crosswalk.py` for census tracts and block groups).
3. Land or overlap area. This is the fallback where nobody lives.

### Which boundaries a vintage uses

Data from one year can be published on boundaries of another, and the rule depends on the level. The API does not state this, so it is encoded by hand and checked against the API's own codes and names:

| Function | Covers |
|---|---|
| `census_geography` | Tracts and ZCTAs, which change census at different times |
| `district_plan` | Congressional and state legislative districts |
| `metro_delineation` | Metropolitan areas |
| `counties.py` | County changes, each with its source in a comment |

These tables need an entry when a new ACS vintage changes boundaries. District levels require an explicit plan in `get_block_assignments`: the correct one depends on the year of the data, so a default would often be wrong.

### Other modules

- **`tigerweb.py`** calls the ArcGIS REST services directly, to avoid depending on arcgis.
- **`containment.py`** selects geographies inside others by share of area, from full-resolution boundaries in an equal-area projection. American Indian areas are in nine TIGERweb layers, and an area's reservation and trust land are separate features, which are joined. An area found in a bounding box is requested again by its code, since it may have parts outside the box. Urban areas are chosen by the census that defined them, not by the vintage's TIGERweb service, since some services lack them (`level_layers`); in 2010 and 2020 that depends on the dataset, so `QueryBuilder` passes it.
- **`names.py`** matches names in progressively looser steps. The first step with a match decides, and ties are left ambiguous. It never substitutes another level, such as a county subdivision for a place.
- **`gazetteer.py`** reads the directory listing for each year, because file names and formats vary.
- **`maps.py`** moves distant states and areas by location, each in its own projection, and draws with matplotlib.

## LODES

The files are large: the largest state's origin-destination file is about 1 GB uncompressed. `get_lodes` reads a file in chunks, and filters and adds up each chunk before reading the next, so memory use depends on the result and not on the file.

Tracts, counties and other levels in the block GEOID need only its prefix. Other levels use the LODES crosswalk of each state involved.

- **State crosswalks, not the national one:** the national file is 4 GB uncompressed, and most requests need one state.
- **Partial mappings for other states:** an `od aux` file has homes in nearly every state, so only the blocks seen are kept. A crosswalk is read again, normally from the cache, if a later chunk needs other blocks.
- **Optional pyarrow:** parsing dominates once files are cached, and pyarrow's parser is about three times as fast. The results are the same without it.

An indexed SQLite table of the crosswalks was considered and rejected: it would be a second store to keep consistent with LODES releases. A way to bypass the cache was also rejected, since these files add a few hundred megabytes at most.

Blocks, and the levels their GEOIDs start with, are the 2020 census's. The crosswalks have more recent geographies, from the year of TIGER/Line files each LODES release uses: `CROSSWALK_VINTAGE`, which a live test checks against the release.

## Bulk geocoding

`CensusBulkGeocoder` sends addresses in chunks, concurrently, and saves each chunk through a `Persister` as it arrives, so finished work survives a later failure. The service is slow, so the read timeout is long.

The blocking methods use threads and an `httpx.Client`, not `asyncio.run`, for the reason given above. Chunks are saved on the calling thread only: an in-memory SQLite database belongs to one connection, and worker threads would each see an empty one.

## Dependencies

Packages needed for one feature are optional extras: `maps`, `inflation`, `metro` and `lodes`. Spreadsheets are read with python-calamine, which handles both the old and new Excel formats used by the files.
