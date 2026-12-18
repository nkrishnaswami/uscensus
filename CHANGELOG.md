# Changelog

All notable changes to this project are documented here. The format is based
on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [0.4.0] - Unreleased

### Removed
- The legacy Discovery interface: `DiscoveryInterface`,
  `AsyncDiscoveryInterface`, `CensusDataEndpoint` and
  `AsyncCensusDataEndpoint`. Use `uscensus.incremental` (`Catalog`,
  `QueryBuilder`, `TabulationQueryBuilder`) instead; see
  [Data API example.ipynb](Data%20API%20example.ipynb).
- The Whoosh and MongoDB text indexes, and the `whoosh` and `pymongo` extras.
- The `Census-example` and `Census-async-example` notebooks, which used the
  Discovery interface.

### Added
- `Dataset.aload()` loads a dataset's metadata with an async client, so the
  query builders, filters and `aquery()` work with an `httpx.AsyncClient`.
- `QueryBuilder` splits field lists longer than the API's 50-variable limit
  across requests and joins the results.
- `QueryBuilder.set_ucgid()` selects geographies by UCGID.
- `QueryBuilder.set_descriptive()` returns column labels in
  `DataFrame.attrs['labels']`.
- `QueryBuilder.set_fields(..., annotations=True)` also requests each
  estimate's and margin of error's annotation field (e.g. `B19013_001EA`),
  which explains special values and qualifies others (e.g. `250,000+`).
- `NAME` is accepted on aggregate datasets that don't list it in their
  variables.
- Validation of `time` predicates against the forms the API accepts.
- `Dataset.examples` and `Dataset.sorts` (and their async forms).
- `Persister.close()` and context-manager support for geocoder persisters.
- `NoMatchingGeoLevelError`, which is both an `ExceptionGroup` and a
  `ValueError`.

### Changed
- ACS special values such as -666666666 become NaN in numeric columns by
  default, so they cannot distort arithmetic. Pass
  `QueryBuilder(..., special_values_as_na=False)` to keep them. The reason for
  each is in the field's annotation column; request those with
  `annotations=True`. A margin of error of -555555555 (annotation `*****`)
  marks a controlled estimate, whose margin of error is effectively zero
  rather than unknown.
- Every result column matching a known variable is typed, not only requested
  fields; annotation (`EA`/`MA`) columns stay strings.
- HTTP errors raise at once for 4xx responses (only 5xx and 429 are retried),
  and their messages include the server's error text without the API key.
- The bulk geocoder raises `httpx.HTTPStatusError` when a chunk still fails
  after its retries, instead of returning results without it.
- `FilePersister.prepare()` deletes chunk files left by earlier runs.
- Variables marked `required: "default displayed"` are no longer treated as
  required.

### Fixed
- The API key given to `make_client` was never sent with requests.
- The incremental API could not parse the current catalog format, so no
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
