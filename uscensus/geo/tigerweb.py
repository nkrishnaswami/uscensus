"""TIGERweb REST services: Census geography boundaries as GeoDataFrames.

TIGERweb (https://tigerweb.geo.census.gov/arcgis/rest/services) serves
the boundaries of every Census geography -- states, counties, tracts,
block groups, places, ZCTAs, school and congressional districts, and
more -- for each vintage, as ArcGIS map services.  This module queries
them directly, through the package's caching httpx clients:

 * `list_layers` / `find_layer` find a geography's layer for a vintage
   (e.g. `find_layer(client, 'Census Tracts', 2023)`).
 * `query_features` returns a layer's features as a GeoDataFrame,
   filtered by state, county, an SQL `where` clause, a point or a
   bounding box.  Results are paged automatically.
 * `get_boundaries` returns a layer's boundaries indexed by GEOID, and
   `geoid` computes the matching GEOIDs for Census Data API results,
   so data and geometry join in one line.

```python
tracts = get_boundaries(client, 'Census Tracts', vintage=2023,
                        state='36', county='061', fields=['GEOID'])
data = (QueryBuilder(ds)
        .set_fields('B19013_001E')
        .set_geo_for('tract', '*')
        .add_geo_in('state', '36')
        .add_geo_in('county', '061')
        .query())
gdf = tracts.join(data.set_index(geoid(data)), how='inner')
```

Each function has an `a`-prefixed async twin for async clients.

State and local governments publish boundaries of their own, such as
neighborhoods and council districts, on servers of the same kind.
`query_features` reads those too, given a layer's URL:

```python
ntas = query_features(
    client, 'https://services5.arcgis.com/GfwWNkhOj9bNBqoJ/arcgis/rest/'
    'services/NYC_Neighborhood_Tabulation_Areas_2020/FeatureServer/0')
```

To move data to such areas, see `uscensus.geo.assignment_crosswalk` (for
areas made of whole tracts or other census geographies) and
`uscensus.geo.population_weights` (for any others).

TIGERweb geometry is full resolution (TIGER/Line), which suits
tract-level and local maps and spatial lookups.  For national or
state-wide maps pass `generalized=True` (cartographic boundary
geometry, at `resolution` '500K', '5M' or '20M', clipped to the
shoreline), or `simplify` to have the server generalize geometry.
`get_state_boundaries` and `get_county_boundaries` (`uscensus.geo.boundaries`)
download the cartographic boundary files instead, with different
column names (e.g. STATEFP rather than STATE).

Geometry is returned in WGS 84 longitude/latitude (EPSG:4326).
"""
import asyncio
import json
import logging
import re
from collections.abc import Generator, Iterable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any, TypeVar

import geopandas as gpd
import httpx
import pandas as pd

from uscensus.util.errors import CensusError, CensusResponseError
from uscensus.util.webcache import _concurrency_limit, _is_rejection, afetch, fetch

_logger = logging.getLogger(__name__)

TIGERWEB_URL = 'https://tigerweb.geo.census.gov/arcgis/rest/services'

# Features per request when geometry is returned.  TIGERweb fails
# (an empty response, or a web page titled "Request Rejected") when a
# response is too large; full-resolution
# tracts for a whole state, for instance, are around 40 MB.
DEFAULT_PAGE_SIZE = 1000
# Halve the page size on a failed page down to this.
MIN_PAGE_SIZE = 10
# Pages requested at once after the first.  Large queries are slow one
# page at a time (Texas's full-resolution ZCTAs: about 75 seconds in
# pages of 100; 23 four at a time), but TIGERweb is a shared service,
# and eight at a time dropped connections in testing.
MAX_CONCURRENT_PAGES = 4

RESOLUTIONS = ('500K', '5M', '20M')

_STATE_FIPS = {
    'AL': '01', 'AK': '02', 'AZ': '04', 'AR': '05', 'CA': '06', 'CO': '08',
    'CT': '09', 'DE': '10', 'DC': '11', 'FL': '12', 'GA': '13', 'HI': '15',
    'ID': '16', 'IL': '17', 'IN': '18', 'IA': '19', 'KS': '20', 'KY': '21',
    'LA': '22', 'ME': '23', 'MD': '24', 'MA': '25', 'MI': '26', 'MN': '27',
    'MS': '28', 'MO': '29', 'MT': '30', 'NE': '31', 'NV': '32', 'NH': '33',
    'NJ': '34', 'NM': '35', 'NY': '36', 'NC': '37', 'ND': '38', 'OH': '39',
    'OK': '40', 'OR': '41', 'PA': '42', 'RI': '44', 'SC': '45', 'SD': '46',
    'TN': '47', 'TX': '48', 'UT': '49', 'VT': '50', 'VA': '51', 'WA': '53',
    'WV': '54', 'WI': '55', 'WY': '56', 'AS': '60', 'GU': '66', 'MP': '69',
    'PR': '72', 'VI': '78',
}


# The URL of a layer on any ArcGIS server.
_LAYER_URL = re.compile(r'https?://[^/?#]+/[^?#]+/(?:Map|Feature)Server/\d+',
                        re.IGNORECASE)


class TigerWebError(CensusError):
    """TIGERweb, or another ArcGIS server that `query_features` was given
    the URL of, reported an error or returned an unusable response.
    """


@dataclass(frozen=True)
class Layer:
    """A TIGERweb map service layer, e.g. ('TIGERweb/tigerWMS_ACS2023',
    8, 'Census Tracts').  Find one with `find_layer` or `list_layers`.

    Attributes:
        service: The map service's path, e.g.
            `'TIGERweb/tigerWMS_ACS2023'`.
        id: The layer's number in the service.
        name: The layer's name, e.g. `'Census Tracts'`.
    """
    service: str
    id: int
    name: str

    @property
    def url(self) -> str:
        """The layer's REST endpoint."""
        return f'{TIGERWEB_URL}/{self.service}/MapServer/{self.id}'


class _UrlLayer:
    """A layer of any ArcGIS server, by its URL."""

    def __init__(self, url: str) -> None:
        self.url = url.strip().rstrip('/')
        if not _LAYER_URL.fullmatch(self.url):
            raise ValueError(
                f'Not the URL of a layer: {url!r}; expected one ending in '
                'FeatureServer/ or MapServer/ and the number of the layer, '
                "e.g. '.../FeatureServer/0', without /query or parameters")
        self.name = self.url


def _server(url: str) -> str:
    """What to call the server of a URL in messages."""
    return ('TIGERweb' if url.startswith(TIGERWEB_URL)
            else httpx.URL(url).host)


# Request/response plumbing.  The functions below are written once, as
# generators that yield the (url, params) of each request and receive
# its parsed JSON (None if it was too large to send), or yield a list of them
# to send at once (up to `MAX_CONCURRENT_PAGES` at a time) and receive
# a list; `_run` and `_arun` drive them with a sync or async client.

_Request = tuple[str, dict[str, Any]]
_Requests = Generator[_Request | list[_Request], Any, Any]


def _check_too_large(error: CensusResponseError,
                     params: dict[str, Any]) -> None:
    """Return if the web page sent in place of data means that a page of
    features was too large for the server, which is handled like an
    empty response; otherwise raise the error for it.
    """
    if not ('resultRecordCount' in params and _is_rejection(error.response)):
        raise TigerWebError(str(error)) from error


def _parse(resp: httpx.Response) -> Any:
    if not resp.content.strip():
        return None
    try:
        doc = resp.json()
    except json.JSONDecodeError as e:
        raise TigerWebError(f'Invalid JSON from {resp.request.url}') from e
    # ArcGIS reports errors with status 200.
    if isinstance(doc, dict) and 'error' in doc:
        error = doc['error']
        details = error.get('details') or []
        if isinstance(details, str):
            details = [details]
        details = '; '.join(str(d) for d in details if d)
        raise TigerWebError(
            f'{_server(str(resp.request.url))} error {error.get("code")}: '
            f'{error.get("message")}'
            + (f' ({details})' if details else ''))
    return doc


def _run(requests: _Requests, client: httpx.Client) -> Any:
    def get(request: _Request) -> Any:
        url, params = request
        try:
            return _parse(fetch(client, url, params=params))
        except CensusResponseError as e:
            _check_too_large(e, params)
            return None

    try:
        request = next(requests)
        while True:
            if isinstance(request, list):
                # httpx clients and the cache are thread-safe.
                with ThreadPoolExecutor(MAX_CONCURRENT_PAGES) as pool:
                    request = requests.send(list(pool.map(get, request)))
            else:
                request = requests.send(get(request))
    except StopIteration as stop:
        return stop.value


async def _arun(requests: _Requests, client: httpx.AsyncClient) -> Any:
    limit = _concurrency_limit(client, 'tigerweb', MAX_CONCURRENT_PAGES)

    async def get(request: _Request) -> Any:
        url, params = request
        async with limit:
            try:
                return _parse(await afetch(client, url, params=params))
            except CensusResponseError as e:
                _check_too_large(e, params)
                return None

    try:
        request = next(requests)
        while True:
            if isinstance(request, list):
                request = requests.send(
                    list(await asyncio.gather(*map(get, request))))
            else:
                request = requests.send(await get(request))
    except StopIteration as stop:
        return stop.value


def _required(doc: Any, what: str) -> Any:
    if doc is None:
        raise TigerWebError(f'Empty response from TIGERweb for {what}')
    return doc


# Layers

def _service_folder(vintage: int | str, generalized: bool) -> tuple[str, str]:
    """The folder and (for full-resolution services) service name for
    `vintage`.
    """
    if generalized:
        if vintage == 'current':
            raise ValueError('Generalized boundaries require a vintage year')
        year = int(vintage)
        return (f'Generalized_TAB{year}' if year == 2020
                else f'Generalized_ACS{year}'), ''
    if vintage == 'current':
        return 'TIGERweb', 'TIGERweb/tigerWMS_Current'
    year = int(vintage)
    if year in (2010, 2020):
        return 'TIGERweb', f'TIGERweb/tigerWMS_Census{year}'
    return 'TIGERweb', f'TIGERweb/tigerWMS_ACS{year}'


def _available_vintages(folders: Iterable[str],
                        services: Iterable[str]) -> list[str]:
    years = {m[1] for name in [*folders, *services]
             if (m := re.search(r'(?:ACS|Census|TAB)(\d{4})$', name))}
    return sorted(years)


def _list_layers(vintage: int | str, generalized: bool,
                 labels: bool) -> _Requests:
    folder, service = _service_folder(vintage, generalized)
    if generalized:
        root = _required((yield TIGERWEB_URL, {'f': 'json'}), 'the directory')
        if folder not in root.get('folders', []):
            raise ValueError(
                f'No generalized boundaries for {vintage}; vintages: '
                f'{_available_vintages(root.get("folders", []), [])}')
        listing = _required((yield f'{TIGERWEB_URL}/{folder}', {'f': 'json'}),
                            folder)
        services = [s['name'] for s in listing.get('services', [])
                    if s.get('type') == 'MapServer']
    else:
        listing = _required((yield f'{TIGERWEB_URL}/{folder}', {'f': 'json'}),
                            folder)
        names = [s['name'] for s in listing.get('services', [])]
        if service not in names:
            raise ValueError(
                f'No TIGERweb service for {vintage}; vintages: '
                f'{_available_vintages([], names)} or "current"')
        services = [service]
    layers = []
    for name in services:
        doc = _required((yield f'{TIGERWEB_URL}/{name}/MapServer',
                         {'f': 'json'}), name)
        for layer in doc.get('layers', []):
            # Group layers have no features of their own.
            if layer.get('subLayerIds'):
                continue
            if not labels and layer['name'].endswith('Labels'):
                continue
            layers.append(Layer(name, layer['id'], layer['name']))
    return layers


def list_layers(client: httpx.Client, vintage: int | str = 'current', *,
                generalized: bool = False,
                labels: bool = False) -> list[Layer]:
    """List the TIGERweb layers for a vintage.

    Args:
        client: A sync client from `uscensus.util.make_client`.
        vintage: A year (2010, or 2012 on; the decennial census services
            are used for 2010 and 2020, and the ACS services otherwise)
            or `'current'`.
        generalized: List the cartographic boundary layers instead
            (e.g. 'Counties 5M'), which need a year.
        labels: Include the label layers.

    Returns:
        The layers.

    Raises:
        ValueError: There are no services for the vintage.
        TigerWebError: TIGERweb reported an error or returned an
            unusable response.
    """
    return _run(_list_layers(vintage, generalized, labels), client)


async def alist_layers(client: httpx.AsyncClient,
                       vintage: int | str = 'current', *,
                       generalized: bool = False,
                       labels: bool = False) -> list[Layer]:
    """See `list_layers`."""
    return await _arun(_list_layers(vintage, generalized, labels), client)


def _match_layer(layers: Sequence[Layer], name: str, vintage: int | str,
                 resolution: str | None) -> Layer:
    if resolution is not None:
        if resolution.upper() not in RESOLUTIONS:
            raise ValueError(f'Invalid resolution {resolution!r}; '
                             f'expected one of {RESOLUTIONS}')
        name = f'{name} {resolution.upper()}'
    wanted = name.casefold()
    # Prefer an exact name, then a unique layer containing the name
    # (e.g. 'Congressional Districts' for '118th Congressional
    # Districts').  Generalized services list some layers twice; any
    # will do.
    exact = [layer for layer in layers if layer.name.casefold() == wanted]
    if exact:
        return exact[0]
    partial = {layer.name: layer for layer in layers
               if wanted in layer.name.casefold()}
    if len(partial) == 1:
        return next(iter(partial.values()))
    if partial:
        raise ValueError(f'Layer name {name!r} is ambiguous for {vintage}: '
                         f'{sorted(partial)}')
    raise ValueError(f'No layer {name!r} for {vintage}; layers: '
                     f'{sorted({layer.name for layer in layers})}')


def find_layer(client: httpx.Client, name: str,
               vintage: int | str = 'current', *,
               generalized: bool = False,
               resolution: str | None = None) -> Layer:
    """Find a layer by name for a vintage.

    Args:
        client: A sync client from `uscensus.util.make_client`.
        name: The layer's name, ignoring case, e.g. 'Census Tracts',
            'Counties' or 'Congressional Districts'.  Part of a name is
            enough if it matches only one layer.
        vintage: As for `list_layers`.
        generalized: Find a cartographic boundary layer.
        resolution: For generalized layers, '500K', '5M' or '20M',
            appended to the name.

    Returns:
        The layer.

    Raises:
        ValueError: No layer, or more than one, matches; or the
            vintage or resolution is invalid.
        TigerWebError: TIGERweb reported an error or returned an
            unusable response.
    """
    layers = list_layers(client, vintage, generalized=generalized)
    return _match_layer(layers, name, vintage, resolution)


async def afind_layer(client: httpx.AsyncClient, name: str,
                      vintage: int | str = 'current', *,
                      generalized: bool = False,
                      resolution: str | None = None) -> Layer:
    """See `find_layer`."""
    layers = await alist_layers(client, vintage, generalized=generalized)
    return _match_layer(layers, name, vintage, resolution)


# Features

def _state_code(state: str) -> str:
    if re.fullmatch(r'\d{2}', state):
        return state
    if (code := _STATE_FIPS.get(state.upper())) is not None:
        return code
    raise ValueError(f'Invalid state {state!r}: expected a FIPS code '
                     '(e.g. "36") or postal abbreviation (e.g. "NY")')


def _where(where: str | None, state: str | None,
           county: str | None) -> str:
    clauses = []
    if state is not None:
        clauses.append(f"STATE='{_state_code(state)}'")
    if county is not None:
        if state is None:
            raise ValueError('county requires state')
        if not re.fullmatch(r'\d{3}', county):
            raise ValueError(f'Invalid county {county!r}: expected a '
                             'three-digit FIPS code (e.g. "061")')
        clauses.append(f"COUNTY='{county}'")
    if where:
        clauses.append(f'({where})')
    return ' AND '.join(clauses) or '1=1'


def _spatial_params(point: tuple[float, float] | None,
                    bbox: tuple[float, float, float, float] | None
                    ) -> dict[str, str]:
    if point is not None and bbox is not None:
        raise ValueError('Give point or bbox, not both')
    if point is not None:
        lon, lat = point
        geometry, kind = f'{float(lon)},{float(lat)}', 'esriGeometryPoint'
    elif bbox is not None:
        xmin, ymin, xmax, ymax = (float(v) for v in bbox)
        if xmin > xmax or ymin > ymax:
            raise ValueError('bbox must be (xmin, ymin, xmax, ymax)')
        geometry = f'{xmin},{ymin},{xmax},{ymax}'
        kind = 'esriGeometryEnvelope'
    else:
        return {}
    return {'geometry': geometry, 'geometryType': kind, 'inSR': '4326',
            'spatialRel': 'esriSpatialRelIntersects'}


def _to_geodataframe(features: list[dict[str, Any]],
                     fields: list[str]) -> gpd.GeoDataFrame:
    if not features:
        return gpd.GeoDataFrame(
            {name: pd.Series(dtype=object) for name in fields},
            geometry=gpd.GeoSeries([], crs='EPSG:4326'), crs='EPSG:4326')
    gdf = gpd.GeoDataFrame.from_features(features, crs='EPSG:4326')
    # Attributes first, as in the layer.
    return gdf[[c for c in gdf.columns if c != 'geometry'] + ['geometry']]


def _check_queryable(meta: dict[str, Any], layer: _UrlLayer) -> None:
    """Refuse a layer that cannot be read as TIGERweb's are, as on some
    old servers, if its description says so.
    """
    formats = meta.get('supportedQueryFormats')
    if formats is not None and 'geojson' not in formats.lower():
        raise TigerWebError(f'{layer.name} does not offer GeoJSON, only '
                            f'{formats}')
    capabilities = meta.get('advancedQueryCapabilities') or {}
    if capabilities.get('supportsPagination') is False:
        raise TigerWebError(f'{layer.name} does not support reading '
                            'features in pages')


def _query_features(layer: Layer | _UrlLayer, *, where: str | None, state: str | None,
                    county: str | None,
                    point: tuple[float, float] | None,
                    bbox: tuple[float, float, float, float] | None,
                    fields: Sequence[str], geometry: bool,
                    simplify: float | None,
                    page_size: int | None) -> _Requests:
    meta = _required((yield layer.url, {'f': 'json'}), layer.name)
    if isinstance(layer, _UrlLayer):
        _check_queryable(meta, layer)
    layer_fields = [f['name'] for f in meta.get('fields') or []
                    if f.get('type') != 'esriFieldTypeGeometry']
    unknown = [f for f in fields if f != '*' and f not in layer_fields]
    if unknown:
        raise ValueError(f'Unknown fields for {layer.name}: {unknown}; '
                         f'fields: {layer_fields}')
    if (state is not None or county is not None) and 'STATE' not in layer_fields:
        raise ValueError(f'{layer.name} has no STATE field to filter on; '
                         'use where, point or bbox')
    max_records = meta.get('maxRecordCount') or DEFAULT_PAGE_SIZE
    size = min(page_size or (DEFAULT_PAGE_SIZE if geometry else max_records),
               max_records)
    # Many map services give the ID field only by its type.
    id_field = meta.get('objectIdField') or next(
        (f['name'] for f in meta.get('fields') or []
         if f.get('type') == 'esriFieldTypeOID'), 'OBJECTID')
    params: dict[str, Any] = {
        'where': _where(where, state, county),
        'outFields': ','.join(fields),
        'returnGeometry': 'true' if geometry else 'false',
        'outSR': '4326',
        'orderByFields': id_field,
        'f': 'geojson',
        **_spatial_params(point, bbox),
    }
    if simplify:
        params['maxAllowableOffset'] = str(float(simplify))
    url = f'{layer.url}/query'
    # The first page alone: most queries need no more.
    features, size, more = yield from _pages(layer, url, params, 0, size,
                                             size)
    if more:
        counted = yield url, {**params, 'returnCountOnly': 'true',
                              'f': 'json'}
        count = counted.get('count') if counted else None
        if count is None:
            rest, _, _ = yield from _pages(layer, url, params, len(features),
                                           size, None)
            features.extend(rest)
        else:
            offsets = range(len(features), count, size)
            docs = yield [(url, _page(params, offset, size))
                          for offset in offsets]
            for offset, doc in zip(offsets, docs, strict=True):
                if doc is None:
                    # Too large for the server: this page in smaller ones.
                    rest, _, _ = yield from _pages(
                        layer, url, params, offset, _smaller(layer, size),
                        size)
                    features.extend(rest)
                    continue
                batch = doc.get('features', [])
                features.extend(batch)
                wanted = min(size, count - offset)
                if len(batch) < wanted:
                    # The server sent fewer than it was asked for.
                    rest, _, _ = yield from _pages(
                        layer, url, params, offset + len(batch), size,
                        wanted - len(batch))
                    features.extend(rest)
            if len(features) < count:
                raise TigerWebError(
                    f'{_server(layer.url)} returned only {len(features)} of '
                    f'the {count} features of {layer.name}')
    out = layer_fields if fields == ('*',) or '*' in fields else list(fields)
    return _to_geodataframe(features, out)


def _page(params: dict[str, Any], offset: int, size: int) -> dict[str, Any]:
    return {**params, 'resultOffset': str(offset),
            'resultRecordCount': str(size)}


def _smaller(layer: Layer | _UrlLayer, size: int) -> int:
    """The page size to retry with after a response was too large."""
    if size <= MIN_PAGE_SIZE:
        raise TigerWebError(
            f'{_server(layer.url)} returned no data for {layer.name}, even '
            f'{size} features at a time; try simplify')
    size = max(size // 2, MIN_PAGE_SIZE)
    _logger.info('Response too large for %s; retrying %d features at a time',
                 _server(layer.url), size)
    return size


def _pages(layer: Layer | _UrlLayer, url: str, params: dict[str, Any], offset: int,
           size: int, limit: int | None
           ) -> Generator[_Request, Any,
                          tuple[list[dict[str, Any]], int, bool]]:
    """Features from `offset` one page after another, up to `limit` of
    them (or all), shrinking the page when a response is too large.  Returns them,
    the page size reached, and whether the server has more.
    """
    features: list[dict[str, Any]] = []
    while True:
        want = size if limit is None else min(size, limit - len(features))
        doc = yield url, _page(params, offset + len(features), want)
        if doc is None:
            # The response was too large for the server; retry smaller.
            size = _smaller(layer, size)
            continue
        batch = doc.get('features', [])
        features.extend(batch)
        more = bool(doc.get('exceededTransferLimit')
                    or doc.get('properties', {}).get('exceededTransferLimit'))
        if not more or not batch or (limit is not None
                                     and len(features) >= limit):
            return features, size, more and bool(batch)


def _known_layer(layer: Layer | str, vintage: int | str, generalized: bool,
                 resolution: str | None, state: str | None,
                 county: str | None) -> Layer | _UrlLayer | None:
    """The layer, if it is one or a URL; None for a name to look up."""
    if isinstance(layer, Layer):
        return layer
    if not re.match(r'\s*https?://', layer, re.IGNORECASE):
        return None
    given = [name for name, value in (
        ('vintage', vintage != 'current'), ('generalized', generalized),
        ('resolution', resolution is not None), ('state', state is not None),
        ('county', county is not None)) if value]
    if given:
        raise ValueError(f'{", ".join(given)}: not allowed with the URL of a '
                         'layer, only with a name or a Layer; use where, '
                         'point or bbox to filter its features')
    return _UrlLayer(layer)


def query_features(
        client: httpx.Client,
        layer: Layer | str,
        *,
        vintage: int | str = 'current',
        generalized: bool = False,
        resolution: str | None = None,
        where: str | None = None,
        state: str | None = None,
        county: str | None = None,
        point: tuple[float, float] | None = None,
        bbox: tuple[float, float, float, float] | None = None,
        fields: Sequence[str] = ('*',),
        geometry: bool = True,
        simplify: float | None = None,
        page_size: int | None = None) -> gpd.GeoDataFrame:
    """Get a layer's features, optionally filtered.

    The filters are all optional and combine with AND.  Results are
    paged automatically, and a page too large for the server is retried
    with smaller pages.

    Args:
        client: A sync client from `uscensus.util.make_client`.
        layer: A `Layer`; a name to look up with `find_layer`, using
            `vintage`, `generalized` and `resolution`; or the URL of a
            layer on any public ArcGIS server, e.g.
            `'https://.../FeatureServer/0'`, for which those three,
            `state` and `county` cannot be used.  Results are cached
            like any others (for the client's `cache_days`), so changes
            that a city makes to a layer may not appear at once.
        vintage: As for `list_layers`.
        generalized: As for `find_layer`.
        resolution: As for `find_layer`.
        where: An SQL condition on the layer's fields, e.g.
            `"AREALAND > 1000000"`.
        state: A state FIPS code (e.g. `'36'`) or postal abbreviation
            (e.g. `'NY'`).
        county: A three-digit county FIPS code; needs `state`.
        point: A (longitude, latitude) point: features containing it,
            e.g. the tract an address is in.
        bbox: An (xmin, ymin, xmax, ymax) box in longitude and
            latitude: features intersecting it.
        fields: The attribute fields to return; by default all.
        geometry: Whether to return geometry; without it (the geometry
            column is then empty) queries are much faster.
        simplify: Let the server generalize geometry, keeping it within
            this many degrees of the original (e.g. 0.001, about 100 m);
            None or 0 (the default) for full resolution.
        page_size: Features per request; by default 1000.

    Returns:
        The features, in WGS 84 longitude/latitude (EPSG:4326).

    Raises:
        ValueError: An invalid argument, e.g. `county` without `state`,
            both `point` and `bbox`, or a field the layer doesn't have.
        TigerWebError: The server reported an error or returned an
            unusable response, or cannot return GeoJSON in pages.
    """
    resolved = _known_layer(layer, vintage, generalized, resolution, state,
                            county) or find_layer(
        client, str(layer), vintage, generalized=generalized,
        resolution=resolution)
    return _run(_query_features(
        resolved, where=where, state=state, county=county, point=point,
        bbox=bbox, fields=tuple(fields), geometry=geometry,
        simplify=simplify, page_size=page_size), client)


async def aquery_features(
        client: httpx.AsyncClient,
        layer: Layer | str,
        *,
        vintage: int | str = 'current',
        generalized: bool = False,
        resolution: str | None = None,
        where: str | None = None,
        state: str | None = None,
        county: str | None = None,
        point: tuple[float, float] | None = None,
        bbox: tuple[float, float, float, float] | None = None,
        fields: Sequence[str] = ('*',),
        geometry: bool = True,
        simplify: float | None = None,
        page_size: int | None = None) -> gpd.GeoDataFrame:
    """See `query_features`."""
    resolved = _known_layer(layer, vintage, generalized, resolution, state,
                            county) or await afind_layer(
        client, str(layer), vintage, generalized=generalized,
        resolution=resolution)
    return await _arun(_query_features(
        resolved, where=where, state=state, county=county, point=point,
        bbox=bbox, fields=tuple(fields), geometry=geometry,
        simplify=simplify, page_size=page_size), client)


# Boundaries keyed by GEOID

_BOUNDARY_FIELDS = ('GEOID', 'NAME')


def _index_by_geoid(gdf: gpd.GeoDataFrame, layer: Layer | str
                    ) -> gpd.GeoDataFrame:
    if 'GEOID' not in gdf.columns:
        raise TigerWebError(f'{layer} has no GEOID field')
    return gdf.set_index('GEOID')


def get_boundaries(
        client: httpx.Client,
        layer: Layer | str,
        *,
        vintage: int | str = 'current',
        generalized: bool = False,
        resolution: str | None = None,
        state: str | None = None,
        county: str | None = None,
        where: str | None = None,
        fields: Sequence[str] = _BOUNDARY_FIELDS,
        simplify: float | None = None) -> gpd.GeoDataFrame:
    """Get a layer's boundaries, indexed by GEOID, to join to Census
    Data API results.

    Use the vintage of the data: boundaries (tracts in particular)
    change between vintages.  The arguments are as for
    `query_features`, except that `fields` defaults to NAME (GEOID is
    always included, as the index).  Other servers' layers often have no
    GEOID field; use `query_features` for those.

    Returns:
        The boundaries, indexed by GEOID, in WGS 84 longitude/latitude
        (EPSG:4326).

    Raises:
        TigerWebError: The layer has no GEOID field, or TIGERweb
            reported an error.

    Example:
        Join query results to their tracts with `geoid`:

        ```python
        boundaries = get_boundaries(client, 'Census Tracts', vintage=2023,
                                    state='NY', county='061')
        gdf = boundaries.join(data.set_index(geoid(data)), how='inner')
        ```
    """
    fields = tuple(dict.fromkeys(('GEOID', *fields)))
    gdf = query_features(client, layer, vintage=vintage,
                         generalized=generalized, resolution=resolution,
                         state=state, county=county, where=where,
                         fields=fields, simplify=simplify)
    return _index_by_geoid(gdf, layer)


async def aget_boundaries(
        client: httpx.AsyncClient,
        layer: Layer | str,
        *,
        vintage: int | str = 'current',
        generalized: bool = False,
        resolution: str | None = None,
        state: str | None = None,
        county: str | None = None,
        where: str | None = None,
        fields: Sequence[str] = _BOUNDARY_FIELDS,
        simplify: float | None = None) -> gpd.GeoDataFrame:
    """See `get_boundaries`."""
    fields = tuple(dict.fromkeys(('GEOID', *fields)))
    gdf = await aquery_features(client, layer, vintage=vintage,
                                generalized=generalized,
                                resolution=resolution, state=state,
                                county=county, where=where, fields=fields,
                                simplify=simplify)
    return _index_by_geoid(gdf, layer)


def _has(df: pd.DataFrame, name: str) -> bool:
    """Whether `df` has a column or a level of its index called `name`."""
    return name in df.columns or name in df.index.names


def _values(df: pd.DataFrame, name: str) -> pd.Series:
    """The column or level of the index called `name`, as strings."""
    if name in df.columns:
        return df[name].astype(str)
    return pd.Series(df.index.get_level_values(name), index=df.index
                     ).astype(str)


def geoid(df: pd.DataFrame, columns: Sequence[str] | None = None
          ) -> pd.Series:
    """Compute the GEOID of each row of Census Data API results,
    matching TIGERweb's GEOID field (e.g. '36061007600' for a tract).

    The GEOID comes from the GEO_ID or ucgid column when there is one
    (e.g. '1400000US36061007600'); otherwise the geography code columns
    are concatenated; and without those, a `GEOID` column is used as it
    is (as `uscensus.geo.apply_crosswalk` returns, without a `level`).
    The codes and `GEOID` can also be levels of the index, as in
    tabulations by geography.

    Args:
        df: Results from `QueryBuilder.query`.
        columns: The geography code columns to concatenate, outermost
            first (e.g. `['state', 'county', 'tract']`); by default
            those `QueryBuilder` recorded in `df.attrs['geography']`.

    Returns:
        The GEOIDs, with `df`'s index.

    Raises:
        ValueError: There's no GEO_ID or ucgid column, no geography
            columns to use and no GEOID column, or `columns` names
            columns `df` lacks.
    """
    for column in ('GEO_ID', 'ucgid'):
        if column in df.columns:
            ids = df[column].astype(str)
            if ids.str.contains('US').all():
                return ids.str.split('US', n=1).str[1].rename('GEOID')
    if columns is None:
        columns = df.attrs.get('geography')
    if not columns and _has(df, 'GEOID'):
        return _values(df, 'GEOID').rename('GEOID')
    if not columns:
        raise ValueError('No GEO_ID, ucgid or GEOID column, and no '
                         'geography columns given or recorded; pass '
                         'columns')
    missing = [c for c in columns if not _has(df, c)]
    if missing:
        raise ValueError(f'Geography columns missing from df: {missing}')
    ids = pd.concat([_values(df, c) for c in columns], axis=1
                    ).agg(''.join, axis=1)
    return ids.rename('GEOID')


_Frame = TypeVar('_Frame', bound=pd.DataFrame)


def _with_geoid(df: _Frame, column: str) -> _Frame:
    """`df` with its GEOIDs in `column`: added, first, by `geoid` if it
    is `GEOID` and `df` has no such column.
    """
    if column in df.columns:
        return df
    if column != 'GEOID':
        raise ValueError(f'No column {column!r}')
    ids = geoid(df)
    df = df.copy()
    df.insert(0, 'GEOID', ids)
    return df
