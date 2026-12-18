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
   so data and geometry join in one line::

       tracts = get_boundaries(client, 'Census Tracts', vintage=2023,
                               state='36', county='061')
       data = QueryBuilder(ds).set_fields('B19013_001E') \\
           .set_geo_for('tract', '*') \\
           .add_geo_in('state', '36').add_geo_in('county', '061').query()
       gdf = tracts.join(data.set_index(geoid(data)), how='inner')

Each function has an `a`-prefixed async twin for async clients.

TIGERweb geometry is full resolution (TIGER/Line), which suits
tract-level and local maps and spatial lookups.  For national or
state-wide maps pass `generalized=True` (cartographic boundary
geometry, at `resolution` '500K', '5M' or '20M', clipped to the
shoreline), or `simplify` to have the server generalize geometry.
`get_state_boundaries` and `get_county_boundaries` (`uscensus.tiger.states`)
download the cartographic boundary files instead, with different
column names (e.g. STATEFP rather than STATE).

Geometry is returned in WGS 84 longitude/latitude (EPSG:4326).
"""
from __future__ import annotations

import json
import logging
import re
from collections.abc import Generator, Iterable, Sequence
from dataclasses import dataclass
from typing import Any

import geopandas as gpd
import httpx
import pandas as pd

from uscensus.util.errors import CensusError
from uscensus.util.webcache import afetch, fetch

_logger = logging.getLogger(__name__)

TIGERWEB_URL = 'https://tigerweb.geo.census.gov/arcgis/rest/services'

# Features per request when geometry is returned.  TIGERweb fails
# (an empty response) when a response is too large; full-resolution
# tracts for a whole state, for instance, are around 40 MB.
DEFAULT_PAGE_SIZE = 1000
# Halve the page size on a failed page down to this.
MIN_PAGE_SIZE = 10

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


class TigerWebError(CensusError):
    """TIGERweb reported an error or returned an unusable response."""


@dataclass(frozen=True)
class Layer:
    """A TIGERweb map service layer, e.g. ('TIGERweb/tigerWMS_ACS2023',
    8, 'Census Tracts').
    """
    service: str
    id: int
    name: str

    @property
    def url(self) -> str:
        return f'{TIGERWEB_URL}/{self.service}/MapServer/{self.id}'


# Request/response plumbing.  The functions below are written once, as
# generators that yield the (url, params) of each request and receive
# its parsed JSON (None for an empty response); `_run` and `_arun`
# drive them with a sync or async client.

_Requests = Generator[tuple[str, dict[str, Any]], Any, Any]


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
        details = '; '.join(d for d in error.get('details', []) if d)
        raise TigerWebError(
            f'TIGERweb error {error.get("code")}: {error.get("message")}'
            + (f' ({details})' if details else ''))
    return doc


def _run(requests: _Requests, client: httpx.Client) -> Any:
    try:
        url, params = next(requests)
        while True:
            url, params = requests.send(
                _parse(fetch(url, client, params=params)))
    except StopIteration as stop:
        return stop.value


async def _arun(requests: _Requests, client: httpx.AsyncClient) -> Any:
    try:
        url, params = next(requests)
        while True:
            url, params = requests.send(
                _parse(await afetch(url, client, params=params)))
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
    """List the TIGERweb layers for `vintage`: a year (2010, 2012-, using
    the decennial census services for 2010 and 2020 and the ACS
    services otherwise) or 'current'.

    With `generalized`, list the cartographic boundary layers instead
    (e.g. 'Counties 5M').  Label layers are left out unless `labels`.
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
    """Find the layer for `vintage` named `name` (case insensitive),
    e.g. 'Census Tracts', 'Counties' or 'Congressional Districts'.  A
    name that only part of one layer's name matches is accepted.

    For generalized layers, `resolution` ('500K', '5M' or '20M') is
    appended to the name.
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


def _query_features(layer: Layer, *, where: str | None, state: str | None,
                    county: str | None,
                    point: tuple[float, float] | None,
                    bbox: tuple[float, float, float, float] | None,
                    fields: Sequence[str], geometry: bool,
                    simplify: float | None,
                    page_size: int | None) -> _Requests:
    meta = _required((yield layer.url, {'f': 'json'}), layer.name)
    layer_fields = [f['name'] for f in meta.get('fields', [])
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
    id_field = meta.get('objectIdField') or 'OBJECTID'
    params: dict[str, Any] = {
        'where': _where(where, state, county),
        'outFields': ','.join(fields),
        'returnGeometry': 'true' if geometry else 'false',
        'outSR': '4326',
        'orderByFields': id_field,
        'f': 'geojson',
        **_spatial_params(point, bbox),
    }
    if simplify is not None:
        params['maxAllowableOffset'] = str(float(simplify))
    features: list[dict[str, Any]] = []
    while True:
        page = {**params, 'resultOffset': str(len(features)),
                'resultRecordCount': str(size)}
        doc = yield f'{layer.url}/query', page
        if doc is None:
            # The response was too large for the server; retry smaller.
            if size <= MIN_PAGE_SIZE:
                raise TigerWebError(
                    f'TIGERweb returned no data for {layer.name}, even '
                    f'{size} features at a time; try simplify')
            size = max(size // 2, MIN_PAGE_SIZE)
            _logger.info('Empty TIGERweb response; retrying %d features '
                         'at a time', size)
            continue
        batch = doc.get('features', [])
        features.extend(batch)
        more = (doc.get('exceededTransferLimit')
                or doc.get('properties', {}).get('exceededTransferLimit'))
        if not more or not batch:
            break
    out = layer_fields if fields == ('*',) or '*' in fields else list(fields)
    return _to_geodataframe(features, out)


def _layer_or_name(layer: Layer | str) -> Layer | None:
    return layer if isinstance(layer, Layer) else None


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
    """Return the features of `layer` (a `Layer`, or a name for
    `find_layer` with `vintage`, `generalized` and `resolution`) as a
    GeoDataFrame in EPSG:4326.

    Filters, all optional and combined with AND:
      * state: FIPS code or postal abbreviation; county: three-digit
        FIPS code (requires state).
      * where: an SQL condition on the layer's fields, e.g.
        "AREALAND > 1000000".
      * point (lon, lat) or bbox (xmin, ymin, xmax, ymax): features
        intersecting it, e.g. the tract containing a point.

    Other options:
      * fields: the attribute fields to return (default all).
      * geometry: False to return attributes only (the geometry column
        is then empty), which is much faster.
      * simplify: let the server generalize geometry, keeping it within
        this many degrees of the original (e.g. 0.001, about 100 m).
      * page_size: features per request; by default 1000 with
        geometry.  Results are paged, and a page too large for the
        server is retried with smaller pages.
    """
    resolved = _layer_or_name(layer) or find_layer(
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
    resolved = _layer_or_name(layer) or await afind_layer(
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
    """Return the boundaries of `layer`'s geographies, indexed by GEOID,
    with `fields` (by default NAME) as columns.  The arguments are as
    for `query_features`.

    Join Census Data API results to them with `geoid`::

        boundaries.join(data.set_index(geoid(data)), how='inner')

    Use the vintage of the data: boundaries (tracts in particular)
    change between vintages.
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


def geoid(data: pd.DataFrame, columns: Sequence[str] | None = None
          ) -> pd.Series:
    """The GEOID of each row of Census Data API results, matching
    TIGERweb's GEOID field (e.g. '36061007600' for a tract).

    Taken from the GEO_ID or ucgid column when there is one (e.g.
    '1400000US36061007600'); otherwise the geography code columns are
    concatenated: `columns` if given (e.g. ['state', 'county',
    'tract']), or those `QueryBuilder` recorded in
    `data.attrs['geography']`.
    """
    for column in ('GEO_ID', 'ucgid'):
        if column in data.columns:
            ids = data[column].astype(str)
            if ids.str.contains('US').all():
                return ids.str.split('US', n=1).str[1].rename('GEOID')
    if columns is None:
        columns = data.attrs.get('geography')
    if not columns:
        raise ValueError('No GEO_ID or ucgid column, and no geography '
                         'columns given or recorded; pass columns')
    missing = [c for c in columns if c not in data.columns]
    if missing:
        raise ValueError(f'Geography columns not in data: {missing}')
    ids = data[list(columns)].astype(str).agg(''.join, axis=1)
    return ids.rename('GEOID')
