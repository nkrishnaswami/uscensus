"""Maps of Census Data API results.

 * `with_geometry` attaches each row's boundary, from TIGERweb, to
   Census Data API results, using the level and vintage `QueryBuilder`
   records (`QueryBuilder.with_geometry` does it as part of the query).
 * `shift_states` moves Alaska, Hawaii and Puerto Rico under the
   contiguous states, for national maps.
 * `erase_water` removes lakes, rivers and coastal water from
   boundaries, which TIGERweb's include.
 * `plot_map` draws a choropleth map with matplotlib, which (like
   mapclassify, for `scheme`) is an optional dependency: install
   `uscensus[maps]` for both.

The functions that make requests have `a`-prefixed async twins.

Example:
    ```python
    rent = (QueryBuilder(acs)
            .set_fields('B25064_001E')
            .set_geo_for('county', '*')
            .with_geometry()
            .query())
    plot_map(shift_states(rent), 'B25064_001E', scheme='quantiles')
    ```
"""
import asyncio
import logging
import re
from typing import TYPE_CHECKING, Any

import geopandas as gpd
import httpx
import pandas as pd
import shapely
from shapely import affinity

from uscensus.geo.containment import (
    AIANNH,
    AIANNH_RESERVATION,
    AIANNH_TRUST_LAND,
    EQUAL_AREA,
    GEOID_PARTS,
    LAYERS,
    LEVEL_ALIASES,
    URBAN_AREA,
    _concat,
    _where_geoids,
    _whole,
    level_layers,
)
from uscensus.geo.tigerweb import (
    Layer,
    afind_layer,
    aquery_features,
    find_layer,
    geoid,
    query_features,
)

if TYPE_CHECKING:
    from matplotlib.axes import Axes

_logger = logging.getLogger(__name__)

# How far (in degrees) TIGERweb may simplify boundaries for maps, by
# level when not given: about 500 m for states, 100 m for counties and
# similar, and 10 m for the rest (tracts are a few hundred meters across
# in cities).  Simplified boundaries download many times faster.
_SIMPLIFY = {
    'state': 0.005,
    'county': 0.001,
    'congressional district': 0.001,
    'metropolitan statistical area/micropolitan statistical area': 0.001,
    'metropolitan division': 0.001,
    'combined statistical area': 0.001,
    URBAN_AREA: 0.001,
}
_DEFAULT_SIMPLIFY = 0.0001

# The most GEOIDs to list in one TIGERweb query; a state with more is
# fetched whole, with a state filter, instead.
_MAX_GEOIDS = 100

# The levels not in states: more than `_MAX_GEOIDS` are fetched as whole
# layers, which have a few thousand geographies at most, since listing
# them would repeat the query of every layer for each list.
_WHOLE_LAYERS = {AIANNH, AIANNH_RESERVATION, AIANNH_TRUST_LAND, URBAN_AREA}

# The features per request of a whole layer: urban areas have detailed
# boundaries, and TIGERweb can take longer than the timeout for 250.
_WHOLE_PAGE_SIZE = 100

# TIGERweb's water bodies (current boundaries only), for `erase_water`.
_WATER = Layer('TIGERweb/Hydro', 1, 'Areal Hydrography')

# By default, `erase_water` ignores water bodies smaller than this, in
# square meters (1 km²): ponds and streams that wouldn't show on a map
# but would slow it down.
DEFAULT_MIN_WATER_AREA = 1_000_000


# ---------------------------------------------------------------------------
# Attaching boundaries
# ---------------------------------------------------------------------------

class _GeometryRequest:
    """The TIGERweb queries for the boundaries of Census Data API
    results.
    """

    def __init__(self, df: pd.DataFrame, level: str | None,
                 vintage: int | str | None, simplify: float | None) -> None:
        if 'geometry' in df.columns:
            raise ValueError('df already has a geometry column')
        name = level or df.attrs.get('level')
        if not name:
            raise ValueError('No geography level given or recorded in '
                             "df.attrs['level']; pass level")
        name = LEVEL_ALIASES.get(name, name)
        if name not in LAYERS:
            raise ValueError(
                f'No boundaries for geography level {name!r}: expected '
                f'one of {", ".join(map(repr, LAYERS))}')
        self.level: str = name
        found = vintage or df.attrs.get('vintage')
        if found is None:
            raise ValueError("No vintage given or recorded in "
                             "df.attrs['vintage']; pass vintage")
        self.layers = level_layers(name, found, df.attrs.get('dataset'))
        if simplify is None:
            simplify = _SIMPLIFY.get(self.level, _DEFAULT_SIMPLIFY)
        self.simplify = simplify
        self.df = df
        self.geoids = geoid(df)

    def queries(self) -> list[dict[str, Any]]:
        """The `query_features` arguments, other than the layer."""
        # Anything but letters and digits can't be a GEOID (so has no
        # boundary), and could change the meaning of the query.
        wanted = [value for value in dict.fromkeys(self.geoids.dropna())
                  if re.fullmatch(r'[0-9A-Za-z]+', value)]
        by_state: dict[str | None, list[str]] = {}
        nested = GEOID_PARTS[self.level][0][0] == 'state'
        for value in wanted:
            by_state.setdefault(value[:2] if nested else None, []).append(value)
        common = {'fields': ['GEOID'], 'simplify': self.simplify}
        queries = []
        for state, geoids in by_state.items():
            if state is not None and len(geoids) > _MAX_GEOIDS:
                queries.append({**common, 'state': state})
                continue
            if self.level in _WHOLE_LAYERS and len(geoids) > _MAX_GEOIDS:
                queries.append({**common, 'page_size': _WHOLE_PAGE_SIZE})
                continue
            for start in range(0, len(geoids), _MAX_GEOIDS):
                chunk = geoids[start:start + _MAX_GEOIDS]
                queries.append({
                    **common, 'where': _where_geoids(self.level, chunk)})
        return queries

    def result(self, found: list[gpd.GeoDataFrame]) -> gpd.GeoDataFrame:
        boundaries: dict[str, Any] = {}
        if found:
            features = _whole(self.level, _concat(found))
            boundaries.update(zip(features['GEOID'], features.geometry,
                                  strict=True))
        geometry: list[Any] = [boundaries.get(value) for value in self.geoids]
        missing = sum(g is None for g in geometry)
        if missing:
            _logger.warning('No boundary for %d of %d rows', missing,
                            len(geometry))
        out = gpd.GeoDataFrame(
            self.df.copy(),
            geometry=gpd.GeoSeries(geometry, index=self.df.index,
                                   crs='EPSG:4326'))
        out.attrs = dict(self.df.attrs)
        return out


def with_geometry(
        client: httpx.Client,
        df: pd.DataFrame,
        *,
        level: str | None = None,
        vintage: int | str | None = None,
        simplify: float | None = None,
) -> gpd.GeoDataFrame:
    """Attach each row's boundary to Census Data API results.

    The boundaries come from TIGERweb, for the data's vintage, matched by
    GEOID (from `uscensus.geo.geoid`); only the states (or GEOIDs) the
    data covers are fetched.  Rows for part of a geography, such as its
    rural part (a `GEOCOMP` predicate), get the whole one's boundary.

    Args:
        client: A sync client from `uscensus.util.make_client`.
        df: Results from `QueryBuilder.query`, or any DataFrame with
            a GEO_ID or ucgid column or geography code columns.
        level: The data's geography level, one of
            `uscensus.geo.containment.LAYERS` (or `'zcta'`); by default
            `df.attrs['level']`.
        vintage: Whose boundaries, as for `uscensus.geo.list_layers`; by
            default `df.attrs['vintage']`.
        simplify: How far, in degrees, TIGERweb may simplify the
            boundaries; by default about 500 m for states, 100 m for
            counties, congressional districts, and metropolitan and
            urban areas,
            and 10 m for the rest (None, the default).  0 for full
            resolution.

    Returns:
        A copy of `df`, with its index and `attrs`, as a GeoDataFrame
        in longitude and latitude (EPSG:4326).  Rows with no boundary
        (logged as a warning) have no geometry.

    Raises:
        ValueError: No level or vintage given or recorded, a level
            without boundaries, or `df` already has a geometry column.
        uscensus.geo.TigerWebError: TIGERweb reported an error.

    Example:
        ```python
        counties = with_geometry(client, rent)
        counties.plot(column='B25064_001E')
        ```
    """
    request = _GeometryRequest(df, level, vintage, simplify)
    layers = [find_layer(client, *layer) for layer in request.layers]
    return request.result([
        query_features(client, layer, **query)
        for query in request.queries() for layer in layers])


async def awith_geometry(
        client: httpx.AsyncClient,
        df: pd.DataFrame,
        *,
        level: str | None = None,
        vintage: int | str | None = None,
        simplify: float | None = None,
) -> gpd.GeoDataFrame:
    """See `with_geometry`."""
    request = _GeometryRequest(df, level, vintage, simplify)
    layers = await asyncio.gather(*(
        afind_layer(client, *layer) for layer in request.layers))
    return request.result(list(await asyncio.gather(*(
        aquery_features(client, layer, **query)
        for query in request.queries() for layer in layers))))


# ---------------------------------------------------------------------------
# National maps
# ---------------------------------------------------------------------------

class _Inset:
    """A region `shift_states` moves: which features are in it (by a
    point inside each, in longitude and latitude), the projection to
    draw it in, and where a fixed anchor point goes, in `EQUAL_AREA`
    coordinates.
    """

    def __init__(self, name: str, bounds: tuple[float, float, float, float],
                 crs: str, anchor: tuple[float, float],
                 target: tuple[float, float]) -> None:
        self.name = name
        self.bounds = bounds
        self.crs = crs
        self.anchor = anchor
        self.target = target

    def contains(self, lon: Any, lat: Any) -> Any:
        xmin, ymin, xmax, ymax = self.bounds
        if xmin > xmax:
            # Across the antimeridian (Alaska's western Aleutians).
            in_lon = (lon >= xmin) | (lon <= xmax)
        else:
            in_lon = (lon >= xmin) & (lon <= xmax)
        return in_lon & (lat >= ymin) & (lat <= ymax)

    def move(self, geometry: gpd.GeoSeries, scale: float) -> gpd.GeoSeries:
        projected = geometry.to_crs(self.crs)
        anchor = gpd.GeoSeries.from_xy(
            [self.anchor[0]], [self.anchor[1]], crs='EPSG:4326'
        ).to_crs(self.crs)
        origin = (float(anchor.x.iloc[0]), float(anchor.y.iloc[0]))
        dx, dy = self.target[0] - origin[0], self.target[1] - origin[1]
        return gpd.GeoSeries(
            [None if g is None else affinity.translate(
                affinity.scale(g, scale, scale, origin=origin), dx, dy)
             for g in projected],
            index=geometry.index, crs=EQUAL_AREA)


# The regions `shift_states` moves, each drawn in its own projection
# (Alaska and Hawaii Albers equal-area, Puerto Rico's state plane) so
# they aren't skewed as they are far from the contiguous states'
# projection.  The targets put Alaska below California and Arizona,
# Hawaii below New Mexico and Texas, and Puerto Rico (with the US Virgin
# Islands) east of Florida.
_ALASKA = _Inset('Alaska', (172.0, 51.0, -129.0, 72.0), 'EPSG:3338',
                 (-152.0, 63.0), (-1_500_000.0, 450_000.0))
_HAWAII = _Inset('Hawaii', (-179.0, 18.5, -154.5, 29.0), 'ESRI:102007',
                 (-157.0, 20.5), (-700_000.0, 330_000.0))
_PUERTO_RICO = _Inset('Puerto Rico', (-68.0, 17.5, -64.4, 18.8),
                      'EPSG:32161', (-66.5, 18.2), (1_950_000.0, 330_000.0))

# The Pacific territories (Guam and the Northern Mariana Islands, and
# American Samoa), which `shift_states` drops unless asked to keep them:
# a map including them would be mostly ocean.
_PACIFIC = (_Inset('Guam and the Northern Mariana Islands',
                   (144.0, 13.0, 147.0, 21.0), '', (0, 0), (0, 0)),
            _Inset('American Samoa', (-171.5, -14.7, -168.0, -10.9), '',
                   (0, 0), (0, 0)))


def shift_states(
        gdf: gpd.GeoDataFrame,
        *,
        alaska_scale: float = 0.35,
        puerto_rico_scale: float = 2.0,
        keep_pacific: bool = False,
) -> gpd.GeoDataFrame:
    """Move Alaska, Hawaii and Puerto Rico under the contiguous states,
    for national maps.

    Features are assigned by where they are, so it works for any
    geography (counties, ZCTAs, points, ...), and the same feature always
    lands in the same place, whatever else is in `gdf`.  Each of the
    three is drawn in its own projection, so it isn't skewed, and Alaska
    is shrunk (by default; it would otherwise be a fifth of the map) and
    Puerto Rico, with the US Virgin Islands, enlarged.  The Pacific
    territories (Guam, the Northern Mariana Islands and American Samoa)
    are dropped unless `keep_pacific`.

    The result is in `EQUAL_AREA` (CONUS Albers) coordinates, but the
    moved features aren't where that projection would put them: it's
    for drawing, not measuring.

    Args:
        gdf: Features with a CRS, e.g. from `with_geometry`.
        alaska_scale: How much to scale Alaska; 1 for its true size
            relative to the other states.
        puerto_rico_scale: How much to scale Puerto Rico and the US
            Virgin Islands.
        keep_pacific: Keep the Pacific territories, unmoved, rather than
            dropping them.

    Returns:
        A copy of `gdf` in `EQUAL_AREA` coordinates, with its `attrs`.

    Raises:
        ValueError: `gdf` has no CRS.
    """
    if gdf.crs is None:
        raise ValueError('gdf has no CRS')
    lonlat = gdf.geometry.to_crs('EPSG:4326')
    points = shapely.point_on_surface(lonlat.values)
    lon, lat = shapely.get_x(points), shapely.get_y(points)
    geometry = gdf.geometry.to_crs(EQUAL_AREA)
    for inset, scale in ((_ALASKA, alaska_scale), (_HAWAII, 1.0),
                         (_PUERTO_RICO, puerto_rico_scale)):
        mask = inset.contains(lon, lat)
        if mask.any():
            geometry[mask] = inset.move(lonlat[mask], scale)
    out = gdf.copy()
    out = out.set_geometry(geometry.set_crs(EQUAL_AREA, allow_override=True))
    if not keep_pacific:
        pacific = _PACIFIC[0].contains(lon, lat) | _PACIFIC[1].contains(lon, lat)
        out = out[~pacific]
    out.attrs = dict(gdf.attrs)
    return out


# ---------------------------------------------------------------------------
# Removing water
# ---------------------------------------------------------------------------

class _WaterRequest:
    """The TIGERweb query for the water within some features' bounds."""

    def __init__(self, gdf: gpd.GeoDataFrame, min_area: float,
                 simplify: float | None) -> None:
        if gdf.crs is None:
            raise ValueError('gdf has no CRS')
        if min_area < 0:
            raise ValueError(f'min_area must be at least 0, not {min_area}')
        self.gdf = gdf
        self.crs: Any = gdf.crs
        xmin, ymin, xmax, ymax = (
            float(v) for v in gdf.geometry.to_crs('EPSG:4326').total_bounds)
        self.query: dict[str, Any] = {
            'bbox': (xmin, ymin, xmax, ymax),
            'where': f'AREAWATER >= {float(min_area)}',
            'fields': ['AREAWATER'],
            'simplify': _DEFAULT_SIMPLIFY if simplify is None else simplify,
        }

    def result(self, water: gpd.GeoDataFrame) -> gpd.GeoDataFrame:
        out = self.gdf.copy()
        if not water.empty and not self.gdf.empty:
            mask = shapely.union_all(shapely.make_valid(
                water.geometry.to_crs(self.crs).values))
            geometry = shapely.make_valid(self.gdf.geometry.values)
            out = out.set_geometry(gpd.GeoSeries(
                shapely.difference(geometry, mask), index=self.gdf.index,
                crs=self.crs))
        out.attrs = dict(self.gdf.attrs)
        return out


def erase_water(
        client: httpx.Client,
        gdf: gpd.GeoDataFrame,
        *,
        min_area: float = DEFAULT_MIN_WATER_AREA,
        simplify: float | None = None,
) -> gpd.GeoDataFrame:
    """Remove water from boundaries.

    TIGERweb's boundaries include water: lakes, rivers, and the sea out
    to the three-mile limit, so a coastal or lakeside city's tracts
    reach into the water.  This subtracts TIGERweb's water bodies
    (`Areal Hydrography`, current boundaries) within `gdf`'s bounds.
    Run it before `shift_states`.

    Args:
        client: A sync client from `uscensus.util.make_client`.
        gdf: Features with a CRS, e.g. from `with_geometry`.
        min_area: Ignore water bodies smaller than this, in square
            meters: by default 1 km², keeping maps quick; 0 for all.
        simplify: How far, in degrees, TIGERweb may simplify the water's
            outlines; None (the default) for about 10 m, 0 for full
            resolution.

    Returns:
        A copy of `gdf` (with its `attrs`) with the water removed, in
        `gdf`'s CRS.  A feature that was all water has an empty
        geometry.

    Raises:
        ValueError: `gdf` has no CRS, or `min_area` is negative.
        uscensus.geo.TigerWebError: TIGERweb reported an error.
    """
    request = _WaterRequest(gdf, min_area, simplify)
    return request.result(query_features(client, _WATER, **request.query))


async def aerase_water(
        client: httpx.AsyncClient,
        gdf: gpd.GeoDataFrame,
        *,
        min_area: float = DEFAULT_MIN_WATER_AREA,
        simplify: float | None = None,
) -> gpd.GeoDataFrame:
    """See `erase_water`."""
    request = _WaterRequest(gdf, min_area, simplify)
    return request.result(
        await aquery_features(client, _WATER, **request.query))


# ---------------------------------------------------------------------------
# Plotting
# ---------------------------------------------------------------------------

# How `plot_map` dissolves features for `outline`: the GEOID prefix
# length of each outline level.
_OUTLINES = {'state': 2, 'county': 5}


def _outline(gdf: gpd.GeoDataFrame, outline: Any) -> gpd.GeoSeries:
    crs: Any = gdf.crs
    if isinstance(outline, gpd.GeoDataFrame | gpd.GeoSeries):
        return outline.geometry.to_crs(crs)
    if outline not in _OUTLINES:
        raise ValueError(f'outline must be a GeoDataFrame, a GeoSeries or one '
                         f'of {sorted(_OUTLINES)}, not {outline!r}')
    level = gdf.attrs.get('level') or ''
    names = [name for name, _ in GEOID_PARTS.get(level, ())]
    # The outline level must be a strict prefix of the features' GEOIDs.
    enclosing = ['state'] if outline == 'state' else ['state', 'county']
    if names[:len(enclosing)] != enclosing or len(names) <= len(enclosing):
        plural = 'states' if outline == 'state' else 'counties'
        raise ValueError(f"Can't outline {plural} of {level or 'unknown'} "
                         'features; pass the outlines as a GeoDataFrame')
    keys = geoid(gdf).str[:_OUTLINES[outline]]
    # Simplified boundaries can be slightly invalid, which unions reject.
    valid = gpd.GeoSeries(shapely.make_valid(gdf.geometry.values),
                          index=gdf.index, crs=crs)
    return valid.groupby(keys.to_numpy()).agg(
        shapely.union_all).set_crs(crs, allow_override=True)


def _label(gdf: gpd.GeoDataFrame, column: str) -> str:
    labels = gdf.attrs.get('labels') or {}
    label = labels.get(column)
    if not label:
        return column
    # Census labels are '!!'-separated paths, e.g.
    # 'Estimate!!Median gross rent'.
    return str(label).replace('!!', ': ').removeprefix('Estimate: ')


def plot_map(
        gdf: gpd.GeoDataFrame,
        column: str | None = None,
        *,
        ax: 'Axes | None' = None,
        scheme: str | None = None,
        k: int = 5,
        cmap: str = 'viridis',
        outline: str | gpd.GeoDataFrame | gpd.GeoSeries | None = None,
        label: str | None = None,
        title: str | None = None,
        crs: Any = EQUAL_AREA,
        missing_color: str = 'lightgray',
        figsize: tuple[float, float] = (10, 7),
        **kwargs: Any,
) -> 'Axes':
    """Draw a choropleth map of `column`, with matplotlib.

    A thin layer over `GeoDataFrame.plot` with defaults for Census data:
    an equal-area projection, rows with no value (including special
    values, which `QueryBuilder` makes NaN) in gray and in the legend,
    the legend labelled from the column's label, and optional state or
    county outlines.  Needs matplotlib, and mapclassify for `scheme`:
    install `uscensus[maps]`.

    Args:
        gdf: Features, e.g. from `with_geometry`.
        column: The column to color by; without it, only the shapes.
        ax: The matplotlib Axes to draw on; by default a new figure's.
        scheme: A mapclassify classification (e.g. `'quantiles'`,
            `'naturalbreaks'`); by default a continuous color scale.
        k: The number of classes for `scheme`.
        cmap: A matplotlib colormap name.
        outline: `'state'` or `'county'` to outline those (dissolved from
            the features; for levels nested in them), or a GeoDataFrame
            or GeoSeries of outlines to draw.
        label: The legend's label; by default the column's label from
            `gdf.attrs['labels']` (`QueryBuilder.set_descriptive`), or
            its name.
        title: The map's title.
        crs: The projection to draw in; None to draw in `gdf`'s.  Results
            of `shift_states` are already in the default, `EQUAL_AREA`.
        missing_color: The color of features with no value.
        figsize: The new figure's size, in inches, when `ax` isn't given.
        **kwargs: More arguments for `GeoDataFrame.plot`.

    Returns:
        The Axes, to customize further.

    Raises:
        ImportError: matplotlib (or for `scheme`, mapclassify) isn't
            installed.
        ValueError: An unknown column or an outline that can't be made.

    Example:
        ```python
        ax = plot_map(shift_states(counties), 'B25064_001E',
                      scheme='quantiles', outline='state')
        ```
    """
    try:
        import matplotlib.pyplot as plt  # noqa: PLC0415
    except ImportError as e:
        raise ImportError("plot_map needs matplotlib: install "
                          "'uscensus[maps]'") from e
    if column is not None and column not in gdf.columns:
        raise ValueError(f'No column {column!r}')
    if crs is not None and gdf.crs is not None:
        attrs = dict(gdf.attrs)
        gdf = gdf.to_crs(crs)
        gdf.attrs = attrs
    if ax is None:
        _, ax = plt.subplots(figsize=figsize)
    options: dict[str, Any] = {'edgecolor': 'white', 'linewidth': 0.2}
    if column is not None:
        options |= {
            'column': column, 'cmap': cmap, 'legend': True,
            'missing_kwds': {'color': missing_color, 'label': 'No data'},
        }
        legend_label = label or _label(gdf, column)
        if scheme is not None:
            values = pd.to_numeric(gdf[column], errors='coerce').dropna()
            whole = bool(len(values)) and bool((values % 1 == 0).all())
            options |= {'scheme': scheme, 'k': k, 'legend_kwds': {
                'title': legend_label,
                # Beside the map rather than over it.
                'loc': 'center left', 'bbox_to_anchor': (1, 0.5),
                # Counts and dollars without decimals.
                'fmt': '{:,.0f}' if whole else '{:,.2f}',
            }}
        else:
            options['legend_kwds'] = {'label': legend_label, 'shrink': 0.6}
    gdf.plot(ax=ax, **(options | kwargs))
    if outline is not None:
        _outline(gdf, outline).boundary.plot(ax=ax, color='black',
                                             linewidth=0.5)
    if title:
        ax.set_title(title)
    ax.set_axis_off()
    return ax
