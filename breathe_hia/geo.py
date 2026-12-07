"""
breathe_hia/geo.py — census geography helpers (Python port of R/geo.R).

Settings (tiger_year, geo_source, sfba_blocks_file, geoid_nchar, analysis_geo,
FIPS codes) live in config.py; this module only reads boundaries and works
with GEOIDs. Change settings in config.py, not here.

Boundary files are written once by prepare_sfba_blocks.py (one GeoPackage,
TIGER/Line tiger_year):
  analysis layers  blocks, block_groups, tracts, counties   (exact, unclipped)
  map layers       *_map                                    (water erased)

Nothing is read on import; each layer is loaded on first use and cached for
the session.
"""

import zipfile

import numpy as np
import pandas as pd

import config as C
from breathe_hia.io import msg, warn, stop, read_csv, write_csv

_cache = {}


# -----------------------------------------------------------------------------
# GEOIDs
# -----------------------------------------------------------------------------
def geo_parent(geoid, level):
    """Parent GEOID of any GEOID, e.g. geo_parent(block_ids, "tract").

    Every geography nests in the ones above it, so a parent GEOID is the
    leading characters of a child GEOID:
      state 06 | county 06001 | tract 06001400100 | block group 060014001001 | block 060014001001000
    """
    n = C.geoid_nchar[level]
    s = pd.Series(geoid, dtype="object")
    if (s.dropna().str.len() < n).any():
        stop(f"Some GEOIDs are shorter than a {level} GEOID ({n} characters).")
    return s.str[:n]


# -----------------------------------------------------------------------------
# Loading boundaries
# -----------------------------------------------------------------------------
def _std_geo(x):
    """GEOID10 / ALAND10 (2010 blocks in 2011-2019 TIGER) -> GEOID / ALAND; SFBA only."""
    for v in ("GEOID", "ALAND", "AWATER"):
        if v not in x.columns:
            alt = [a for a in (v + "10", v + "20") if a in x.columns]
            if alt:
                x = x.rename(columns={alt[0]: v})
    if "GEOID" not in x.columns:
        stop("Boundary layer has no GEOID column.")
    x = x.copy()
    x["GEOID"] = x["GEOID"].astype(str)
    return x[x["GEOID"].str[:5].isin(C.sfba_fips)].reset_index(drop=True)


def _dissolve_counties(tr):
    """Counties from tracts: tracts nest exactly in counties."""
    tr = _std_geo(tr)
    crs = tr.crs
    t = tr.to_crs(3310)
    t["county"] = t["GEOID"].str[:5]
    t["ALAND"] = pd.to_numeric(t["ALAND"])
    t["AWATER"] = pd.to_numeric(t["AWATER"])
    out = t.dissolve(by="county", aggfunc={"ALAND": "sum", "AWATER": "sum"}).reset_index()
    out = out.rename(columns={"county": "GEOID"})[["GEOID", "ALAND", "AWATER", "geometry"]]
    return out.sort_values("GEOID").to_crs(crs).reset_index(drop=True)


def polygon_parts(geom):
    """Polygon parts of a geometry as one MultiPolygon (None if there are none).

    R: st_collection_extract(, "POLYGON") followed by summarise(do_union = FALSE).
    """
    import shapely
    from shapely.geometry import MultiPolygon
    if geom is None or geom.is_empty:
        return None
    parts = [p for p in shapely.get_parts(geom) if p.geom_type in ("Polygon", "MultiPolygon")]
    polys = []
    for p in parts:
        polys.extend(list(p.geoms) if p.geom_type == "MultiPolygon" else [p])
    polys = [p for p in polys if not p.is_empty]
    return MultiPolygon(polys) if polys else None


def _pygris_layer(level):
    try:
        import pygris
    except ImportError:
        stop("pip install pygris, or set geo_source = \"local\" in config.py.")
    yr = C.tiger_year
    if level == "county":
        return _dissolve_counties(pygris.tracts("CA", county=C.sfba_fips_3, year=yr, cache=True))
    if level == "tract":
        return pygris.tracts("CA", county=C.sfba_fips_3, year=yr, cache=True)
    if level == "block_group":
        return pygris.block_groups("CA", county=C.sfba_fips_3, year=yr, cache=True)
    import geopandas as gpd
    return pd.concat([pygris.blocks("CA", county=c, year=yr, cache=True) for c in C.sfba_fips_3],
                     ignore_index=True).pipe(gpd.GeoDataFrame)


def load_sfba_geo(level, map=False):
    """Boundaries for one level, cached for the session. All TIGER/Line, tiger_year.

    level: "county", "tract", "block_group" or "block"
    map:   False = exact, unclipped polygons (water included) — for assigning
                   persons and any spatial analysis;
           True  = water erased, water-only units dropped — for MAPS.
    """
    import geopandas as gpd
    assert level in ("county", "tract", "block_group", "block")
    key = (level, map, C.geo_source)
    if key not in _cache:
        if C.geo_source == "pygris":
            raw = _std_geo(_pygris_layer(level))
            if map:
                from pygris.utils import erase_water
                raw["ALAND"] = pd.to_numeric(raw["ALAND"])
                if level != "county":
                    raw = raw[raw["ALAND"] > 0]
                raw = erase_water(raw.to_crs(26910), year=C.tiger_year)
                raw["geometry"] = raw.geometry.map(polygon_parts)
                raw = raw[raw.geometry.notna()]
            x = raw
        else:
            f = C.sfba_blocks_file
            if not f.exists():
                stop(f"Boundary file not found: {f}\n  Run prepare_sfba_blocks.py once.")
            layer = {"county": "counties", "tract": "tracts", "block_group": "block_groups",
                     "block": "blocks"}[level] + ("_map" if map else "")
            import pyogrio
            lyrs = [l[0] for l in pyogrio.list_layers(f)]
            if layer not in lyrs:
                stop(f"Layer '{layer}' not in {f} (layers: {', '.join(lyrs)}).\n"
                     f"  Re-run prepare_sfba_blocks.py" + (" with make_map_layers = True" if map else "") + ".")
            x = gpd.read_file(f, layer=layer)
        x = _std_geo(x)
        if (x["GEOID"].str.len() != C.geoid_nchar[level]).any():
            stop(f"Some {level} GEOIDs are not {C.geoid_nchar[level]} characters long.")
        if "water_only" in x.columns:
            x["water_only"] = x["water_only"].astype(bool)
        else:
            x["water_only"] = pd.to_numeric(x["ALAND"]) == 0
        _cache[key] = x
    return _cache[key]


# -----------------------------------------------------------------------------
# Census blocks (~100k polygons)
# -----------------------------------------------------------------------------
def load_sfba_blocks(land_only=False, map=False):
    """water_only = ALAND == 0. Water-only blocks have no residents by definition."""
    b = load_sfba_geo("block", map=map)
    return b[~b["water_only"]].reset_index(drop=True) if land_only else b


def sfba_block_geoids(land_only=False):
    return load_sfba_blocks(land_only)["GEOID"]


# -----------------------------------------------------------------------------
# Census block groups, tracts and counties
# -----------------------------------------------------------------------------
# Persons are assigned to BLOCKS only; their block group / tract / county is
# the leading characters of the block GEOID. These polygons are for maps
# (map = True, the default here) and checks.
def load_sfba_block_groups(map=True):
    return load_sfba_geo("block_group", map=map)


def load_sfba_tracts(map=True):
    return load_sfba_geo("tract", map=map)


def load_sfba_counties(map=True):
    return load_sfba_geo("county", map=map)


def sfba_tract_geoids():
    return sorted(set(geo_parent(sfba_block_geoids(land_only=True), "tract")))


def sfba_bg_geoids():
    return sorted(set(geo_parent(sfba_block_geoids(land_only=True), "block_group")))


def analysis_geo_sf(**kw):
    """Polygons for the active analysis geography (exact TIGER/Line)."""
    if C.analysis_geo == "block":
        return load_sfba_blocks(**kw)
    return load_sfba_geo(C.analysis_geo)


def analysis_geoids():
    return {"tract": sfba_tract_geoids, "block_group": sfba_bg_geoids,
            "block": lambda: list(sfba_block_geoids(land_only=True))}[C.analysis_geo]()


# -----------------------------------------------------------------------------
# Legacy (old scripts only)
# -----------------------------------------------------------------------------
def load_legacy_tracts():
    import geopandas as gpd
    return gpd.read_file(C.legacy_tract_file)


# -----------------------------------------------------------------------------
# California counties: centroids and nearest neighbours
# -----------------------------------------------------------------------------
def load_ca_county_centroids():
    """Centroids of all 58 California counties, California Albers (EPSG 3310, metres).

    County polygons are built by dissolving the TIGER/Line tiger_year California
    tract file by county. The tract file is the one prepare_sfba_blocks.py
    downloads; if it is not there, pygris downloads it. Built once and saved to
    ca_county_centroid_file; read from that file afterwards.
    """
    if "ca_county_centroids" in _cache:
        return _cache["ca_county_centroids"]
    f = C.ca_county_centroid_file
    if f.exists():
        x = read_csv(f, dtype={"geoid": str})
    else:
        import geopandas as gpd
        zip_file = C.sfba_blocks_file.parent / f"tl_{C.tiger_year}_{C.ca_fips}_tract.zip"
        if zip_file.exists():
            with zipfile.ZipFile(zip_file) as z:
                z.extractall(zip_file.parent)
            tr = gpd.read_file(zip_file.with_suffix(".shp"))
        else:
            try:
                import pygris
            except ImportError:
                stop("Run prepare_sfba_blocks.py (downloads the California tract file), "
                     "or pip install pygris.")
            tr = pygris.tracts(C.ca_fips, year=C.tiger_year, cache=True)
        tr = tr.rename(columns={c: "GEOID" for c in ("GEOID10", "GEOID20") if c in tr.columns})
        t = tr.to_crs(3310)
        t["cty"] = t["GEOID"].astype(str).str[:5]
        cty = t[["cty", "geometry"]].dissolve(by="cty").sort_index()
        cen = cty.geometry.centroid
        ids = list(cty.index)
        x = pd.DataFrame({"geoid": ids, "name": [C.ca_county_names.get(i) for i in ids],
                          "x_m": cen.x.values, "y_m": cen.y.values})
        if x["name"].isna().any():
            stop("County FIPS codes not in ca_county_names (config.py): ",
                 ", ".join(x.loc[x["name"].isna(), "geoid"]))
        write_csv(x, f)
        msg("Saved California county centroids: ", f)
    if len(x) != 58:
        warn(f"Expected 58 California counties, found {len(x)}.")
    _cache["ca_county_centroids"] = x
    return x


def ca_county_neighbours():
    """Every ordered pair of different California counties, with centroid
    distance (km) and rank (1 = nearest). Columns: geoid, nb_geoid, dist_km, rank."""
    if "ca_county_neighbours" in _cache:
        return _cache["ca_county_neighbours"]
    x = load_ca_county_centroids()
    xy = x[["x_m", "y_m"]].to_numpy(float)
    d = np.sqrt(((xy[:, None, :] - xy[None, :, :]) ** 2).sum(axis=2)) / 1000
    n = len(x)
    g = x["geoid"].to_numpy()
    out = pd.DataFrame({"geoid": np.tile(g, n),            # row of d
                        "nb_geoid": np.repeat(g, n),       # column of d
                        "dist_km": d.T.reshape(-1)})       # column-major, as as.vector(d)
    out = out[out["geoid"] != out["nb_geoid"]]
    out = out.sort_values(["geoid", "dist_km"], kind="stable").reset_index(drop=True)
    out["rank"] = out.groupby("geoid").cumcount() + 1.0
    _cache["ca_county_neighbours"] = out
    return out
