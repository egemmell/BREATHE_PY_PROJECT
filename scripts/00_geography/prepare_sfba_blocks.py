"""
prepare_sfba_blocks.py — run ONCE to build the SFBA census boundary file
(Python port of prepare_sfba_blocks.R)

Downloads TIGER/Line tiger_year (config.py) files from the Census Bureau and
writes one GeoPackage (sfba_blocks_file in config.py) with the layers that
breathe_hia/geo.py reads when geo_source = "local":

  analysis layers (exact, unclipped, water included) — assigning persons
    blocks, block_groups, tracts, counties
  map layers (water erased, water-only units dropped) — maps only
    blocks_map, block_groups_map, tracts_map, counties_map

All are 2010-census geographies: TIGER/Line 2011-2019 use the 2010 tracts and
block groups, and the 2010 blocks (tabblock10). Blocks nest in block groups,
tracts and counties, so a block GEOID's first 12 / 11 / 5 characters are its
block group / tract / county.

Downloads (once, kept next to the GeoPackage; not in git):
  tl_<yr>_06_tabblock10.zip  California blocks (~410 MB)
  tl_<yr>_06_bg.zip          California block groups
  tl_<yr>_06_tract.zip       California tracts (also used by geo.py for the
                             California county centroids)
Counties are built by dissolving tracts by county. Map layers also download
area-water files through pygris (cached).

The GeoPackage is the same as the one written by the R script; either can be
used by either pipeline.

Map layers are slow (erasing water from ~100,000 blocks); set
make_map_layers = False to write the analysis layers only.

Run:  python scripts/00_geography/prepare_sfba_blocks.py
"""

import sys
import zipfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import geopandas as gpd  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

import config as C  # noqa: E402
from breathe_hia.geo import polygon_parts  # noqa: E402
from breathe_hia.io import msg, warn, stop  # noqa: E402

# =============================================================================
# 0. Settings
# =============================================================================

make_map_layers = True   # water-erased *_map layers for maps (needs pygris; slow for blocks)
# Optional: a prep folder from prepare_exposure_population.py, to report persons
# per block group against the usual 600-3,000; None = skip
check_population = None  # e.g. C.PROCESSED_DIR / "port_elec" / "prep_20261204_151458"
bg_target = (600, 3000)

geo_crs = 4269           # NAD83 lon/lat, as TIGER/Line

raw_dir = C.sfba_blocks_file.parent
raw_dir.mkdir(parents=True, exist_ok=True)

if C.sfba_blocks_file.suffix.lower() != ".gpkg":
    stop(f"sfba_blocks_file in config.py must end in .gpkg (currently: {C.sfba_blocks_file})")


def tiger(d, file):
    return f"https://www2.census.gov/geo/tiger/TIGER{C.tiger_year}/{d}/{file}"


urls = {
    "blocks": tiger("TABBLOCK", f"tl_{C.tiger_year}_{C.ca_fips}_tabblock10.zip"),
    "block_groups": tiger("BG", f"tl_{C.tiger_year}_{C.ca_fips}_bg.zip"),
    "tracts": tiger("TRACT", f"tl_{C.tiger_year}_{C.ca_fips}_tract.zip"),
}


def get_shp(url):
    """Download (once) and unzip a Census zip file; returns the path of its .shp"""
    zip_file = raw_dir / url.rsplit("/", 1)[1]
    if not zip_file.exists():
        import requests
        msg("Downloading ", url, " ...")
        with requests.get(url, stream=True, timeout=1800) as r:
            r.raise_for_status()
            tmp = zip_file.with_suffix(".part")
            with open(tmp, "wb") as fh:
                for chunk in r.iter_content(1 << 20):
                    fh.write(chunk)
            tmp.rename(zip_file)
    with zipfile.ZipFile(zip_file) as z:
        z.extractall(raw_dir)
    return zip_file.with_suffix(".shp")


def read_tiger(level):
    """Read a TIGER/Line layer, keep the SFBA, standard columns.
    2010 blocks use GEOID10 / ALAND10 / ...; the other files GEOID / ALAND / ..."""
    x = gpd.read_file(get_shp(urls[level]))
    x = x.rename(columns={c: c[:-2] for c in x.columns if c.endswith("10")})
    x["GEOID"] = x["GEOID"].astype(str)
    x = x[x["GEOID"].str[:5].isin(C.sfba_fips)]
    out = gpd.GeoDataFrame({
        "GEOID": x["GEOID"].values,
        "county_fips": x["GEOID"].str[:5].values,
        "ALAND": pd.to_numeric(x["ALAND"]).astype(float).values,
        "AWATER": pd.to_numeric(x["AWATER"]).astype(float).values,
    }, geometry=x.geometry.values, crs=x.crs)
    out["water_only"] = out["ALAND"] == 0
    return out.to_crs(geo_crs)


# =============================================================================
# 1. Read
# =============================================================================

geo = {lv: read_tiger(lv) for lv in urls}

# Counties: dissolve the SFBA tracts by county (union in California Albers,
# metres, then back to NAD83)
t = geo["tracts"].to_crs(3310)
cty = t.dissolve(by="county_fips", aggfunc={"ALAND": "sum", "AWATER": "sum"}).reset_index()
cty["GEOID"] = cty["county_fips"]
cty["water_only"] = cty["ALAND"] == 0
cty["geometry"] = cty.geometry.map(polygon_parts)     # st_cast("MULTIPOLYGON")
geo["counties"] = (gpd.GeoDataFrame(cty[["GEOID", "county_fips", "ALAND", "AWATER", "water_only", "geometry"]],
                                    geometry="geometry", crs=3310)
                   .sort_values("GEOID").reset_index(drop=True).to_crs(geo_crs))

level_of = {"blocks": "block", "block_groups": "block_group", "tracts": "tract", "counties": "county"}
for lv, g in geo.items():
    n = C.geoid_nchar[level_of[lv]]
    if (g["GEOID"].str.len() != n).any():
        stop(f"{lv}: GEOIDs are not {n} characters long.")
    if g["GEOID"].duplicated().any():
        stop(f"{lv}: duplicated GEOIDs.")
    msg(f"{lv:<13} {len(g):>7,} SFBA units ({int(g['water_only'].sum()):,} water-only)")
if len(geo["counties"]) != len(C.sfba_fips):
    stop(f"Expected {len(C.sfba_fips)} SFBA counties, found {len(geo['counties'])}.")

# =============================================================================
# 2. Checks: blocks nest in block groups and tracts
# =============================================================================

blk = geo["blocks"]
land_blk = blk[~blk["water_only"]].reset_index(drop=True)

# a. Every block's 12- and 11-character prefixes are a block group / tract in the files
for lv in ("block_groups", "tracts"):
    n = C.geoid_nchar[level_of[lv]]
    bad = sorted(set(blk["GEOID"].str[:n]) - set(geo[lv]["GEOID"]))
    if bad:
        stop(f"{len(bad)} {lv} IDs taken from block GEOIDs are not in the {lv} file "
             f"(vintage mismatch?), e.g. {', '.join(bad[:5])}")
msg("Every block nests in a block group and a tract of the same vintage.")

# b. Each land block lies in the block-group polygon of its ID (point inside the block)
pts = gpd.GeoDataFrame({"blk": np.arange(len(land_blk))},
                       geometry=land_blk.geometry.representative_point(), crs=land_blk.crs)
bg = geo["block_groups"][["GEOID", "geometry"]].reset_index(drop=True)
hit = gpd.sjoin(pts, bg, how="left", predicate="intersects")
own = land_blk["GEOID"].str[:12].to_numpy()
hit["own"] = hit["GEOID"].to_numpy() == own[hit["blk"].to_numpy()]
in_own = hit.groupby("blk")["own"].any().reindex(range(len(land_blk)), fill_value=False).to_numpy()
if not in_own.all():
    warn(f"{int((~in_own).sum())} of {len(land_blk):,} land blocks are not inside the block-group "
         f"polygon of their ID. Their persons still go to the block group of their ID: "
         + ", ".join(land_blk.loc[~in_own, "GEOID"].head(5)))
else:
    msg("Every land block lies in the block group of its ID.")

# c. Land block groups and tracts have land blocks
for lv in ("block_groups", "tracts"):
    n = C.geoid_nchar[level_of[lv]]
    g = geo[lv]
    empty = sorted(set(g.loc[~g["water_only"], "GEOID"]) - set(land_blk["GEOID"].str[:n]))
    if empty:
        warn(f"{len(empty)} land {lv} have no land blocks: {', '.join(empty[:5])}")

n_blk = land_blk["GEOID"].str[:12].value_counts()
msg(f"Land blocks per block group: median {int(np.median(n_blk))} (range {n_blk.min()}-{n_blk.max()}).")

# d. Optional: persons per block group from a prep folder (population.parquet,
#    geoid at block level)
if check_population is not None:
    pp = pd.read_parquet(Path(check_population) / "population.parquet", columns=["geoid"])
    if (pp["geoid"].astype(str).str.len() != C.geoid_nchar["block"]).any():
        stop(f"{check_population}: population geoids are not block GEOIDs (prep_geo must be \"block\").")
    bgp = pp["geoid"].astype(str).str[:12].value_counts()
    qs = [0, 0.05, 0.25, 0.5, 0.75, 0.95, 1]
    q = np.quantile(bgp.to_numpy(), qs)
    msg(f"Persons per block group ({len(bgp):,} with residents): "
        + " | ".join(f"{int(p * 100)}% {round(v):,}" for p, v in zip(qs, q)))
    lo, hi = bg_target
    msg(f"Below {lo:,}: {100 * (bgp < lo).mean():.1f}%; {lo:,}-{hi:,}: "
        f"{100 * ((bgp >= lo) & (bgp <= hi)).mean():.1f}%; above {hi:,}: {100 * (bgp > hi).mean():.1f}%.")

# =============================================================================
# 3. Write analysis layers
# =============================================================================
# A GeoPackage keeps full field names, large ALAND/AWATER values, a TRUE/FALSE
# water_only column and several layers in one file; a shapefile does none of these.


def write_layer(g, layer):
    g.to_file(C.sfba_blocks_file, layer=layer, driver="GPKG", engine="pyogrio",
              layer_options={"OVERWRITE": "YES"})


for lv, g in geo.items():
    write_layer(g, lv)

# =============================================================================
# 4. Map layers: water erased, water-only units dropped (counties kept whole)
# =============================================================================


def make_map(x, drop_water_only=True):
    from pygris.utils import erase_water
    if drop_water_only:
        x = x[~x["water_only"]]
    # Erase in a projected CRS (UTM 10N, metres), as geo.py does, then back to NAD83
    y = erase_water(x.to_crs(26910), year=C.tiger_year)
    # Erasing water can leave line or point slivers. Keep the polygon parts and
    # rebuild one MULTIPOLYGON per unit.
    y = y.copy()
    y["geometry"] = y.geometry.map(polygon_parts)
    y = y[y.geometry.notna()]
    y = y.dissolve(by=["GEOID", "county_fips", "ALAND", "AWATER", "water_only"], as_index=False) \
        if y["GEOID"].duplicated().any() else y
    y["geometry"] = y.geometry.map(polygon_parts)
    return gpd.GeoDataFrame(y[["GEOID", "county_fips", "ALAND", "AWATER", "water_only", "geometry"]],
                            geometry="geometry", crs=26910).to_crs(geo_crs)


if make_map_layers:
    try:
        import pygris  # noqa: F401
    except ImportError:
        stop("pip install pygris for the map layers, or set make_map_layers = False.")
    for lv, g in geo.items():
        msg(f"Map layer {lv}_map (erasing water{'; slow' if lv == 'blocks' else ''})...")
        m = make_map(g, drop_water_only=lv != "counties")
        n_lost = int((~g["water_only"]).sum()) - len(m)
        if lv != "counties" and n_lost > 0:
            msg(f"  {n_lost:,} land {lv} have no area left after erasing water (map layer only).")
        write_layer(m, f"{lv}_map")

import pyogrio  # noqa: E402
msg(f"Written: {C.sfba_blocks_file} (layers: "
    + ", ".join(l[0] for l in pyogrio.list_layers(C.sfba_blocks_file)) + ")")
