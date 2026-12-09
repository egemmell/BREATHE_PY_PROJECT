"""
app/app_lib/common.py — shared app data: baseline outcomes, map shapes, display helpers
(Python port of app/R/setup.R)

Settings come from config.py (paths, labels, outcome_min_age); boundaries from
breathe_hia/geo.py, so the app uses the same files as the pipeline.
"""

import re
from datetime import datetime

import geopandas as gpd
import numpy as np
import pandas as pd
import shapely

import config as C
from breathe_hia import geo as G
from breathe_hia.io import read_csv

# -----------------------------------------------------------------------------
# Map geometry
# -----------------------------------------------------------------------------
# GeoStore.get(level), level one of "state", "county", "tract", "block_group",
# "block": polygons in WGS84 for leaflet, loaded on first use and kept for the
# app's lifetime (shared by all sessions). "state" is the SFBA counties
# dissolved into one outline: a state rate applies to everyone in the study area.
#
# County, tract and block-group shapes are the EXACT TIGER/Line polygons
# (map = False) clipped to a land outline: the water-erased counties_map layer
# with channels narrower than 2 x close_m filled in (buffer out, then back in).
# The bay and harbours stay cut out, but creeks along unit boundaries leave no
# gaps between neighbours. Blocks use the blocks_map layer as is.
#
# Built shapes are cached in <processed>/app_cache/ (not in git) and rebuilt
# when the boundary GeoPackage changes. Coordinates are rounded to 1e-5
# degrees (~1 m) for the browser; shared edges stay shared.

geo_word = {"state": "state", "county": "county", "tract": "census tract",
            "block_group": "census block group", "block": "census block"}


def _clean(x):
    """One MULTIPOLYGON per GEOID: polygon parts only, pieces rejoined (EPSG 3310)."""
    x = x.to_crs(3310)
    x = x.set_geometry(shapely.make_valid(x.geometry.values))
    x["geometry"] = x.geometry.map(G.polygon_parts)
    x = x[x.geometry.notna()]
    if x["geoid"].duplicated().any():
        x = x.dissolve(by=["geoid", "place"], as_index=False)
        x["geometry"] = x.geometry.map(G.polygon_parts)
    return gpd.GeoDataFrame(x, geometry="geometry", crs=3310).reset_index(drop=True)


def _round(gs, nd=5):
    """Round coordinates (smaller GeoJSON for the browser); shared vertices stay shared."""
    return gpd.GeoSeries(shapely.transform(gs.values, lambda c: np.round(c, nd)), crs=gs.crs, index=gs.index)


class GeoStore:
    def __init__(self, close_m=100, notify=None):
        self.close_m = close_m
        self.cache = {}
        self.cache_dir = C.PROCESSED_DIR / "app_cache"
        self.notify = notify or (lambda msg, **kw: print(msg, flush=True))

    def _stamp(self):
        f = C.sfba_blocks_file
        if C.geo_source == "local" and f.exists():
            return datetime.fromtimestamp(f.stat().st_mtime).strftime("%Y%m%d%H%M%S")
        return "pygris"

    def _disk_cached(self, name, build):
        f = self.cache_dir / f"{name}_{self._stamp()}.parquet"
        if f.exists():
            return gpd.read_parquet(f)
        x = build()
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        for old in self.cache_dir.glob(f"{name}_*.parquet"):
            old.unlink()
        x.to_parquet(f)
        return x

    def _land_mask(self):
        if "mask" not in self.cache:
            def build():
                m = G.load_sfba_geo("county", map=True).to_crs(3310)
                u = shapely.union_all(shapely.make_valid(m.geometry.values))
                u = shapely.make_valid(u.buffer(self.close_m).buffer(-self.close_m))
                return gpd.GeoDataFrame({"id": [1]}, geometry=[u], crs=3310)
            self.cache["mask"] = self._disk_cached(f"land_mask_close{self.close_m}m", build).geometry.iloc[0]
        return self.cache["mask"]

    def _load_level(self, level):
        if level == "state":
            cty = self.get("county").to_crs(3310)
            u = G.polygon_parts(shapely.union_all(cty.geometry.values))
            x = gpd.GeoDataFrame({"geoid": [C.ca_fips], "place": ["California (state rate, SFBA shown)"]},
                                 geometry=[u], crs=3310)
            return x.to_crs(4326)
        if level == "block":
            raw = G.load_sfba_geo("block", map=True)
            raw = raw[~raw["water_only"]]
            x = gpd.GeoDataFrame({"geoid": raw["GEOID"].astype(str).values}, geometry=raw.geometry.values,
                                 crs=raw.crs)
            x["place"] = x["geoid"].str[:5].map(C.sfba_lookup)
            x = _clean(x).to_crs(4326)
            x["geometry"] = _round(x.geometry)
            return x

        def build():
            self.notify(f"Building {geo_word[level]} map shapes (first time only)...", duration=6)
            raw = G.load_sfba_geo(level, map=False)              # exact, water included
            raw = raw[~raw["water_only"]]
            x = gpd.GeoDataFrame({"geoid": raw["GEOID"].astype(str).values}, geometry=raw.geometry.values,
                                 crs=raw.crs).to_crs(3310)
            x = x.set_geometry(shapely.make_valid(x.geometry.values))
            x["place"] = x["geoid"].str[:5].map(C.sfba_lookup)
            x["geometry"] = shapely.intersection(x.geometry.values, self._land_mask())
            x = _clean(x).to_crs(4326)
            x["geometry"] = _round(x.geometry)
            return x
        return self._disk_cached(f"{level}_land_close{self.close_m}m", build)

    def get(self, level):
        assert level in ("state", "county", "tract", "block_group", "block")
        if level not in self.cache:
            if level == "block":
                self.notify("Loading census blocks (~100,000 polygons); this takes a while.",
                            duration=8, type="warning")
            self.cache[level] = self._load_level(level)
        return self.cache[level]


# -----------------------------------------------------------------------------
# Baseline outcomes (combine_baseline_outcomes.py output)
# -----------------------------------------------------------------------------
def unit_for(mx_name):
    return {"prevalence": "%",
            "deaths per person-year": "deaths per 100,000 person-years",
            "cases per person-year": "cases per 100,000 person-years"}.get(mx_name, mx_name)


def unit_scale(mx_name):
    return 100 if mx_name == "prevalence" else 1e5


def load_baseline():
    f = C.baseline_outcomes_file
    if not f.exists():
        raise SystemExit(f"Baseline outcomes not found: {f}\n"
                         "  Run scripts/02_baseline_outcomes/combine_baseline_outcomes.py first.")
    d = read_csv(f, dtype={c: str for c in ("geoid", "geolevl", "year", "age_grp", "sex_grp", "race_grp",
                                            "otcm_nm", "source", "mx_name", "lctn_nm", "impute_src",
                                            "imputed_from")})
    for c in ("mx", "mx_lower", "mx_upper"):
        d[c] = pd.to_numeric(d[c]).astype(float)
    d["q_flag"] = pd.to_numeric(d["q_flag"]).astype("Int64")
    d["dataset"] = d["source"] + " · " + d["geolevl"] + " · " + d["year"]   # one layer per source x geography x year
    d["unit"] = d["mx_name"].map(unit_for)
    return d


# -----------------------------------------------------------------------------
# Display helpers
# -----------------------------------------------------------------------------
q_flag_labels = {0: "Reliable", 1: "Imputed", 2: "Unstable", 3: "No estimate"}


def q_flag_label(q):
    return "—" if q is None or pd.isna(q) else q_flag_labels.get(int(q), str(q))


def sort_ages(x):
    """Age bands in numeric order ("<1 year", "1 to 4", ..., "85 plus")."""
    def key(a):
        if a is None or (isinstance(a, float) and np.isnan(a)):
            return (np.inf, "")
        if str(a).lstrip().startswith("<"):
            return (-1, str(a))
        m = re.search(r"\d+", str(a))
        return (float(m.group(0)) if m else np.inf, str(a))
    return sorted(pd.unique(pd.Series(list(x))), key=key)


def age_band_hi(a):
    """Highest age in a band: "15 to 24" -> 24, "<1 year" -> 0, "85 plus" -> inf; NaN if none."""
    nums = re.findall(r"[0-9]+", str(a))
    hi = max(float(n) for n in nums) if nums else np.nan
    if re.search(r"plus|\+|and over|older", str(a), re.I):
        hi = np.inf
    if str(a).lstrip().startswith("<"):
        hi -= 1
    return hi


def min_age_for(otcm):
    """Minimum age the HIA uses for an outcome (config.outcome_min_age); 0 if none."""
    return getattr(C, "outcome_min_age", {}).get(otcm, 0)


def _signif(x, digits):
    if x == 0 or not np.isfinite(x):
        return x
    return float(f"{x:.{digits}g}")


def fmt_num(x, digits=3):
    """formatC(signif(x, digits), format = "fg", big.mark = ",")"""
    if x is None or pd.isna(x):
        return "—"
    v = _signif(float(x), digits)
    if not np.isfinite(v):
        return str(v)
    s = np.format_float_positional(v, trim="-")
    neg = s.startswith("-")
    s = s.lstrip("-")
    ip, _, fp = s.partition(".")
    ip = f"{int(ip):,}"
    return ("-" if neg else "") + ip + ("." + fp if fp else "")


def fmt_signed(x, digits=3):
    if x is None or pd.isna(x):
        return "—"
    return ("+" if x > 0 else "") + fmt_num(x, digits)


def ordinal(p):
    p = float(f"{p:.4g}")
    if p != round(p):
        return f"{p:g}th"
    p = int(p)
    suf = "th" if p % 100 in (11, 12, 13) else {1: "st", 2: "nd", 3: "rd"}.get(p % 10, "th")
    return f"{p}{suf}"
