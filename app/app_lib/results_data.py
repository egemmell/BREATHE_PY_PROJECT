"""
app/app_lib/results_data.py — find and read hia_person outputs
(Python port of app/R/results_data.R)

Layout written by hia_person.py (and hia_person.R):
  <results>/<project>/hia_<analysis_geo>_<YYYYMMDD_HHMMSS>/
    <reference>_vs_<test>/<source>/
      totals.csv, by_geo.csv (analysis geography), by_tract.csv (block-group
      and block runs), by_county.csv, cells_long.csv (not for blocks), ...
A burden analysis is a comparison whose reference is "counterfactual".
<results> is config.RESULTS_DIR (BREATHE_OUTPUT_ROOT/results).
"""

import re
from datetime import datetime

import pandas as pd

import config as C
from app_lib.common import geo_word
from breathe_hia.io import read_csv

_pat = re.compile(r"^hia_(tract|block_group|block)_(\d{8}_\d{6})$")


def results_root():
    return C.RESULTS_DIR


def find_hia_runs():
    """Every hia_* folder under <results>/<project>/, newest first."""
    base = results_root()
    rows = []
    if base.is_dir():
        for p in base.iterdir():
            if not p.is_dir():
                continue
            for h in p.iterdir():
                m = _pat.match(h.name)
                if h.is_dir() and m:
                    rows.append({"path": str(h), "project": p.name, "folder": h.name,
                                 "geo": m.group(1), "ts": m.group(2)})
    d = pd.DataFrame(rows, columns=["path", "project", "folder", "geo", "ts"])
    return d.sort_values("ts", ascending=False).reset_index(drop=True)


def hia_run_label(r, project=True):
    ts = datetime.strptime(r["ts"], "%Y%m%d_%H%M%S")
    lab = f"{geo_word[r['geo']]} · {ts:%Y-%m-%d %H:%M}"
    return f"{r['project']} · {lab}" if project else lab


def list_comparisons(hia_path):
    """Comparison folders "<reference>_vs_<test>"."""
    from pathlib import Path
    rows = []
    for d in sorted(Path(hia_path).iterdir()):
        if d.is_dir() and "_vs_" in d.name:
            ref, test = d.name.split("_vs_", 1)
            rows.append({"path": str(d), "folder": d.name, "reference": ref, "test": test,
                         "analysis": "burden" if ref == "counterfactual" else "impact"})
    return pd.DataFrame(rows, columns=["path", "folder", "reference", "test", "analysis"])


def list_sources(cmp_path):
    from pathlib import Path
    return sorted(p.name for p in Path(cmp_path).iterdir() if p.is_dir())


def result_geos(src_path, analysis_geo):
    """Geographies available for one comparison/source folder: {file stem: level}."""
    from pathlib import Path
    out = {}
    for stem, lvl in (("by_geo", analysis_geo), ("by_tract", "tract"), ("by_county", "county")):
        if (Path(src_path) / f"{stem}.csv").exists() and lvl not in out.values():
            out[stem] = lvl
    return out


# -----------------------------------------------------------------------------
# Reading, cached per file and modification time
# -----------------------------------------------------------------------------
_res_cache = {}
_id_cols = ["geoid", "tract", "county", "county_fips", "county_geoid", "block_group", "rate_geoid", "run_id",
            "pollutant", "exposure", "source", "exp_source", "reference", "test", "analysis", "otcm_nm",
            "label", "geolevl", "rate_source", "age_grp", "run_label", "comparison"]


def read_result_csv(f):
    from pathlib import Path
    f = Path(f)
    key = (str(f), f.stat().st_mtime)
    if key not in _res_cache:
        head = pd.read_csv(f, nrows=0).columns
        d = read_csv(f, dtype={c: str for c in _id_cols if c in head})
        # Older outputs: exposure "basePM25" / "deltaPM25" instead of pollutant "PM25"
        if "pollutant" not in d.columns and "exposure" in d.columns:
            d["pollutant"] = d["exposure"].str.replace(r"^(base|delta)", "", regex=True)
        _res_cache[key] = d
    return _res_cache[key]


def std_geoid(d, level):
    """Standard `geoid` column at `level`, padded to full length."""
    w = {"state": 2, "county": 5, "tract": 11, "block_group": 12, "block": 15}[level]
    cands = ["geoid", level, f"{level}_geoid"] + (["county_fips", "county_geoid"] if level == "county" else [])
    idc = next((c for c in cands if c in d.columns), None)
    if idc is None:
        raise ValueError(f"No GEOID column in the {level} results (columns: {', '.join(list(d.columns)[:15])}, ...)")
    d = d.copy()
    d["geoid"] = d[idc].astype(str).str.zfill(w).where(d[idc].notna(), None)
    return d


def case_noun(otcm):
    return "deaths" if "mortality" in str(otcm).lower() else "cases"


def per_100k(otcm):
    return "per 100,000" if "prevalence" in str(otcm).lower() else "per 100,000 person-years"
