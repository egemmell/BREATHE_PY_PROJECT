"""
compare_hia_runs.py — compare two sets of HIA results (sensitivity analysis)
(Python port of compare_hia_runs.R)

A is the reference, B the alternative (e.g. a different imputation method,
minimum age, q_flags, prep or relative risks). Each side is a hia_person
output folder: results/<project>/hia_<geo>_<timestamp>/
Everything both sides have in common is compared: comparisons (burden
"counterfactual_vs_<scenario>" and scenario "<reference>_vs_<test>"),
exposure sources, outcome runs (matched by run_id) and pollutants, at one
geography (compare_geo).

What it reports:
  - what differs in the methods: each run's settings (outcome, rate source,
    rate geography, strata, q_flags, RR key, counterfactual, min_age, n_sim)
    and hia_config.json (prep folder, analysis geography, seed, minimum ages,
    relative risks)
  - study-area totals: medians and 95% UIs, % difference (B - A, relative
    to |A|: for a scenario comparison with A = -1.0 and B = -1.2, -20%
    means B shows a 20% larger decrease), UI overlap, analysed population
  - by area: analysed population, attributable cases and rates. Areas are
    compared on POINT estimates (y_central_pt: central RR and rates), which
    add up across areas and have no Monte Carlo noise

The method settings come from hia_config.json, which hia_person.py writes.
Folders written by hia_person.R have hia_config.rds instead; for those the
hia_config comparison is skipped (the run settings and results are still
compared). Use compare_hia_runs.R to compare R folders in full.

Outputs: <results>/<project>/sensitivity/<A>_vs_<B>_<timestamp>/
  settings_compare.csv   run settings, A and B, with a `differs` flag
  config_compare.csv     hia_config.json settings
  rr_compare.csv         relative risks that differ
  totals_compare.csv     one row per comparison x source x run x pollutant
  geo_compare.csv        one row per ... x area
  summary_by_run.csv     area-level agreement per comparison x source x run x pollutant
  totals_<comparison>_<pollutant>.png   A vs B totals with 95% UIs
  rates_<comparison>_<pollutant>.png    area rates per 100,000, A vs B

Run from the repo root:  python scripts/tools/compare_hia_runs.py
"""

import json
import math
import re
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

import config as C  # noqa: E402
from breathe_hia.io import msg, warn, stop, write_csv  # noqa: E402

# =============================================================================
# A. Settings
# =============================================================================

project = "port_elec"       # specify correct project for sensitivity

# A = reference, B = alternative. run = the hia_<geo>_<timestamp> folder name
# in results/<project>/, or None for the newest (B) / second newest (A) one.
run_a = {
    "label": "Old scripts",
    "run": "hia_tract_20261207_103531",
}
run_b = {
    "label": "settings_moved_to_configs",  # provide a descriptive name or geo + timestamp
    "run": None,                           # None defaults to newest results in folder
}

compare_geo = "tract"   # "tract", "county", or the runs' analysis geography ("block_group", "block")

# What to compare: None = everything present in both
comparisons_to_compare = None   # folder names, e.g. ["counterfactual_vs_baseline", "baseline_vs_BF-1EP"]
sources_to_compare = None       # e.g. ["PortRelated", "NonPort", "Passenger"]
runs_to_compare = None          # e.g. ["run_01", "run_02"]
pollutants = None               # e.g. ["PM25", "NO2", "BC"]

# An area is flagged when its attributable cases differ by more than
# flag_pct %, counting only areas with at least flag_min_y cases in A (tiny
# numbers give large % differences)
flag_pct = 10
flag_min_y = 0.01

try:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    make_plots = True
except ImportError:
    make_plots = False

cfg = C.load_project(project)
results_dir = Path(cfg["paths"]["results"])

# =============================================================================
# B. Reading helpers
# =============================================================================

geo_width = {"state": 2, "county": 5, "tract": 11, "block_group": 12, "block": 15}
if compare_geo not in geo_width:
    stop(f"compare_geo must be one of {', '.join(geo_width)}, not {compare_geo}")
w_geo = geo_width[compare_geo]

HIA_DIR = re.compile(r"^hia_(tract|block_group|block)_(\d{8}_\d{6})$")

# IDs and names stay text so GEOIDs keep their leading zeros
ID_COLS = ["geoid", "tract", "county", "rate_geoid", "run_id", "pollutant", "exposure",
           "source", "rate_source", "otcm_nm", "geolevl", "reference", "test", "analysis",
           "comparison", "scenario", "q_flags", "strata_used", "rr_key", "analysis_geo"]


def read_output(f):
    if not f.exists():
        stop(f"Not found: {f}")
    return pd.read_csv(f, dtype={c: str for c in ID_COLS}, low_memory=False)


def to_compare_geo(d, side):
    """Areas finer than compare_geo: sum the additive columns (P, point
    estimates) to compare_geo by GEOID prefix. Medians and UIs don't add up,
    so they are dropped; the rate is then the point-estimate rate."""
    d = d.copy()
    d["geoid"] = d["geoid"].astype(str)
    n = d["geoid"].str.len()
    if (n == w_geo).all():
        return d
    if (n < w_geo).any():
        stop(f"{side}: results are coarser than {compare_geo}; choose a coarser compare_geo.")
    msg(f"  {side}: summing {n.iloc[0]}-character areas to {compare_geo} (point estimates and P only)")
    d["geoid"] = d["geoid"].str[:w_geo]
    by = [c for c in ["comparison", "exp_source", "run_id", "pollutant", "otcm_nm", "geoid"] if c in d.columns]
    out = d.groupby(by, sort=True, dropna=False)[["P", "y_central_pt"]].sum(min_count=0).reset_index()
    with np.errstate(divide="ignore", invalid="ignore"):
        out["rate_per_100k"] = 1e5 * out["y_central_pt"] / out["P"]
    return out


def hia_folders():
    dirs = [p for p in results_dir.iterdir() if p.is_dir() and HIA_DIR.match(p.name)] \
        if results_dir.is_dir() else []
    if not dirs:
        stop(f"No hia_* folders in {results_dir}")
    return sorted(dirs, key=lambda p: HIA_DIR.match(p.name).group(2), reverse=True)


def read_hia(spec, side):
    if spec.get("run") is None:
        f = hia_folders()
        k = 1 if side == "B" else 2
        if len(f) < k:
            stop(f"{side}: no hia_* folder to use; set its run.")
        d = f[k - 1]
    else:
        if not HIA_DIR.match(spec["run"]):
            stop(f"{side}: run should look like hia_tract_20261204_154500, not {spec['run']}")
        d = results_dir / spec["run"]
    if not d.is_dir():
        stop(f"{side}: folder not found: {d}")
    ageo = HIA_DIR.match(d.name).group(1)
    msg(f"{side} ({spec['label']}): {d}")

    comps = sorted(p.name for p in d.iterdir() if p.is_dir() and "_vs_" in p.name)

    # File for compare_geo: by_geo at the analysis geography, by_tract /
    # by_county otherwise; else by_geo summed to compare_geo
    stem = "by_geo" if compare_geo == ageo else {"tract": "by_tract", "county": "by_county"}.get(compare_geo)
    if stem is None:
        stop(f"{side}: no {compare_geo} results in a {ageo} run.")

    def read_part(part):
        parts = []
        for cmp in comps:
            for src in sorted(p.name for p in (d / cmp).iterdir() if p.is_dir()):
                f = d / cmp / src / f"{part}.csv"
                if part != "totals" and not f.exists():
                    f = d / cmp / src / "by_geo.csv"
                if not f.exists():
                    continue
                x = read_output(f).drop(columns=["comparison", "source"], errors="ignore")  # taken from the folders
                x.insert(0, "exp_source", src)
                x.insert(0, "comparison", cmp)
                parts.append(x)
        return pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()

    geo_d = read_part(stem)
    if geo_d.empty:
        stop(f"{side}: no {stem} / by_geo files in {d}")
    if "geoid" not in geo_d.columns:
        ids = [c for c in [compare_geo, "tract", "county"] if c in geo_d.columns]
        if not ids:
            stop(f"{side}: no GEOID column in the {stem} files.")
        geo_d["geoid"] = geo_d[ids[0]]
    tot = read_part("totals")
    if tot.empty:
        stop(f"{side}: no totals files in {d}")

    config = None
    if (d / "hia_config.json").exists():
        with open(d / "hia_config.json", encoding="utf-8") as fh:
            config = json.load(fh)
    elif (d / "hia_config.rds").exists():
        msg(f"  {side}: hia_config.rds (an R run) can't be read here; hia_config not compared.")

    return {"label": spec["label"], "where": d, "analysis_geo": ageo,
            "geo": to_compare_geo(geo_d, side), "tot": tot, "config": config}


A = read_hia(run_a, "A")
B = read_hia(run_b, "B")
if A["where"].resolve() == B["where"].resolve():
    stop(f"A and B are the same folder: {A['where']}")


def slug(x):
    return re.sub(r"[^A-Za-z0-9]+", "-", x)


out_dir = results_dir / "sensitivity" / \
    f"{slug(A['label'])}_vs_{slug(B['label'])}_{datetime.now().strftime('%Y%m%d_%H%M%S')}"

# =============================================================================
# C. What both sides have
# =============================================================================


def common(x, want, what):
    a = list(pd.unique(A["tot"][x].dropna()))
    b = list(pd.unique(B["tot"][x].dropna()))
    only_a = [v for v in a if v not in b]
    only_b = [v for v in b if v not in a]
    if only_a:
        msg(f"Not compared ({what} only in A): {', '.join(map(str, only_a))}")
    if only_b:
        msg(f"Not compared ({what} only in B): {', '.join(map(str, only_b))}")
    out = [v for v in a if v in b]
    if want is not None:
        out = [v for v in out if v in want]
    if not out:
        stop(f"No {what} in common between A and B.")
    return out


comps_c = common("comparison", comparisons_to_compare, "comparisons")
srcs_c = common("exp_source", sources_to_compare, "sources")
runs_c = common("run_id", runs_to_compare, "runs")
pols_c = common("pollutant", pollutants, "pollutants")


def keep(d):
    return d[d["comparison"].isin(comps_c) & d["exp_source"].isin(srcs_c)
             & d["run_id"].isin(runs_c) & d["pollutant"].isin(pols_c)].reset_index(drop=True)


for side in (A, B):
    side["tot"] = keep(side["tot"])
    side["geo"] = keep(side["geo"])

keys = ["comparison", "exp_source", "run_id", "pollutant"]

# =============================================================================
# D. What differs in the methods
# =============================================================================


def as_text(x):
    """Setting value as text; NA stays missing; 15.0 -> "15" """
    if x is None or (not isinstance(x, (list, dict)) and pd.isna(x)):
        return None
    if isinstance(x, (float, np.floating)) and float(x).is_integer():
        return str(int(x))
    return str(x)


# Run settings, from the totals (one row per run)
setting_cols = ["otcm_nm", "rate_source", "geolevl", "strata_used", "q_flags", "rr_key",
                "counterfactual", "min_age", "n_sim", "analysis_geo"]


def run_settings(side):
    d = side["tot"].copy()
    for v in setting_cols:
        if v not in d.columns:
            d[v] = None
    d = d[["run_id", "pollutant"] + setting_cols].drop_duplicates(["run_id", "pollutant"])
    for v in setting_cols:
        d[v] = d[v].map(as_text)
    return d


sw = run_settings(A).merge(run_settings(B), on=["run_id", "pollutant"], how="outer", suffixes=("_a", "_b"))
settings_compare = pd.concat(
    [pd.DataFrame({"run_id": sw["run_id"], "pollutant": sw["pollutant"], "setting": v,
                   "a": sw[f"{v}_a"], "b": sw[f"{v}_b"]}) for v in setting_cols],
    ignore_index=True)
na_a, na_b = settings_compare["a"].isna(), settings_compare["b"].isna()
settings_compare["differs"] = ~na_a & ~na_b & (settings_compare["a"] != settings_compare["b"])  # both recorded, different
settings_compare["one_side"] = na_a != na_b                                                       # recorded on one side only
settings_compare = settings_compare[~(na_a & na_b)] \
    .sort_values(["run_id", "pollutant", "setting"], kind="stable").reset_index(drop=True)

# hia_config.json
config_compare = None
rr_compare = None
if A["config"] is not None and B["config"] is not None:

    def show(x):
        if x is None:
            return None
        if isinstance(x, dict):
            return ", ".join(f"{k} = {as_text(x[k])}" for k in sorted(x))
        if isinstance(x, (list, tuple)):
            return ", ".join(str(as_text(v)) for v in x)
        return as_text(x)

    items = ["prep_dir", "analysis_geo", "n_sim", "seed", "outcome_min_age", "rr_keys", "counterfactuals"]
    config_compare = pd.DataFrame({"setting": items,
                                   "a": [show(A["config"].get(i)) for i in items],
                                   "b": [show(B["config"].get(i)) for i in items]})
    na_a, na_b = config_compare["a"].isna(), config_compare["b"].isna()
    config_compare["differs"] = (na_a != na_b) | (~na_a & ~na_b & (config_compare["a"] != config_compare["b"]))

    if A["config"].get("rr_table") and B["config"].get("rr_table"):
        rra = pd.DataFrame(A["config"]["rr_table"])
        rrb = pd.DataFrame(B["config"]["rr_table"])
        rk = [c for c in ["exposure", "otcm_nm"] if c in rra.columns and c in rrb.columns]
        rv = [c for c in ["rr_central", "rr_lower", "rr_upper", "increment"] if c in rra.columns and c in rrb.columns]
        rr_compare = rra[rk + rv].merge(rrb[rk + rv], on=rk, how="outer", suffixes=("_a", "_b"))
        same = np.ones(len(rr_compare), dtype=bool)
        for v in rv:
            x = pd.to_numeric(rr_compare[f"{v}_a"], errors="coerce").to_numpy(float)
            y = pd.to_numeric(rr_compare[f"{v}_b"], errors="coerce").to_numpy(float)
            with np.errstate(invalid="ignore"):
                same &= (np.isnan(x) & np.isnan(y)) | (~np.isnan(x) & ~np.isnan(y) & (np.abs(x - y) < 1e-12))
        rr_compare = rr_compare[~same].reset_index(drop=True)

# =============================================================================
# E. Totals
# =============================================================================


def nullable_bool(values, missing):
    out = pd.Series(values, dtype="boolean")
    out[np.asarray(missing)] = pd.NA
    return out


tot_vals = ["P", "y_central_pt", "y_central", "y_lower", "y_upper", "pct_of_cases",
            "pct_change_attrib", "pct_change_attrib_lower", "pct_change_attrib_upper"]
tot_needed = ["otcm_nm", "P", "y_central_pt", "y_central", "y_lower", "y_upper"]


def tot_side(side, sfx):
    d = side["tot"].copy()
    for c in tot_needed:
        if c not in d.columns:
            d[c] = np.nan
    cols = keys + [c for c in ["otcm_nm"] + tot_vals if c in d.columns]
    d = d[cols].drop_duplicates(keys)
    return d.rename(columns={c: c + sfx for c in cols if c not in keys})


tc = tot_side(A, "_a").merge(tot_side(B, "_b"), on=keys, how="outer")
with np.errstate(divide="ignore", invalid="ignore"):
    tc["otcm_nm"] = tc["otcm_nm_b"].combine_first(tc["otcm_nm_a"])
    tc["diff"] = tc["y_central_b"] - tc["y_central_a"]
    tc["pct_diff"] = 100 * tc["diff"] / tc["y_central_a"].abs()
    tc["pt_pct_diff"] = 100 * (tc["y_central_pt_b"] - tc["y_central_pt_a"]) / tc["y_central_pt_a"].abs()
    tc["P_pct_diff"] = 100 * (tc["P_b"] - tc["P_a"]) / tc["P_a"]
lo_a = np.fmin(tc["y_lower_a"], tc["y_upper_a"]); hi_a = np.fmax(tc["y_lower_a"], tc["y_upper_a"])
lo_b = np.fmin(tc["y_lower_b"], tc["y_upper_b"]); hi_b = np.fmax(tc["y_lower_b"], tc["y_upper_b"])
ui_missing = tc[["y_lower_a", "y_upper_a", "y_lower_b", "y_upper_b"]].isna().any(axis=1)
tc["ui_overlap"] = nullable_bool((lo_b <= hi_a) & (lo_a <= hi_b), ui_missing)
tc["b_in_a_ui"] = nullable_bool((tc["y_central_b"] >= lo_a) & (tc["y_central_b"] <= hi_a),
                                ui_missing | tc["y_central_b"].isna())

order = keys + ["otcm_nm"]
for pre in ("P_", "y_central_", "y_lower_", "y_upper_"):
    order += [c for c in tc.columns if c.startswith(pre)]
order += ["diff", "pct_diff", "pt_pct_diff", "P_pct_diff", "ui_overlap", "b_in_a_ui"]
order = list(dict.fromkeys(order))
order += [c for c in tc.columns if c not in order and c not in ("otcm_nm_a", "otcm_nm_b")]
totals_compare = tc[order].sort_values(["comparison", "pollutant", "run_id", "exp_source"], kind="stable") \
    .reset_index(drop=True)

# =============================================================================
# F. Areas
# =============================================================================

geo_vals = ["P", "delta_x_mean", "y_central_pt", "y_central", "y_lower", "y_upper", "rate_per_100k"]


def geo_side(side, sfx):
    d = side["geo"].copy()
    for c in ("P", "y_central_pt"):
        if c not in d.columns:
            d[c] = np.nan
    cols = keys + ["geoid"] + [c for c in geo_vals if c in d.columns]
    d = d[cols]
    return d.rename(columns={c: c + sfx for c in cols if c not in keys + ["geoid"]})


gc_ = geo_side(A, "_a").merge(geo_side(B, "_b"), on=keys + ["geoid"], how="outer")
with np.errstate(divide="ignore", invalid="ignore"):
    gc_["in_a"] = gc_["P_a"].notna()
    gc_["in_b"] = gc_["P_b"].notna()
    gc_["P_diff"] = gc_["P_b"] - gc_["P_a"]
    gc_["y_pt_diff"] = gc_["y_central_pt_b"] - gc_["y_central_pt_a"]
    gc_["y_pt_pct"] = 100 * gc_["y_pt_diff"] / gc_["y_central_pt_a"].abs()
    # Point-estimate rates (y_central_pt / P): same basis on both sides, no MC noise
    gc_["rate_pt_a"] = 1e5 * gc_["y_central_pt_a"] / gc_["P_a"]
    gc_["rate_pt_b"] = 1e5 * gc_["y_central_pt_b"] / gc_["P_b"]
    gc_["rate_pt_diff"] = gc_["rate_pt_b"] - gc_["rate_pt_a"]
gc_["flagged"] = (gc_["in_a"] & gc_["in_b"] & (gc_["y_central_pt_a"].abs() >= flag_min_y)
                  & (gc_["y_pt_pct"].abs() > flag_pct))
geo_compare = gc_.sort_values(["comparison", "pollutant", "run_id", "exp_source", "geoid"], kind="stable") \
    .reset_index(drop=True)


def corr(x, y, method):
    d = pd.DataFrame({"x": x, "y": y}).replace([np.inf, -np.inf], np.nan).dropna()
    if len(d) < 2 or d["x"].nunique() < 2 or d["y"].nunique() < 2:
        return np.nan
    return d["x"].corr(d["y"], method=method)


def summarise_run(g):
    both = g["in_a"] & g["in_b"]
    big = both & (g["y_central_pt_a"].abs() >= flag_min_y)
    with np.errstate(divide="ignore", invalid="ignore"):
        ratio = (g["y_central_pt_b"] / g["y_central_pt_a"])[big]
    return pd.Series({
        "n_areas_both": int(both.sum()),
        "n_only_a": int((g["in_a"] & ~g["in_b"]).sum()),
        "n_only_b": int((~g["in_a"] & g["in_b"]).sum()),
        "n_P_differs": int((both & (g["P_diff"].abs() > 0.5)).sum()),
        "r_rate": corr(g["rate_pt_a"], g["rate_pt_b"], "pearson"),
        "rho_rate": corr(g["rate_pt_a"], g["rate_pt_b"], "spearman"),
        "median_ratio_y_pt": ratio.median() if ratio.notna().any() else np.nan,
        "median_abs_pct": g["y_pt_pct"].abs()[big].median() if big.any() else np.nan,
        "n_flagged": int(g["flagged"].sum()),
    })


summary_by_run = pd.DataFrame(
    [{**dict(zip(keys, k)), **summarise_run(g)} for k, g in geo_compare.groupby(keys, sort=True)],
    columns=keys + ["n_areas_both", "n_only_a", "n_only_b", "n_P_differs", "r_rate", "rho_rate",
                    "median_ratio_y_pt", "median_abs_pct", "n_flagged"])
for c in ("n_areas_both", "n_only_a", "n_only_b", "n_P_differs", "n_flagged"):
    if c in summary_by_run.columns:
        summary_by_run[c] = summary_by_run[c].astype(int)
summary_by_run = summary_by_run.merge(
    totals_compare[keys + ["otcm_nm", "pct_diff", "P_pct_diff"]].rename(columns={"pct_diff": "pct_diff_total"}),
    on=keys, how="left")
cols = list(summary_by_run.columns)
cols.remove("otcm_nm")
cols.insert(cols.index("run_id") + 1, "otcm_nm")
summary_by_run = summary_by_run[cols]

# =============================================================================
# G. Write and report
# =============================================================================

out_dir.mkdir(parents=True, exist_ok=True)
(out_dir / "runs_compared.txt").write_text(
    f"A: {A['label']} - {A['where']}\nB: {B['label']} - {B['where']}\ncompare_geo: {compare_geo}\n",
    encoding="utf-8")
write_csv(settings_compare, out_dir / "settings_compare.csv")
if config_compare is not None:
    write_csv(config_compare, out_dir / "config_compare.csv")
if rr_compare is not None:
    write_csv(rr_compare, out_dir / "rr_compare.csv")
write_csv(totals_compare, out_dir / "totals_compare.csv")
write_csv(geo_compare, out_dir / "geo_compare.csv")
write_csv(summary_by_run, out_dir / "summary_by_run.csv")


def show_df(df):
    with pd.option_context("display.width", 250, "display.max_columns", 50, "display.max_rows", 10_000,
                           "display.max_colwidth", 80):
        print(df.to_string(index=False), flush=True)


msg("\n== Method differences: run settings (A vs B) ==")
d_set = settings_compare[settings_compare["differs"]]
if len(d_set) == 0:
    msg("None.")
else:
    show_df(d_set[["run_id", "setting", "a", "b"]].drop_duplicates())
one = list(pd.unique(settings_compare.loc[settings_compare["one_side"], "setting"]))
if one:
    msg("Recorded by only one side (not compared): " + ", ".join(one))
if config_compare is not None:
    msg("\n== Method differences: hia_config.json ==")
    if not config_compare["differs"].any():
        msg("None.")
    else:
        show_df(config_compare[config_compare["differs"]])
    if rr_compare is not None and len(rr_compare) > 0:
        msg("Relative risks that differ:")
        show_df(rr_compare)


def ui_txt(c, lo, hi):
    return "NA" if pd.isna(c) else f"{c:.2f} ({lo:.2f}, {hi:.2f})"


msg(f"\n== Study-area totals (median, 95% UI): A = {A['label']}, B = {B['label']} ==")
show_df(pd.DataFrame({
    "comparison": totals_compare["comparison"], "source": totals_compare["exp_source"],
    "run_id": totals_compare["run_id"], "pollutant": totals_compare["pollutant"],
    "A": [ui_txt(*v) for v in zip(totals_compare["y_central_a"], totals_compare["y_lower_a"], totals_compare["y_upper_a"])],
    "B": [ui_txt(*v) for v in zip(totals_compare["y_central_b"], totals_compare["y_lower_b"], totals_compare["y_upper_b"])],
    "pct_diff": totals_compare["pct_diff"].round(1), "P_pct_diff": totals_compare["P_pct_diff"].round(1),
    "ui_overlap": totals_compare["ui_overlap"]}))

msg(f"\n== Agreement by {compare_geo} ==")
show_df(summary_by_run.round(3))

# =============================================================================
# H. Plots
# =============================================================================

if make_plots:
    def lab(x, labels):
        labels = labels or {}
        return labels.get(x, x)

    src_lbl = lambda x: lab(x, cfg.get("source_labels"))                    # noqa: E731
    scen_lbl = lambda x: lab(x, cfg.get("scenario_labels"))                 # noqa: E731
    pol_lbl = lambda x: lab(x, getattr(C, "pollutant_labels", None))        # noqa: E731

    def cmp_lbl(cmp):
        ref, _, test = cmp.partition("_vs_")
        return f"Burden: {scen_lbl(test)}" if ref == "counterfactual" else f"{scen_lbl(test)} vs {scen_lbl(ref)}"

    side_cols = {"a": "#a6a6a6", "b": "#67000d"}
    side_lbls = {"a": A["label"], "b": B["label"]}
    geo_word = {"county": "County", "tract": "Tract", "block_group": "Block-group", "block": "Block"}
    otcm_by_run = totals_compare.drop_duplicates("run_id").set_index("run_id")["otcm_nm"]

    def panel_name(run_id, otcm):
        return f"{run_id}: {otcm}"

    for cmp in comps_c:
        for pol in pols_c:
            tag = f"{slug(cmp)}_{pol}"
            is_burden = cmp.startswith("counterfactual_vs_")
            what = "cases attributable to" if is_burden else "change in cases attributable to"

            # ---- Totals: A vs B with 95% UIs ----
            tt = totals_compare[(totals_compare["comparison"] == cmp) & (totals_compare["pollutant"] == pol)]
            if len(tt):
                panels = list(dict.fromkeys(panel_name(r, o) for r, o in zip(tt["run_id"], tt["otcm_nm"])))
                ncol = min(3, len(panels))
                nrow = math.ceil(len(panels) / 3)
                fig, axes = plt.subplots(nrow, ncol, figsize=(11, 2.8 * nrow + 1.2), squeeze=False)
                for ax in axes.flat[len(panels):]:
                    ax.set_visible(False)
                for ax, pn in zip(axes.flat, panels):
                    sub = tt[[panel_name(r, o) == pn for r, o in zip(tt["run_id"], tt["otcm_nm"])]]
                    srcs = list(sub["exp_source"])
                    x = np.arange(len(srcs))
                    for j, s in enumerate(("a", "b")):
                        c = sub[f"y_central_{s}"].to_numpy(float)
                        lo = np.fmin(sub[f"y_lower_{s}"], sub[f"y_upper_{s}"]).to_numpy(float)
                        hi = np.fmax(sub[f"y_lower_{s}"], sub[f"y_upper_{s}"]).to_numpy(float)
                        err = np.vstack([np.clip(c - lo, 0, None), np.clip(hi - c, 0, None)])
                        ax.bar(x + (j - 0.5) * 0.375, c, width=0.375, color=side_cols[s], label=side_lbls[s])
                        ax.errorbar(x + (j - 0.5) * 0.375, c, yerr=err, fmt="none", ecolor="black",
                                    elinewidth=0.6, capsize=3)
                    ax.axhline(0, color="#666666", linewidth=0.5)
                    ax.set_xticks(x, [src_lbl(s) for s in srcs], fontsize=8)
                    ax.set_title(pn, fontsize=9)
                    ax.set_ylabel("Attributable cases" if is_burden else "Change in attributable cases", fontsize=8)
                    ax.tick_params(axis="y", labelsize=8)
                fig.tight_layout()
                handles, labels = axes.flat[0].get_legend_handles_labels()
                h_in = fig.get_figheight()
                fig.legend(handles, labels, loc="lower center", ncol=2, frameon=False,
                           bbox_to_anchor=(0.5, 1 + 0.05 / h_in))
                fig.suptitle(f"{cmp_lbl(cmp)}: {what} {pol_lbl(pol)}\n"
                             "Study-area totals, Monte Carlo median and 95% UI",
                             fontsize=11, y=1 + 0.45 / h_in, va="bottom")
                fig.savefig(out_dir / f"totals_{tag}.png", dpi=200, bbox_inches="tight")
                plt.close(fig)

            # ---- Area rates: A vs B ----
            gg = geo_compare[(geo_compare["comparison"] == cmp) & (geo_compare["pollutant"] == pol)
                             & geo_compare["in_a"] & geo_compare["in_b"]].copy()
            if len(gg):
                gg["panel"] = [panel_name(r, otcm_by_run.get(r, "")) for r in gg["run_id"]]
                panels = list(dict.fromkeys(gg["panel"]))
                srcs = list(dict.fromkeys(gg["exp_source"]))
                fig, axes = plt.subplots(len(panels), len(srcs), squeeze=False,
                                         figsize=(10, 1.9 * len(panels) + 1.5))
                for i, pn in enumerate(panels):
                    for j, s in enumerate(srcs):
                        ax = axes[i, j]
                        sub = gg[(gg["panel"] == pn) & (gg["exp_source"] == s)]
                        sub = sub.replace([np.inf, -np.inf], np.nan).dropna(subset=["rate_pt_a", "rate_pt_b"])
                        if len(sub):
                            lim = [min(sub["rate_pt_a"].min(), sub["rate_pt_b"].min()),
                                   max(sub["rate_pt_a"].max(), sub["rate_pt_b"].max())]
                            ax.plot(lim, lim, color="#808080", linestyle="--", linewidth=0.8)
                            ok = sub[~sub["flagged"]]
                            bad = sub[sub["flagged"]]
                            ax.scatter(ok["rate_pt_a"], ok["rate_pt_b"], s=2, alpha=0.6, color="#4d4d4d",
                                       label="Within threshold")
                            ax.scatter(bad["rate_pt_a"], bad["rate_pt_b"], s=2, alpha=0.6, color="#cb181d",
                                       label=f"Differs by > {flag_pct}%")
                        ax.tick_params(labelsize=7)
                        if i == 0:
                            ax.set_title(src_lbl(s), fontsize=9)
                        if j == len(srcs) - 1:
                            ax.text(1.03, 0.5, pn, transform=ax.transAxes, fontsize=7, va="center", wrap=True)
                        if i == len(panels) - 1:
                            ax.set_xlabel(A["label"], fontsize=8)
                        if j == 0:
                            ax.set_ylabel(B["label"], fontsize=8)
                fig.tight_layout(rect=(0, 0, 0.9, 1))
                h_in = fig.get_figheight()
                fig.legend(handles=[plt.Line2D([], [], marker="o", linestyle="", color="#4d4d4d", label="Within threshold"),
                                    plt.Line2D([], [], marker="o", linestyle="", color="#cb181d",
                                               label=f"Differs by > {flag_pct}%")],
                           loc="lower center", ncol=2, frameon=False, bbox_to_anchor=(0.5, 1 + 0.05 / h_in))
                fig.suptitle(f"{cmp_lbl(cmp)}: {geo_word[compare_geo].lower()} rates of {what} {pol_lbl(pol)}\n"
                             "Cases per 100,000 analysed residents (point estimates); dashed line = equal",
                             fontsize=10, y=1 + 0.45 / h_in, va="bottom")
                fig.savefig(out_dir / f"rates_{tag}.png", dpi=200, bbox_inches="tight")
                plt.close(fig)
else:
    msg("matplotlib not installed: no plots.")

msg(f"\nWritten to {out_dir}")
