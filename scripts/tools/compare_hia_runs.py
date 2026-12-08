"""
compare_hia_runs.py — compare two sets of HIA results (sensitivity analysis)
(Python port of compare_hia_runs.R)

A is the reference, B the alternative (e.g. a different imputation method,
minimum age, q_flags, prep or relative risks). Each side is either
  format "hia"     a hia_person output folder (R or Python):
                   results/<project>/hia_<geo>_<timestamp>/
  format "legacy"  burden outputs of the old baseline_burden_person.R
                   (<tag>_all_scenarios_<ts>_burden_totals.csv, ...);
                   burden comparisons only
Everything both sides have in common is compared: comparisons, exposure
sources, outcome runs (matched by run_id) and pollutants, at one geography
(compare_geo).

Also the quickest way to check the Python pipeline against the R one: point
A at an R hia_* folder and B at a Python hia_* folder made from the same prep.

What it reports:
  - what differs in the methods: each run's settings and, for hia folders,
    hia_config.json / .rds (prep folder, analysis geography, seed, relative
    risks). R's .rds files are read only if the pyreadr package is installed
    and can read them; otherwise those settings are not compared.
  - study-area totals: medians and 95% UIs, % difference (B - A, relative
    to |A|), UI overlap, analysed population
  - by area: analysed population, attributable cases and rates, compared on
    POINT estimates (y_central_pt), which add up across areas and have no
    Monte Carlo noise

Outputs: <results>/<project>/sensitivity/<A>_vs_<B>_<timestamp>/
  settings_compare.csv, config_compare.csv, rr_compare.csv, totals_compare.csv,
  geo_compare.csv, summary_by_run.csv, totals_<comparison>_<pollutant>.png,
  rates_<comparison>_<pollutant>.png

Run:  python scripts/tools/compare_hia_runs.py   (edit section A first)
"""

import json
import re
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

import config as C  # noqa: E402
from breathe_hia.io import msg, warn, stop, read_csv, write_csv, show, fmt_num  # noqa: E402

# =============================================================================
# A. Settings
# =============================================================================

project = "port_elec"

# A = reference, B = alternative. For format "hia", dir = the hia_* folder,
# or None for the newest (B) / second newest (A) hia_* folder of the project.
run_a = dict(label="R version", format="hia", dir="~/breathe-hia/results/port_elec/hia_tract_20261207_113449")
# run_a = dict(label="Old scripts", format="legacy",
#              dir="~/BREATHE/BREATHE_PROJECT/data/output/port_elec/burden_analysis",
#              tag="baseline_burden", ts=None, transport_run="baseline")
run_b = dict(label="Python version", format="hia", dir="~/BREATHE_PY_PROJECT/results/port_elec/hia_tract_20261207_165251")

compare_geo = "tract"   # "tract", "county", or the runs' analysis geography ("block_group", "block")

# What to compare: None = everything present in both
comparisons_to_compare = None   # folder names, e.g. ["counterfactual_vs_baseline", "baseline_vs_BF-1EP"]
sources_to_compare = None       # e.g. ["PortRelated", "NonPort", "Passenger"]
runs_to_compare = None          # e.g. ["run_01", "run_02"]
pollutants = None               # e.g. ["PM25", "NO2", "BC"]

# An area is flagged when its attributable cases differ by more than
# flag_pct %, counting only areas with at least flag_min_y cases in A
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

# =============================================================================
# B. Reading helpers
# =============================================================================

geo_width = {"state": 2, "county": 5, "tract": 11, "block_group": 12, "block": 15}
assert compare_geo in geo_width
w_geo = geo_width[compare_geo]

id_cols = ["geoid", "tract", "county", "rate_geoid", "run_id", "pollutant", "exposure", "source",
           "rate_source", "otcm_nm", "geolevl", "reference", "test", "analysis", "comparison", "scenario",
           "transport_run", "q_flags", "strata_used", "rr_key"]


def read_output(f):
    """IDs and names stay text so GEOIDs keep their leading zeros"""
    f = Path(f)
    if not f.exists():
        stop("Not found: ", f)
    head = pd.read_csv(f, nrows=0).columns
    return read_csv(f, dtype={c: str for c in id_cols if c in head})


def to_compare_geo(d, side):
    """Areas finer than compare_geo: sum P and point estimates to compare_geo."""
    d = d.copy()
    d["geoid"] = d["geoid"].astype(str)
    n = d["geoid"].str.len()
    if (n.dropna() == w_geo).all():
        return d
    if (n < w_geo).any():
        stop(f"{side}: results are coarser than {compare_geo}; choose a coarser compare_geo.")
    msg(f"  {side}: summing {n.iloc[0]}-character areas to {compare_geo} (point estimates and P only)")
    d["geoid"] = d["geoid"].str[:w_geo]
    keys = [c for c in ("comparison", "exp_source", "run_id", "pollutant", "otcm_nm", "geoid") if c in d.columns]
    out = d.groupby(keys, as_index=False, dropna=False)[["P", "y_central_pt"]].sum()
    out["rate_per_100k"] = 1e5 * out["y_central_pt"] / out["P"]
    return out


def hia_folders():
    root = cfg["paths"]["results"]
    dirs = [p for p in root.iterdir() if p.is_dir()
            and re.fullmatch(r"hia_(tract|block_group|block)_\d{8}_\d{6}", p.name)] if root.is_dir() else []
    if not dirs:
        stop(f"No hia_* folders in {root}")
    return sorted(dirs, key=lambda p: re.sub(r"^hia_.*_(\d{8}_\d{6})$", r"\1", p.name), reverse=True)


def read_config(d):
    if (d / "hia_config.json").exists():
        with open(d / "hia_config.json", encoding="utf-8") as fh:
            return json.load(fh)
    if (d / "hia_config.rds").exists():
        try:
            import pyreadr
            return {k: v for k, v in pyreadr.read_r(str(d / "hia_config.rds")).items()}
        except Exception:
            msg(f"  {d.name}/hia_config.rds could not be read (pip install pyreadr); settings not compared.")
    return None


def read_hia(spec, side):
    d = spec.get("dir")
    if d is None:
        f = hia_folders()
        k = 0 if side == "B" else 1
        if len(f) <= k:
            stop(f"{side}: no hia_* folder to use; set its dir.")
        d = f[k]
    d = Path(d).expanduser()
    if not d.is_dir():
        stop(f"{side}: folder not found: {d}")
    ageo = re.sub(r"^hia_(tract|block_group|block)_.*$", r"\1", d.name)
    msg(f"{side} ({spec['label']}): {d}")

    comps = sorted(p.name for p in d.iterdir() if p.is_dir() and "_vs_" in p.name)

    # File for compare_geo: by_geo at the analysis geography, by_tract /
    # by_county otherwise; else by_geo summed to compare_geo
    stem = "by_geo" if compare_geo == ageo else {"tract": "by_tract", "county": "by_county"}.get(compare_geo)
    if stem is None:
        stop(f"{side}: no {compare_geo} results in a {ageo} run.")

    def read_part(part):
        out = []
        for cmp in comps:
            for src in sorted(p.name for p in (d / cmp).iterdir() if p.is_dir()):
                f = d / cmp / src / f"{part}.csv"
                if part != "totals" and not f.exists():
                    f = d / cmp / src / "by_geo.csv"
                if not f.exists():
                    continue
                x = read_output(f).drop(columns=[c for c in ("comparison", "source") if c], errors="ignore")
                x.insert(0, "exp_source", src)
                x.insert(0, "comparison", cmp)
                out.append(x)
        return pd.concat(out, ignore_index=True) if out else pd.DataFrame()

    g = read_part(stem)
    if "geoid" not in g.columns:
        idc = [c for c in (compare_geo, "tract", "county") if c in g.columns]
        if not idc:
            stop(f"{side}: no GEOID column in the {stem} files.")
        g["geoid"] = g[idc[0]]
    tot = read_part("totals")
    return dict(label=spec["label"], where=str(d), analysis_geo=ageo, geo=to_compare_geo(g, side), tot=tot,
                config=read_config(d))


def read_legacy(spec, side):
    d = Path(spec["dir"]).expanduser()
    tag, trun, ts = spec["tag"], spec["transport_run"], spec.get("ts")
    if ts is None:
        pat = re.compile(rf"^{re.escape(tag)}_.+_(\d{{8}}_\d{{4}})_burden_totals\.csv$")
        hits = [pat.match(p.name).group(1) for p in d.iterdir() if pat.match(p.name)]
        if not hits:
            stop(f"{side}: no {tag}_*_burden_totals.csv files in {d}")
        ts = max(hits)
    msg(f"{side} ({spec['label']}): {d}/{tag}_..._{ts} (legacy)")

    def std(x, src=None):
        x = x.rename(columns={k: v for k, v in {"source": "rate_source", "paf_pct": "pct_of_cases",
                                                "tract": "geoid"}.items() if k in x.columns})
        if "scenario" in x.columns:
            x = x.rename(columns={"scenario": "exp_source"})
        else:
            x["exp_source"] = src
        if "pollutant" not in x.columns:
            x["pollutant"] = x["exposure"].str.replace(r"^base", "", regex=True)
        if "transport_run" in x.columns:
            x = x[x["transport_run"] == trun]
        x.insert(0, "comparison", f"counterfactual_vs_{trun}")
        return x

    def read_stem(stem):
        f_all = d / f"{tag}_all_scenarios_{ts}_{stem}.csv"
        if f_all.exists():
            return std(read_output(f_all))
        pat = re.compile(rf"^{re.escape(tag)}_(.+)_{re.escape(trun)}_{ts}_{stem}\.csv$")
        fs = [p for p in d.iterdir() if pat.match(p.name)]
        if not fs:
            return None
        return pd.concat([std(read_output(p), pat.match(p.name).group(1)) for p in fs], ignore_index=True)

    tot = read_stem("burden_totals")
    if tot is None:
        stop(f"{side}: old totals not found for timestamp {ts}")
    g = read_stem("burden_by_tract") if compare_geo == "tract" else None
    if g is None:
        g = read_stem("burden_by_geo")
    if g is None:
        stop(f"{side}: no old burden_by_tract / burden_by_geo files for timestamp {ts}")
    return dict(label=spec["label"], where=f"{d}/{tag}_{ts}", analysis_geo=None, geo=to_compare_geo(g, side),
                tot=tot, config=None)


def read_side(spec, side):
    if spec["format"] == "hia":
        return read_hia(spec, side)
    if spec["format"] == "legacy":
        return read_legacy(spec, side)
    stop(f'{side}: format must be "hia" or "legacy".')


A = read_side(run_a, "A")
B = read_side(run_b, "B")


def slug(x):
    return re.sub(r"[^A-Za-z0-9]+", "-", x)


out_dir = cfg["paths"]["results"] / "sensitivity" / \
    f"{slug(A['label'])}_vs_{slug(B['label'])}_{datetime.now().strftime('%Y%m%d_%H%M%S')}"

# =============================================================================
# C. What both sides have
# =============================================================================


def common(x, want, what):
    a = list(pd.unique(A["tot"][x]))
    b = list(pd.unique(B["tot"][x]))
    if set(a) - set(b):
        msg(f"Not compared ({what} only in A): " + ", ".join(map(str, [v for v in a if v not in b])))
    if set(b) - set(a):
        msg(f"Not compared ({what} only in B): " + ", ".join(map(str, [v for v in b if v not in a])))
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
    return d[d["comparison"].isin(comps_c) & d["exp_source"].isin(srcs_c) & d["run_id"].isin(runs_c)
             & d["pollutant"].isin(pols_c)]


for S in (A, B):
    S["tot"] = keep(S["tot"])
    S["geo"] = keep(S["geo"])

keys = ["comparison", "exp_source", "run_id", "pollutant"]

# =============================================================================
# D. What differs in the methods
# =============================================================================

setting_cols = ["otcm_nm", "rate_source", "geolevl", "strata_used", "q_flags", "rr_key", "counterfactual",
                "n_sim", "analysis_geo"]


def run_settings(S):
    d = S["tot"].copy()
    for v in setting_cols:
        if v not in d.columns:
            d[v] = None
    d = d[["run_id", "pollutant"] + setting_cols].drop_duplicates(["run_id", "pollutant"])
    for v in setting_cols:
        d[v] = d[v].map(lambda x: None if pd.isna(x) else (format(x, "g") if isinstance(x, float) else str(x)))
    return d


sa = run_settings(A).melt(id_vars=["run_id", "pollutant"], var_name="setting", value_name="a")
sb = run_settings(B).melt(id_vars=["run_id", "pollutant"], var_name="setting", value_name="b")
settings_compare = sa.merge(sb, on=["run_id", "pollutant", "setting"], how="outer")
settings_compare["differs"] = settings_compare["a"].notna() & settings_compare["b"].notna() \
    & (settings_compare["a"] != settings_compare["b"])
settings_compare["one_side"] = settings_compare["a"].isna() != settings_compare["b"].isna()
settings_compare = settings_compare[~(settings_compare["a"].isna() & settings_compare["b"].isna())] \
    .sort_values(["run_id", "pollutant", "setting"]).reset_index(drop=True)

config_compare = None
rr_compare = None
if A["config"] is not None and B["config"] is not None:
    def showv(x):
        if x is None:
            return None
        if isinstance(x, dict):
            return ", ".join(f"{v}" for v in x.values())
        if isinstance(x, (list, tuple)):
            return ", ".join(map(str, x))
        if isinstance(x, pd.DataFrame):
            return ", ".join(map(str, x.to_numpy().ravel()))
        return str(x)
    items = ["prep_dir", "analysis_geo", "n_sim", "seed", "rr_keys", "counterfactuals"]
    config_compare = pd.DataFrame({"setting": items,
                                   "a": [showv(A["config"].get(i)) for i in items],
                                   "b": [showv(B["config"].get(i)) for i in items]})
    config_compare["differs"] = (config_compare["a"].isna() != config_compare["b"].isna()) | \
        (config_compare["a"].notna() & config_compare["b"].notna() & (config_compare["a"] != config_compare["b"]))
    ra, rb = A["config"].get("rr_table"), B["config"].get("rr_table")
    if ra is not None and rb is not None:
        ra, rb = pd.DataFrame(ra), pd.DataFrame(rb)
        rk = [c for c in ("exposure", "otcm_nm") if c in ra.columns]
        rv = [c for c in ("rr_central", "rr_lower", "rr_upper", "increment") if c in ra.columns]
        rr = ra[rk + rv].merge(rb[rk + rv], on=rk, how="outer", suffixes=("_a", "_b"))
        same = np.ones(len(rr), dtype=bool)
        for v in rv:
            x, y = rr[f"{v}_a"], rr[f"{v}_b"]
            same &= ((x.isna() & y.isna()) | (x.notna() & y.notna() & ((x - y).abs() < 1e-12))).to_numpy()
        rr_compare = rr[~same]

# =============================================================================
# E. Totals
# =============================================================================

tot_vals = ["P", "y_central_pt", "y_central", "y_lower", "y_upper", "pct_of_cases", "pct_change_attrib",
            "pct_change_attrib_lower", "pct_change_attrib_upper"]


def tot_side(S, sfx):
    d = S["tot"][keys + [c for c in ["otcm_nm"] + tot_vals if c in S["tot"].columns]] \
        .drop_duplicates(keys)
    return d.rename(columns={c: c + sfx for c in d.columns if c not in keys})


tc = tot_side(A, "_a").merge(tot_side(B, "_b"), on=keys, how="outer")
with np.errstate(divide="ignore", invalid="ignore"):
    tc["otcm_nm"] = tc["otcm_nm_b"].combine_first(tc["otcm_nm_a"])
    tc["diff"] = tc["y_central_b"] - tc["y_central_a"]
    tc["pct_diff"] = 100 * tc["diff"] / tc["y_central_a"].abs()
    tc["pt_pct_diff"] = 100 * (tc["y_central_pt_b"] - tc["y_central_pt_a"]) / tc["y_central_pt_a"].abs()
    tc["P_pct_diff"] = 100 * (tc["P_b"] - tc["P_a"]) / tc["P_a"]
lo_a, hi_a = np.minimum(tc["y_lower_a"], tc["y_upper_a"]), np.maximum(tc["y_lower_a"], tc["y_upper_a"])
lo_b, hi_b = np.minimum(tc["y_lower_b"], tc["y_upper_b"]), np.maximum(tc["y_lower_b"], tc["y_upper_b"])
tc["ui_overlap"] = (lo_b <= hi_a) & (lo_a <= hi_b)
tc["b_in_a_ui"] = (tc["y_central_b"] >= lo_a) & (tc["y_central_b"] <= hi_a)
first = keys + ["otcm_nm"] + [c for c in tc.columns if c.startswith("P_")] + \
    [c for p in ("y_central_", "y_lower_", "y_upper_") for c in tc.columns if c.startswith(p)] + \
    ["diff", "pct_diff", "pt_pct_diff", "P_pct_diff", "ui_overlap", "b_in_a_ui"]
first = list(dict.fromkeys(first))
totals_compare = tc[first + [c for c in tc.columns if c not in first and c not in ("otcm_nm_a", "otcm_nm_b")]] \
    .sort_values(["comparison", "pollutant", "run_id", "exp_source"]).reset_index(drop=True)

# =============================================================================
# F. Areas
# =============================================================================

geo_vals = ["P", "delta_x_mean", "y_central_pt", "y_central", "y_lower", "y_upper", "rate_per_100k"]


def geo_side(S, sfx):
    d = S["geo"][keys + ["geoid"] + [c for c in geo_vals if c in S["geo"].columns]]
    return d.rename(columns={c: c + sfx for c in d.columns if c not in keys + ["geoid"]})


gc = geo_side(A, "_a").merge(geo_side(B, "_b"), on=keys + ["geoid"], how="outer")
with np.errstate(divide="ignore", invalid="ignore"):
    gc["in_a"] = gc["P_a"].notna()
    gc["in_b"] = gc["P_b"].notna()
    gc["P_diff"] = gc["P_b"] - gc["P_a"]
    gc["y_pt_diff"] = gc["y_central_pt_b"] - gc["y_central_pt_a"]
    gc["y_pt_pct"] = 100 * gc["y_pt_diff"] / gc["y_central_pt_a"].abs()
    # Point-estimate rates (y_central_pt / P): same basis on both sides, no MC noise
    gc["rate_pt_a"] = 1e5 * gc["y_central_pt_a"] / gc["P_a"]
    gc["rate_pt_b"] = 1e5 * gc["y_central_pt_b"] / gc["P_b"]
    gc["rate_pt_diff"] = gc["rate_pt_b"] - gc["rate_pt_a"]
gc["flagged"] = gc["in_a"] & gc["in_b"] & (gc["y_central_pt_a"].abs() >= flag_min_y) & (gc["y_pt_pct"].abs() > flag_pct)
geo_compare = gc.sort_values(["comparison", "pollutant", "run_id", "exp_source", "geoid"]).reset_index(drop=True)


def summarise_run(x):
    both = x["in_a"] & x["in_b"]
    big = both & (x["y_central_pt_a"].abs() >= flag_min_y)
    ok = x[["rate_pt_a", "rate_pt_b"]].dropna()
    with np.errstate(divide="ignore", invalid="ignore"):
        return pd.Series({
            "n_areas_both": int(both.sum()),
            "n_only_a": int((x["in_a"] & ~x["in_b"]).sum()),
            "n_only_b": int((~x["in_a"] & x["in_b"]).sum()),
            "n_P_differs": int((both & (x["P_diff"].abs() > 0.5)).sum()),
            "r_rate": ok["rate_pt_a"].corr(ok["rate_pt_b"]) if len(ok) > 1 else np.nan,
            "rho_rate": ok["rate_pt_a"].corr(ok["rate_pt_b"], method="spearman") if len(ok) > 1 else np.nan,
            "median_ratio_y_pt": (x["y_central_pt_b"] / x["y_central_pt_a"])[big].median(),
            "median_abs_pct": x["y_pt_pct"].abs()[big].median(),
            "n_flagged": int(x["flagged"].sum()),
        })


summary_by_run = geo_compare.groupby(keys).apply(summarise_run, include_groups=False).reset_index()
summary_by_run = summary_by_run.merge(
    totals_compare[keys + ["otcm_nm", "pct_diff", "P_pct_diff"]].rename(columns={"pct_diff": "pct_diff_total"}),
    on=keys, how="left")
cols = list(summary_by_run.columns)
cols.insert(cols.index("run_id") + 1, cols.pop(cols.index("otcm_nm")))
summary_by_run = summary_by_run[cols]

# =============================================================================
# G. Write and report
# =============================================================================

out_dir.mkdir(parents=True, exist_ok=True)
(out_dir / "runs_compared.txt").write_text(f"A: {A['label']} - {A['where']}\nB: {B['label']} - {B['where']}\n"
                                           f"compare_geo: {compare_geo}\n")
write_csv(settings_compare, out_dir / "settings_compare.csv")
if config_compare is not None:
    write_csv(config_compare, out_dir / "config_compare.csv")
if rr_compare is not None:
    write_csv(rr_compare, out_dir / "rr_compare.csv")
write_csv(totals_compare, out_dir / "totals_compare.csv")
write_csv(geo_compare, out_dir / "geo_compare.csv")
write_csv(summary_by_run, out_dir / "summary_by_run.csv")

msg("\n== Method differences: run settings (A vs B) ==")
d_set = settings_compare[settings_compare["differs"]]
if len(d_set) == 0:
    msg("None.")
else:
    show(d_set[["run_id", "setting", "a", "b"]].drop_duplicates())
one = list(pd.unique(settings_compare.loc[settings_compare["one_side"], "setting"]))
if one:
    msg("Recorded by only one side (not compared): " + ", ".join(one))
if config_compare is not None:
    msg("\n== Method differences: hia_config ==")
    show(config_compare[config_compare["differs"]]) if config_compare["differs"].any() else msg("None.")
    if rr_compare is not None and len(rr_compare):
        msg("Relative risks that differ:")
        show(rr_compare)

msg(f"\n== Study-area totals (median, 95% UI): A = {A['label']}, B = {B['label']} ==")
show(pd.DataFrame({
    "comparison": totals_compare["comparison"], "source": totals_compare["exp_source"],
    "run_id": totals_compare["run_id"], "pollutant": totals_compare["pollutant"],
    "A": [f"{fmt_num(a, '.2f')} ({fmt_num(b, '.2f')}, {fmt_num(c, '.2f')})" for a, b, c in
          zip(totals_compare["y_central_a"], totals_compare["y_lower_a"], totals_compare["y_upper_a"])],
    "B": [f"{fmt_num(a, '.2f')} ({fmt_num(b, '.2f')}, {fmt_num(c, '.2f')})" for a, b, c in
          zip(totals_compare["y_central_b"], totals_compare["y_lower_b"], totals_compare["y_upper_b"])],
    "pct_diff": totals_compare["pct_diff"].round(1), "P_pct_diff": totals_compare["P_pct_diff"].round(1),
    "ui_overlap": totals_compare["ui_overlap"]}))

msg(f"\n== Agreement by {compare_geo} ==")
show(summary_by_run.round(3))

# =============================================================================
# H. Plots
# =============================================================================

if make_plots:
    def lab(x, l):
        return l.get(x, x)

    def cmp_lbl(cmp):
        ref, test = cmp.split("_vs_", 1)
        sl = cfg.get("scenario_labels") or {}
        return f"Burden: {lab(test, sl)}" if ref == "counterfactual" else f"{lab(test, sl)} vs {lab(ref, sl)}"

    geo_word = {"county": "County", "tract": "Tract", "block_group": "Block-group", "block": "Block"}
    for cmp in comps_c:
        for pol in pols_c:
            tg = f"{slug(cmp)}_{pol}"
            is_burden = cmp.startswith("counterfactual_vs_")
            what = "cases attributable to" if is_burden else "change in cases attributable to"
            tt = totals_compare[(totals_compare["comparison"] == cmp) & (totals_compare["pollutant"] == pol)]
            if len(tt):
                panels = list(pd.unique(tt["run_id"] + ": " + tt["otcm_nm"].astype(str)))
                ncol = 3
                nrow = int(np.ceil(len(panels) / ncol))
                fig, axs = plt.subplots(nrow, ncol, figsize=(11, 2.8 * nrow + 1.2), squeeze=False)
                for ax, pn in zip(axs.ravel(), panels):
                    x = tt[(tt["run_id"] + ": " + tt["otcm_nm"].astype(str)) == pn]
                    xs = np.arange(len(x))
                    for k, (sfx, col, lbl) in enumerate((("_a", "#a6a6a6", A["label"]),
                                                         ("_b", "#67000d", B["label"]))):
                        yv = x[f"y_central{sfx}"].to_numpy()
                        err = np.vstack([yv - x[f"y_lower{sfx}"].to_numpy(), x[f"y_upper{sfx}"].to_numpy() - yv])
                        ax.bar(xs + (k - 0.5) * 0.38, yv, width=0.36, color=col, label=lbl,
                               yerr=np.abs(err), capsize=2, error_kw={"linewidth": 0.6})
                    ax.axhline(0, color="#666666", linewidth=0.3)
                    ax.set_xticks(xs, [lab(s, cfg["source_labels"]) for s in x["exp_source"]], fontsize=8)
                    ax.set_title(pn, fontsize=9)
                for ax in axs.ravel()[len(panels):]:
                    ax.axis("off")
                h, l = axs.ravel()[0].get_legend_handles_labels()
                fig.suptitle(f"{cmp_lbl(cmp)}: {what} {lab(pol, C.pollutant_labels)}\n"
                             "Study-area totals, Monte Carlo median and 95% UI", fontsize=11)
                fig.tight_layout(rect=(0, 0, 1, 1 - 0.6 / (2.8 * nrow + 1.2)))
                fig.legend(h, l, loc="upper center", ncol=2, frameon=False, fontsize=9,
                           bbox_to_anchor=(0.5, 1 - 0.75 / (2.8 * nrow + 1.2)))
                fig.savefig(out_dir / f"totals_{tg}.png", dpi=200)
                plt.close(fig)

            gg = geo_compare[(geo_compare["comparison"] == cmp) & (geo_compare["pollutant"] == pol)
                             & geo_compare["in_a"] & geo_compare["in_b"]]
            if len(gg):
                runs = list(pd.unique(gg["run_id"]))
                srcs = list(pd.unique(gg["exp_source"]))
                fig, axs = plt.subplots(len(runs), len(srcs), figsize=(10, 1.9 * len(runs) + 1.5), squeeze=False)
                for i, rn in enumerate(runs):
                    for j, sc in enumerate(srcs):
                        ax = axs[i, j]
                        x = gg[(gg["run_id"] == rn) & (gg["exp_source"] == sc)]
                        ax.scatter(x["rate_pt_a"], x["rate_pt_b"], s=2, alpha=0.6,
                                   c=np.where(x["flagged"], "#cb181d", "#4d4d4d"))
                        lim = [np.nanmin([x["rate_pt_a"].min(), x["rate_pt_b"].min()]),
                               np.nanmax([x["rate_pt_a"].max(), x["rate_pt_b"].max()])]
                        ax.plot(lim, lim, linestyle="--", color="#808080", linewidth=0.6)
                        if i == 0:
                            ax.set_title(lab(sc, cfg["source_labels"]), fontsize=9)
                        if j == 0:
                            ax.set_ylabel(rn, fontsize=8)
                        ax.tick_params(labelsize=7)
                fig.suptitle(f"{cmp_lbl(cmp)}: {geo_word[compare_geo].lower()} rates of {what} "
                             f"{lab(pol, C.pollutant_labels)}\nCases per 100,000 analysed residents "
                             f"(point estimates); x = {A['label']}, y = {B['label']}; dashed line = equal",
                             fontsize=10)
                fig.tight_layout()
                fig.savefig(out_dir / f"rates_{tg}.png", dpi=200)
                plt.close(fig)

msg(f"\nWritten to {out_dir}")
