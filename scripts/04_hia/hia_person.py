"""
hia_person.py
Person-level health impact analysis: baseline burden AND scenario impact.
(Python port of hia_person.R)

Follows prepare_exposure_population.py (or .R: the prep folders are the same).
Scenario-agnostic: the project, its scenarios and its sources come from the
prep folder's manifest and the project config; nothing project-specific is
coded here.

Run as:  python scripts/04_hia/hia_person.py <project> [prep folder]
         (defaults: port_elec, newest complete prep_* folder)

-----------------------------------------------------------------------------
One model, two kinds of comparison
-----------------------------------------------------------------------------
Every analysis is a comparison (reference -> test) for one pollutant source,
with Δx_i the change in that source's concentration for person i:

    ΔY     = m × Σ_i (1 − exp(−β × Δx_i))        change in cases, test − reference
    B_ref  = m × Σ_i (1 − exp(−β × x_ref,i))     burden attributable to the
                                                 source under the reference
    pct_change_attrib = 100 × ΣΔY / ΣB_ref       (ratio of sums, per draw)
    pct_of_cases      = 100 × ΣΔY / Σ(m × P)     (= PAF for a burden analysis)

where the sums run over the persons of a population cell (analysis geography
× age × strata) and m is the cell's baseline rate.

  Scenario impact  reference = a scenario, test = a scenario
                   x_ref = reference concentration, Δx = test − reference
  Baseline burden  reference = "counterfactual", test = a scenario
                   x_ref = 0 (so B_ref = 0), Δx = max(test − counterfactual, 0)

Sign convention: ΔY < 0 means fewer cases under the test (a benefit).

Monte Carlo (identical to hia_person.R, draw for draw):
  - β ~ Normal on the log-RR scale, ONE draw per simulation shared by all
    persons. Draws with β ≤ 0 are kept.
  - Baseline rates ~ lognormal, ONE draw per simulation per rate draw group.
  - B_ref and ΔY use the SAME draws in each simulation (paired).
  - Seeds depend only on run × pollutant (run_seed()), never on the
    comparison or source.
  - Random numbers come from breathe_hia.rrng, which reproduces R's
    set.seed() / rnorm() exactly, so the medians and 95% UIs match those of
    hia_person.R for the same inputs (to the last few digits).
  - Every summary is a sum WITHIN each draw, followed by percentiles across
    draws (type 7, as R's quantile()). Ratios are taken per draw after summing.

Outputs: <results>/<project>/hia_<analysis_geo>_<timestamp>/
  <reference>_vs_<test>/<source>/
    totals, totals_wide, by_age, by_geo (analysis geography), by_tract
    (block-group and block only), by_rate_geo, by_county, by_race, by_sex,
    cells_long (not for blocks)                                   (.csv)
  totals_all.csv     every comparison x source x run x pollutant
  hia_config.json    settings, prep folder, comparisons run (hia_config.rds in R)
"""

import json
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from scipy import sparse  # noqa: E402

import config as C  # noqa: E402
from breathe_hia import geo  # noqa: E402
from breathe_hia.io import msg, warn, stop, read_csv, write_csv, fmt_num, quiet_nanquantile  # noqa: E402
from breathe_hia.rrng import RRandom, run_seed as _run_seed  # noqa: E402

# =============================================================================
# A. Settings
# =============================================================================

script_name = "hia"
hia_timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

# ---- A1. Project and prep folder ---------------------------------------------
project = sys.argv[1] if len(sys.argv) >= 2 else "port_elec"
prep_dir_arg = sys.argv[2] if len(sys.argv) >= 3 else None   # e.g. "prep_20261130_124700"; None = newest
cfg = C.load_project(project)
analysis_geo = C.analysis_geo

pollutants = list(cfg["pollutant_cols"])   # exposure column names, e.g. PM25, NO2, BC
cf_name = "counterfactual"                 # reference name for a baseline burden analysis

# ---- A2. Pollutants: RR table key and counterfactual -------------------------
# rr_keys: pollutant -> exposure name in rr_table. Kept as "TotalPM25" so seeds
# (and results) match earlier runs of the pipeline.
rr_keys = {"PM25": "TotalPM25", "NO2": "NO2", "BC": "BC"}
counterfactuals = {"PM25": 0.0, "NO2": 0.0, "BC": 0.0}   # burden analyses only

if set(pollutants) - set(rr_keys):
    stop("No rr_keys entry for pollutant(s): " + ", ".join(sorted(set(pollutants) - set(rr_keys))))
if set(pollutants) - set(counterfactuals):
    stop("No counterfactual for pollutant(s): " + ", ".join(sorted(set(pollutants) - set(counterfactuals))))

# ---- A3. Monte Carlo ----------------------------------------------------------
seed = 2024
n_sim = 1000


def run_seed(run_id, rr_key):
    """Seed from run and RR key only, never the comparison or source"""
    return _run_seed(seed, run_id, rr_key)


# Exposure rows per Monte Carlo chunk. Each chunk holds chunk_rows × n_sim
# matrices (~5 million values each).
chunk_rows = max(250, int(5e6 // n_sim))
write_cells = analysis_geo != "block"   # block-level cell file has millions of rows

# Shared draws for imputed baseline rates. Rate cells whose q_flag is in
# imputed_flags and that have identical rate values within the same state and
# age × strata group are copies of ONE imputed rate and share one draw. An
# `imputed_from` column in all_outcomes (geoid of the copied rate) is used
# instead when present.
share_imputed_draws = True
imputed_flags = [1]

# ---- A4. Baseline outcomes ----------------------------------------------------
if not C.baseline_outcomes_file.exists():
    stop(f"Baseline outcomes not found: {C.baseline_outcomes_file}\n  Run combine_baseline_outcomes.py.")
all_outcomes = read_csv(C.baseline_outcomes_file,
                        dtype={"geoid": str, "year": str, "geolevl": str, "lctn_nm": str, "age_grp": str,
                               "sex_grp": str, "race_grp": str, "otcm_nm": str, "source": str,
                               "mx_name": str, "impute_src": str, "imputed_from": str})
all_outcomes["q_flag"] = pd.to_numeric(all_outcomes["q_flag"]).astype("Int64")
for c in ("mx", "mx_lower", "mx_upper"):
    all_outcomes[c] = pd.to_numeric(all_outcomes[c]).astype(float)


def row_q(m, probs):
    """Row quantiles, type 7, NA removed (matrixStats::rowQuantiles)"""
    return np.asarray(quiet_nanquantile(m, probs, axis=1)).T.reshape(m.shape[0], len(probs))


def row_q3(m):
    return row_q(m, [0.025, 0.5, 0.975])


# =============================================================================
# B. Age lookup tables
# =============================================================================


def _lookup(fn):
    return pd.DataFrame({"age": np.arange(100, dtype=float), "age_grp": [fn(a) for a in range(100)]})


def _usaleep(a):
    for hi, g in ((0, "<1 year"), (4, "1 to 4"), (14, "5 to 14"), (24, "15 to 24"), (34, "25 to 34"),
                  (44, "35 to 44"), (54, "45 to 54"), (64, "55 to 64"), (74, "65 to 74"), (84, "75 to 84")):
        if a <= hi:
            return g
    return "85 to 99"


def _ihme(a):
    if a == 0:
        return "<1 year"
    if a <= 4:
        return "1 to 4"
    if a >= 85:
        return "85 plus"
    lo = a // 5 * 5
    return f"{lo} to {lo + 4}"


def _gbd_child(a):
    if a == 0:
        return "<1 year"
    if a == 1:
        return "12 to 23 months"
    if a <= 4:
        return "2 to 4"
    if a <= 9:
        return "5 to 9"
    if a <= 14:
        return "10 to 14"
    if a <= 17:
        return "15 to 19"
    return None


def _gbd_adult(a):
    if a < 18:
        return None
    if a <= 19:
        return "15 to 19"
    if a >= 95:
        return "95 plus"
    return f"{a // 5 * 5} to {a // 5 * 5 + 4}"


def _wonder(a):
    for hi, g in ((0, "< 1"), (4, "1 to 4"), (14, "5 to 14"), (24, "15 to 24"), (34, "25 to 34"),
                  (44, "35 to 44"), (54, "45 to 54"), (64, "55 to 64"), (74, "65 to 74"), (84, "75 to 84")):
        if a <= hi:
            return g
    return "85 plus"


def _chis_gran(a):
    return "0 to 4" if a <= 4 else "5 to 17" if a <= 17 else "18 to 64" if a <= 64 else "65 plus"


age_lookups = {
    "USALEEP": _lookup(_usaleep),
    "IHME": _lookup(_ihme),
    # GBD asthma incidence, children 0-17 (15 to 19 band applied to ages 15-17)
    "IHMEGBDc": _lookup(_gbd_child),
    # GBD asthma incidence, adults 18+ (15 to 19 band applied to ages 18-19)
    "IHMEGBDa": _lookup(_gbd_adult),
    "CDC Wonder": _lookup(_wonder),
    "CDC Places": _lookup(lambda a: "18 plus" if a >= 18 else None),
    "CHIS_granular": _lookup(_chis_gran),
    "CHIS_adult_aggregate": _lookup(lambda a: "18 plus" if a >= 18 else None),
    "CHIS_child_aggregate": _lookup(lambda a: "0 to 17" if a <= 17 else None),
    "HCAi": _lookup(lambda a: "0 to 17" if a <= 17 else None),
}

# =============================================================================
# C. Risk ratios
# =============================================================================

rr_table = pd.DataFrame([
    ("NO2", "All-cause mortality", 1.04, 1.01, 1.06, 10),
    ("BC", "All-cause mortality", 1.02, 1.00, 1.04, 1),
    ("TotalPM25", "All-cause mortality", 1.03, 1.01, 1.05, 5),
    ("NO2", "Ischemic heart disease mortality", 1.05, 1.03, 1.08, 10),
    ("BC", "Ischemic heart disease mortality", 1.05, 0.99, 1.11, 1),
    ("TotalPM25", "Ischemic heart disease mortality", 1.07, 1.04, 1.10, 5),
    ("NO2", "Lung cancer mortality", 1.04, 1.01, 1.07, 10),
    ("BC", "Lung cancer mortality", 1.02, 0.88, 1.19, 1),
    ("TotalPM25", "Lung cancer mortality", 1.06, 0.99, 1.13, 5),
    ("NO2", "Current asthma prevalence (children)", 1.12, 1.02, 1.23, 10),       # active asthma RR
    ("BC", "Current asthma prevalence (children)", 1.25, 0.98, 1.59, 1),         # active asthma RR
    ("NO2", "Asthma incidence (children)", 1.05, 0.99, 1.12, 10),                # asthma onset RR
    ("BC", "Asthma incidence (children)", 1.11, 0.94, 1.31, 1),                  # asthma onset RR
    ("TotalPM25", "Asthma incidence (children)", 1.33, 0.90, 1.98, 5),           # asthma onset RR
    ("NO2", "Asthma incidence (adults)", 1.10, 1.01, 1.21, 10),                  # adult asthma onset RR
    ("NO2", "Acute lower respiratory infection (children)", 1.09, 1.03, 1.16, 10),
    ("BC", "Acute lower respiratory infection (children)", 1.30, 0.78, 2.18, 1),
], columns=["exposure", "otcm_nm", "rr_central", "rr_lower", "rr_upper", "increment"])
rr_table["increment"] = rr_table["increment"].astype(float)
rr_table["beta_central"] = np.log(rr_table["rr_central"]) / rr_table["increment"]
rr_table["beta_lower"] = np.log(rr_table["rr_lower"]) / rr_table["increment"]
rr_table["beta_upper"] = np.log(rr_table["rr_upper"]) / rr_table["increment"]

# =============================================================================
# C2. Minimum age for adult-derived RRs
# =============================================================================
# Set in config.py (outcome_min_age), the same value the app uses.


def apply_min_age(pop, otcm, age_lkp, tag):
    min_age = C.outcome_min_age.get(otcm)
    if min_age is None:
        return pop

    l = age_lkp.dropna(subset=["age_grp"]).groupby("age_grp")["age"].agg(["min", "max"])
    split_bins = l[(l["min"] < min_age) & (l["max"] >= min_age)]
    if len(split_bins):
        msg(f"{tag} Min age {min_age} splits bin(s) {', '.join(sorted(split_bins.index))}; "
            f"bin-wide rate applied to ages {min_age}+ only.")

    n_before = len(pop)
    pop = pop[pop["age"] >= min_age]
    msg(f"{tag} Restricted to ages {min_age}+ (adult RR): {n_before - len(pop):,} persons excluded.")
    return pop


# =============================================================================
# D. Run specifications (one health outcome definition per run)
#
# rate_source: baseline-rate data source (the `source` column of all_outcomes).
# q_flags: q_flag values of the baseline-rate cells used in the run
# (0 reliable, 1 suppressed/imputed, 2 unstable, 3 no estimate).
# =============================================================================

run_specs = [
    dict(run_id="run_01", otcm_nm="All-cause mortality", rate_source="USALEEP", geolevl="tract",
         age_lookup_key="USALEEP", strata=[], q_flags=[0],
         label="All-cause mortality | USALEEP | tract | age"),
    dict(run_id="run_02", otcm_nm="All-cause mortality", rate_source="IHME", geolevl="county",
         age_lookup_key="IHME", strata=[], q_flags=[0],
         label="All-cause mortality | IHME | county | age"),
    dict(run_id="run_11s2", otcm_nm="Current asthma prevalence (children)", rate_source="CHIS", geolevl="county",
         age_lookup_key="CHIS_child_aggregate", strata=[], q_flags=[0, 1, 2],
         label="Child asthma | CHIS | county | 0-17 | incl. imputed + unstable"),
    dict(run_id="run_14s", otcm_nm="Ischemic heart disease mortality", rate_source="CDC Wonder", geolevl="county",
         age_lookup_key="CDC Wonder", strata=[], q_flags=[0, 1, 2],
         label="IHD | CDC Wonder | county | age | incl. imputed + unstable"),
    dict(run_id="run_18", otcm_nm="Lung cancer mortality", rate_source="IHME", geolevl="county",
         age_lookup_key="IHME", strata=[], q_flags=[0],
         label="Lung cancer | IHME | county | age"),
    dict(run_id="run_22", otcm_nm="Acute lower respiratory infection (children)", rate_source="HCAi",
         geolevl="county", age_lookup_key="HCAi", strata=[], q_flags=[0],
         label="ALRI | HCAi | county | 0-17"),
    dict(run_id="run_24", otcm_nm="Asthma incidence (children)", rate_source="IHMEGBD", geolevl="state",
         age_lookup_key="IHMEGBDc", strata=[], q_flags=[0],
         label="Child asthma incidence | IHMEGBD | state | age"),
    dict(run_id="run_25", otcm_nm="Asthma incidence (adults)", rate_source="IHMEGBD", geolevl="state",
         age_lookup_key="IHMEGBDa", strata=[], q_flags=[0],
         label="Adult asthma incidence | IHMEGBD | state | age"),
    # Other runs with different strata (e.g. strata=["race_grp"], ["sex_grp"]) may be added.
]

assert all(len(r["q_flags"]) > 0 for r in run_specs), "Every run needs at least one q_flag"
assert len({r["run_id"] for r in run_specs}) == len(run_specs), "run_id values must be unique"

# =============================================================================
# E. Core function — person-level change in attributable cases
# =============================================================================


def _key_paste(df, cols):
    """paste(..., sep = "|") with R's "NA" for missing values"""
    out = None
    for c in cols:
        s = df[c].astype(object).where(df[c].notna(), "NA").astype(str)
        out = s if out is None else out + "|" + s
    return out


def _fmt12(v):
    """formatC(v, digits = 12, format = "g")"""
    return np.array(["NA" if pd.isna(x) else format(float(x), ".12g") for x in v], dtype=object)


def make_draw_keys(rates):
    """Monte Carlo draw group for each baseline-rate cell. Cells with the same
    key share one standard-normal draw per simulation."""
    key = rates["rate_key"].to_numpy(dtype=object).copy()
    strata_part = rates["rate_key"].str.replace(r"^[^|]*\|", "", regex=True).to_numpy(dtype=object)
    state = rates["rate_geoid"].str[:2].to_numpy(dtype=object)

    has_src = np.zeros(len(rates), dtype=bool)
    if "imputed_from" in rates.columns:
        imp_from = rates["imputed_from"]
        has_src = (imp_from.notna() & (imp_from != "")).to_numpy()
        key[has_src] = "from|" + imp_from[has_src].astype(str).to_numpy() + "|" + strata_part[has_src]

    if share_imputed_draws:
        imp = ~has_src & rates["q_flag"].isin(imputed_flags).to_numpy()
        key[imp] = ("imp|" + state[imp] + "|" + strata_part[imp] + "|" + _fmt12(rates["mx"][imp])
                    + "|" + _fmt12(rates["mx_lower"][imp]) + "|" + _fmt12(rates["mx_upper"][imp]))
    return key


def summ_mat(y_m, t_m, ar_m, P_g, ypt_g, arpt_g, dx_g):
    """Summaries from summed draw matrices (rows = groups, cols = draws).
    Ratios are taken per draw AFTER summing over the group (ratio of sums)."""
    with np.errstate(divide="ignore", invalid="ignore"):
        pct_m = np.where(t_m > 0, 100 * y_m / t_m, np.nan)       # % of all baseline cases
        # ar_m != 0 (not > 0): draws with β < 0 give B_ref < 0 and are still valid.
        # Burden analyses have B_ref = 0, so pct_change_attrib is NA there.
        pa_m = np.where(ar_m != 0, 100 * y_m / ar_m, np.nan)
    yq = row_q3(y_m)
    yiq = row_q(y_m, [0.25, 0.75])
    pq = row_q3(pct_m)
    paq = row_q3(pa_m)
    arq = row_q3(ar_m)
    P_g = np.asarray(P_g, float)
    ypt_g = np.asarray(ypt_g, float)
    arpt_g = np.asarray(arpt_g, float)
    with np.errstate(divide="ignore", invalid="ignore"):
        return pd.DataFrame({
            "P": P_g,
            "delta_x_mean": dx_g,                 # population-weighted mean Δx
            "y_central_pt": ypt_g,                # ΔY point estimate (central β and rates)
            "y_central": yq[:, 1],                # ΔY, Monte Carlo median
            "y_lower": yq[:, 0],
            "y_upper": yq[:, 2],
            "y_p25": yiq[:, 0],
            "y_p75": yiq[:, 1],
            "rate_per_100k": 1e5 * yq[:, 1] / P_g,
            "rate_per_100k_low": 1e5 * yq[:, 0] / P_g,
            "rate_per_100k_high": 1e5 * yq[:, 2] / P_g,
            "rate_per_100k_p25": 1e5 * yiq[:, 0] / P_g,
            "rate_per_100k_p75": 1e5 * yiq[:, 1] / P_g,
            "prob_increase": (y_m > 0).mean(axis=1),
            "prob_decrease": (y_m < 0).mean(axis=1),
            "pct_of_cases": pq[:, 1],             # = PAF (%) for a burden analysis
            "pct_of_cases_lower": pq[:, 0],
            "pct_of_cases_upper": pq[:, 2],
            "attrib_ref_pt": arpt_g,              # B_ref point estimate
            "attrib_ref": arq[:, 1],
            "attrib_ref_lower": arq[:, 0],
            "attrib_ref_upper": arq[:, 2],
            "pct_change_attrib": paq[:, 1],       # median of per-draw ratios
            "pct_change_attrib_lower": paq[:, 0],
            "pct_change_attrib_upper": paq[:, 2],
            "pct_change_attrib_pt": np.where(arpt_g != 0, 100 * ypt_g / arpt_g, np.nan),  # ratio of point estimates
        })


def group_sum(mat, codes, n_groups):
    """rowsum(mat, g) for integer group codes 0..n_groups-1 (rows in code order)."""
    ind = sparse.csr_matrix((np.ones(len(codes)), (codes, np.arange(len(codes)))),
                            shape=(n_groups, len(codes)))
    return np.asarray(ind @ mat)


def run_hia_person(merged_data, run_row, rr_row, pollutant, comp_meta, is_burden, n_sim, chunk_rows=5000):
    base_col = f"base{pollutant}"
    delta_col = f"delta{pollutant}"

    run_id = run_row["run_id"]
    otcm = run_row["otcm_nm"]
    rate_src = run_row["rate_source"]
    geolvl = run_row["geolevl"]
    age_lkp_key = run_row["age_lookup_key"]
    q_keep = list(run_row["q_flags"])
    label = run_row["label"]
    strata = [s for s in run_row["strata"] if s is not None]
    tag = f"[{run_id} | {pollutant}]"

    # --- E1. Outcome rows ------------------------------------------------------
    outcome = all_outcomes[(all_outcomes["otcm_nm"] == otcm) & (all_outcomes["source"] == rate_src)
                           & (all_outcomes["geolevl"] == geolvl)
                           & all_outcomes["q_flag"].isin(q_keep).fillna(False).astype(bool)
                           & (all_outcomes["age_grp"] != "All ages") & all_outcomes["age_grp"].notna()]

    if len(outcome) == 0:
        msg(tag, " No outcome data — skipping.")
        return None

    # --- E2. Active strata + aggregate-row filter ------------------------------
    active_strata = [s for s in strata if s in outcome.columns and outcome[s].nunique() > 1]
    strata_used = " + ".join(["Age"] + [{"sex_grp": "Sex", "race_grp": "Race"}[s] for s in active_strata])

    rate_keys = ["rate_geoid", "age_grp"] + active_strata   # baseline-rate cell
    group_cols = ["geoid"] + rate_keys                       # population cell

    if "sex_grp" not in active_strata:
        outcome = outcome[outcome["sex_grp"] == "Both"]
    if "race_grp" not in active_strata:
        outcome = outcome[outcome["race_grp"] == "Total"]

    if len(outcome) == 0:
        msg(tag, " No outcome rows after aggregate-row filter — skipping.")
        return None

    # --- E3. Persons -----------------------------------------------------------
    pop = merged_data.merge(age_lookups[age_lkp_key], on="age", how="inner")
    pop = pop[pop["age_grp"].notna() & pop[base_col].notna() & pop[delta_col].notna()]
    pop = pop.assign(x_base=pop[base_col], x_delta=pop[delta_col])   # reference conc. (0 for burden), Δx

    pop = apply_min_age(pop, otcm, age_lookups[age_lkp_key], tag)

    n_chars = {"tract": 11, "county": 5, "state": 2}.get(geolvl)
    if n_chars is None:
        stop(f"{tag} Unknown geolevl: {geolvl}")
    pop = pop.assign(rate_geoid=pop["geoid"].str[:n_chars])

    if "sex_grp" in active_strata and "sex_grp" not in pop.columns:
        pop = pop.rename(columns={"sex": "sex_grp"})
    if "race_grp" in active_strata and "race_grp" not in pop.columns:
        pop = pop.rename(columns={"race": "race_grp"})

    if len(pop) == 0:
        msg(tag, " No persons matched age lookup — skipping.")
        return None

    if not is_burden:
        n_neg = int((pop["x_base"] < 0).sum())
        if n_neg > 0:
            warn(f"{tag} {n_neg:,} persons have a negative reference concentration.")

    # --- E3b. Distinct (cell, x_ref, Δx) rows ----------------------------------
    n_persons = len(pop)
    exp_rows = pop.groupby(group_cols + ["x_base", "x_delta"], sort=True, dropna=False).size() \
        .reset_index(name="n")
    del pop

    msg(f"{tag} {n_persons:,} persons -> {len(exp_rows):,} distinct cell × exposure rows "
        f"({100 * len(exp_rows) / n_persons:.1f}%).")

    e = exp_rows.assign(nxb=exp_rows["n"] * exp_rows["x_base"], nxd=exp_rows["n"] * exp_rows["x_delta"])
    pop_cells = e.groupby(group_cols, sort=True, dropna=False).agg(P=("n", "sum"), sb=("nxb", "sum"),
                                                                    sd=("nxd", "sum")).reset_index()
    pop_cells["x_base"] = pop_cells.pop("sb") / pop_cells["P"]         # cell means, for reporting only
    pop_cells["x_delta"] = pop_cells.pop("sd") / pop_cells["P"]

    # --- E4. Join baseline rates on rate_geoid --------------------------------
    rate_cols = ["mx", "mx_lower", "mx_upper", "q_flag", "outcome_year"] + \
        (["imputed_from"] if "imputed_from" in outcome.columns else [])
    outcome_slim = outcome.rename(columns={"geoid": "rate_geoid", "year": "outcome_year"})[rate_keys + rate_cols]

    n_dup = int((outcome_slim.groupby(rate_keys, dropna=False).size() > 1).sum())
    if n_dup > 0:
        warn(f"{tag} {n_dup} duplicated rate keys — join will fan out.")

    pop_cells = pop_cells.merge(outcome_slim, on=rate_keys, how="left")
    pop_cells["rate_fallback"] = False

    # --- E4b. Race fallback: unmatched race → "Total" rate --------------------
    fb_cols = [k for k in rate_keys if k != "race_grp"]

    if "race_grp" in active_strata and pop_cells["mx"].isna().any():
        unmatched = pop_cells["mx"].isna().to_numpy()
        msg(f"{tag} {int(pop_cells.loc[unmatched, 'P'].sum()):,} persons in unmatched race — assigning 'Total' rate.")

        fallback = outcome[outcome["race_grp"] == "Total"] \
            .rename(columns={"geoid": "rate_geoid", "year": "outcome_year"})[fb_cols + rate_cols]

        n_dup_fb = int((fallback.groupby(fb_cols, dropna=False).size() > 1).sum())
        if n_dup_fb > 0:
            warn(f"{tag} {n_dup_fb} duplicated fallback keys.")

        filled = pop_cells[unmatched].drop(columns=rate_cols).merge(fallback, on=fb_cols, how="left")
        filled["rate_fallback"] = True
        pop_cells = pd.concat([pop_cells[~unmatched], filled], ignore_index=True)

    # --- E4c. Drop cells with no baseline rate --------------------------------
    P_before = pop_cells["P"].sum()
    pop_cells = pop_cells[pop_cells["mx"].notna()].reset_index(drop=True)
    P_excl = P_before - pop_cells["P"].sum()

    if P_excl > 0:
        msg(f"{tag} {int(P_excl):,} persons ({100 * P_excl / P_before:.1f}%) dropped — no matching baseline rate.")
    if len(pop_cells) == 0:
        return None

    main_key = _key_paste(pop_cells, rate_keys)
    fb_key = _key_paste(pop_cells, fb_cols) + "|Total"
    pop_cells["rate_key"] = np.where(pop_cells["rate_fallback"], fb_key, main_key)
    pop_cells["tract"] = pop_cells["geoid"].str[:11]
    pop_cells["county"] = pop_cells["geoid"].str[:5]

    # --- E4d. Link exposure rows to cells; order rows by cell ------------------
    pop_cells = pop_cells.sort_values("geoid", kind="stable").reset_index(drop=True)   # each geoid consecutive
    n_cells = len(pop_cells)
    pop_cells["cell_id"] = np.arange(1, n_cells + 1)

    exp_rows = exp_rows.merge(pop_cells[group_cols + ["cell_id"]], on=group_cols, how="inner")
    exp_rows = exp_rows[["cell_id", "x_base", "x_delta", "n"]].sort_values("cell_id", kind="stable") \
        .reset_index(drop=True)

    rows_per_cell = np.bincount(exp_rows["cell_id"].to_numpy() - 1, minlength=n_cells)
    assert (rows_per_cell > 0).all(), "Every cell needs at least one exposure row"
    assert exp_rows["n"].sum() == pop_cells["P"].sum(), "Persons lost linking exposure rows to cells"

    cell_start = np.concatenate([[0], np.cumsum(rows_per_cell)[:-1]])   # first exposure row of each cell (0-based)
    x_b = exp_rows["x_base"].to_numpy(float)
    x_d = exp_rows["x_delta"].to_numpy(float)
    nn_all = exp_rows["n"].to_numpy(float)

    # Person-level point estimates (central β, central rate): Σ_i AF_i per cell
    b0 = rr_row["beta_central"]
    S_ref_c = np.add.reduceat(nn_all * (1 - np.exp(-b0 * x_b)), cell_start)
    S_dy_c = np.add.reduceat(nn_all * (1 - np.exp(-b0 * x_d)), cell_start)
    mx_cell = pop_cells["mx"].to_numpy(float)
    y_pt_cell = mx_cell * S_dy_c      # ΔY point estimate per cell
    ar_pt_cell = mx_cell * S_ref_c    # B_ref point estimate per cell (0 for burden)

    # --- E5. Monte Carlo: shared, paired draws ---------------------------------
    # RNG order: β first, then rate z-draws (as in R)
    rng = RRandom(run_seed(run_id, rr_row["exposure"]))
    se_beta = (rr_row["beta_upper"] - rr_row["beta_lower"]) / (2 * 1.96)
    beta_draws = rng.rnorm(n_sim, rr_row["beta_central"], se_beta)

    if (beta_draws <= 0).any():
        msg(f"{tag} {100 * (beta_draws <= 0).mean():.1f}% of beta draws are <= 0 "
            "(RR lower bound near/below 1); kept.")

    rate_codes, uniq_keys = pd.factorize(pop_cells["rate_key"], sort=False)   # match(x, unique(x))
    first_row = pd.Series(np.arange(n_cells)).groupby(rate_codes).first().to_numpy()
    rates = pop_cells.iloc[first_row].reset_index(drop=True)                   # same order as unique()
    n_rates = len(rates)

    mx_r = rates["mx"].to_numpy(float)
    lo_r = rates["mx_lower"].to_numpy(float)
    hi_r = rates["mx_upper"].to_numpy(float)
    has_ci = ~np.isnan(lo_r) & ~np.isnan(hi_r) & (mx_r > 0) & (lo_r > 0) & (hi_r > 0)
    if (~has_ci).any():
        msg(f"{tag} {int((~has_ci).sum())} of {n_rates} baseline-rate cells have no CI — RR uncertainty only.")

    with np.errstate(divide="ignore", invalid="ignore"):
        log_mean = np.where(mx_r > 0, np.log(np.where(mx_r > 0, mx_r, 1)), 0.0)
        log_sd = np.where(has_ci, (np.log(np.where(has_ci, hi_r, 1)) - np.log(np.where(has_ci, lo_r, 1)))
                          / (2 * 1.96), 0.0)

    draw_key = make_draw_keys(rates)
    dk_idx, dk_uniq = pd.factorize(pd.Series(draw_key), sort=False)
    n_dk = len(dk_uniq)
    if n_dk < n_rates:
        vc = pd.Series(draw_key).value_counts()
        msg(f"{tag} {int(vc[vc > 1].sum())} imputed baseline-rate cells share {int((vc > 1).sum())} draw group(s).")
    # matrix(rnorm(n_dk * n_sim), nrow = n_dk): filled column by column
    z_draws = rng.rnorm(n_dk * n_sim).reshape(n_sim, n_dk).T
    rate_draws = np.exp(log_mean[:, None] + log_sd[:, None] * z_draws[dk_idx, :])   # n_rates × n_sim
    rate_draws[mx_r == 0, :] = 0

    cand = ["age_grp", "geoid", "tract", "county", "rate_geoid", "race_grp", "sex_grp"]
    group_vars = [v for v in cand if v in pop_cells.columns]
    if analysis_geo == "tract":
        group_vars = [v for v in group_vars if v != "tract"]       # tract = geoid
    if geolvl == "tract":
        group_vars = [v for v in group_vars if v != "rate_geoid"]
    group_vars = [v for v in group_vars if pop_cells[v].nunique(dropna=False) >= 2]

    # The analysis geography (geoid) is summarised chunk by chunk ("streamed");
    # every other grouping is accumulated across chunks.
    stream_geo = "geoid" in group_vars
    acc_vars = [v for v in group_vars if v != "geoid"]

    levels_list = {v: sorted(pd.unique(pop_cells[v])) for v in acc_vars}
    codes_list = {v: pd.Index(levels_list[v]).get_indexer(pop_cells[v]) for v in acc_vars}
    acc_y = {v: np.zeros((len(levels_list[v]), n_sim)) for v in acc_vars}
    acc_tot = {v: np.zeros((len(levels_list[v]), n_sim)) for v in acc_vars}   # all baseline cases, m × P
    acc_ar = {v: np.zeros((len(levels_list[v]), n_sim)) for v in acc_vars}    # B_ref
    sum_y = np.zeros(n_sim)
    sum_tot = np.zeros(n_sim)
    sum_ar = np.zeros(n_sim)
    cell_q = np.full((n_cells, 3), np.nan)
    geo_parts = []

    # Point estimates by geoid (needed while streaming)
    P_cell = pop_cells["P"].to_numpy(float)
    xd_cell = pop_cells["x_delta"].to_numpy(float)
    geo_tbl = pd.DataFrame({"geoid": pop_cells["geoid"], "P": P_cell, "y": y_pt_cell, "ar": ar_pt_cell,
                            "pdx": P_cell * xd_cell}).groupby("geoid", sort=True).sum()
    P_geo, ypt_geo, arpt_geo = geo_tbl["P"], geo_tbl["y"], geo_tbl["ar"]
    dx_geo = geo_tbl["pdx"] / geo_tbl["P"]

    # Chunks of whole geoids (all their cells), about chunk_rows exposure rows each
    geo_idx, _ = pd.factorize(pop_cells["geoid"], sort=False)
    geo_rows = np.bincount(geo_idx, weights=rows_per_cell).astype(np.int64)
    geo_start = np.cumsum(geo_rows) - geo_rows
    cell_chunk = (geo_start // chunk_rows)[geo_idx]
    row_end = np.cumsum(rows_per_cell)          # exclusive, 0-based

    for ch_val in np.unique(cell_chunk):
        ch = np.flatnonzero(cell_chunk == ch_val)
        r0, r1 = cell_start[ch[0]], row_end[ch[-1]]
        nn = nn_all[r0:r1]
        starts = cell_start[ch] - r0

        # Σ_i n_i × AF_i per cell and draw (exact, person-level), same β per draw
        S_dy = np.add.reduceat(nn[:, None] * (1 - np.exp(-np.outer(x_d[r0:r1], beta_draws))), starts, axis=0)

        rd = rate_draws[rate_codes[ch], :]
        tot_m = P_cell[ch][:, None] * rd           # all baseline cases
        y_m = rd * S_dy                            # ΔY
        if is_burden:
            ar_m = np.zeros_like(y_m)              # B_ref = 0 at the counterfactual
        else:
            S_ar = np.add.reduceat(nn[:, None] * (1 - np.exp(-np.outer(x_b[r0:r1], beta_draws))), starts, axis=0)
            ar_m = rd * S_ar                       # B_ref
            del S_ar
        del S_dy

        if write_cells:
            cell_q[ch, :] = row_q3(y_m)
        sum_y += y_m.sum(axis=0)
        sum_tot += tot_m.sum(axis=0)
        sum_ar += ar_m.sum(axis=0)

        for v in acc_vars:
            cd = codes_list[v][ch]
            L = len(levels_list[v])
            acc_y[v] += group_sum(y_m, cd, L)
            acc_tot[v] += group_sum(tot_m, cd, L)
            acc_ar[v] += group_sum(ar_m, cd, L)

        # Every geoid in this chunk is complete here, so summarise it now
        if stream_geo:
            g = pop_cells["geoid"].to_numpy()[ch]
            lv, gcode = np.unique(g, return_inverse=True)
            ry = group_sum(y_m, gcode, len(lv))
            rt = group_sum(tot_m, gcode, len(lv))
            ra = group_sum(ar_m, gcode, len(lv))
            part = summ_mat(ry, rt, ra, P_geo[lv].to_numpy(), ypt_geo[lv].to_numpy(),
                            arpt_geo[lv].to_numpy(), dx_geo[lv].to_numpy())
            part.insert(0, "geoid", lv)
            geo_parts.append(part)

    # --- E6. Outputs -----------------------------------------------------------
    meta = {**comp_meta,
            "run_id": run_id,
            "run_label": label,
            "otcm_nm": otcm,
            "rate_source": rate_src,      # baseline-rate data source
            "geolevl": geolvl,            # geography of the baseline rate
            "strata_used": strata_used,
            "pollutant": pollutant,
            "rr_key": rr_row["exposure"],
            "counterfactual": counterfactuals[pollutant] if is_burden else np.nan,
            "q_flags": ",".join(str(q) for q in q_keep),
            "n_sim": n_sim,
            "analysis_geo": analysis_geo}

    def with_meta(df):
        m = pd.DataFrame({k: [v] * len(df) for k, v in meta.items()})
        return pd.concat([m, df.reset_index(drop=True)], axis=1)

    y_tot_cell = mx_cell * P_cell   # all baseline cases per cell

    cells = None
    if write_cells:
        cells = pop_cells.drop(columns=["rate_key", "cell_id"]).copy()
        cells["y_total_central"] = y_tot_cell                 # all baseline cases
        cells["af_ref_central"] = S_ref_c / P_cell            # person-averaged AF, reference
        cells["af_delta_central"] = S_dy_c / P_cell           # person-averaged AF of Δx
        cells["attrib_ref_pt"] = ar_pt_cell                   # B_ref (person-level)
        cells["y_central"] = y_pt_cell                        # ΔY point estimate (person-level)
        cells["y_lower"] = cell_q[:, 0]
        cells["y_upper"] = cell_q[:, 2]
        cells = with_meta(cells)

    def group_ui(v):
        if v not in group_vars:
            return None
        if v == "geoid":
            g = pd.concat(geo_parts, ignore_index=True).sort_values("geoid", kind="stable")
            return with_meta(g)
        lv = levels_list[v]
        t = pd.DataFrame({"k": pop_cells[v], "P": P_cell, "y": y_pt_cell, "ar": ar_pt_cell,
                          "pdx": P_cell * xd_cell}).groupby("k").sum().reindex(lv)
        out = summ_mat(acc_y[v], acc_tot[v], acc_ar[v], t["P"].to_numpy(), t["y"].to_numpy(),
                       t["ar"].to_numpy(), (t["pdx"] / t["P"]).to_numpy())
        out.insert(0, v, lv)
        return with_meta(out)

    y_pt = y_pt_cell.sum()
    ar_pt = ar_pt_cell.sum()

    total_ui = with_meta(summ_mat(sum_y[None, :], sum_tot[None, :], sum_ar[None, :],
                                  [P_cell.sum()], [y_pt], [ar_pt], [(P_cell * xd_cell).sum() / P_cell.sum()]))
    total_ui["pct_pop_excluded"] = 100 * P_excl / P_before

    t0 = total_ui.iloc[0]
    msg(f"{tag} ΔY point estimate: {y_pt:.3f} | median {t0['y_central']:.3f} "
        f"({t0['y_lower']:.3f}, {t0['y_upper']:.3f}).")

    return {
        "cells": cells,
        "total_ui": total_ui,
        "age_ui": group_ui("age_grp"),
        "geo_ui": group_ui("geoid"),          # analysis geography (tract, block group or block)
        "tract_ui": group_ui("tract"),        # block-group and block analyses only
        "county_ui": group_ui("county"),
        "rate_geo_ui": group_ui("rate_geoid"),
        "race_ui": group_ui("race_grp"),
        "sex_ui": group_ui("sex_grp"),
    }


# =============================================================================
# F. Loading (from the prep folder)
# =============================================================================


def find_prep_dir(prep_dir):
    """Prep folder: the one named, or the newest complete prep_* folder"""
    import re
    root = cfg["paths"]["processed"]
    if prep_dir is None:
        d = [p for p in (root.iterdir() if root.is_dir() else [])
             if p.is_dir() and re.fullmatch(r"prep_\d{8}_\d{6}", p.name) and (p / "manifest.csv").exists()]
        if not d:
            stop(f"No complete prep folder (with manifest.csv) in {root}")
        d = sorted(d)[-1]
    else:
        d = Path(prep_dir) if Path(prep_dir).is_dir() else root / prep_dir
    for f in ("manifest.csv", "population.parquet", "population_qa.csv"):
        if not (d / f).exists():
            stop(f"{f} not found in prep folder {d}")
    msg("Prep folder: ", d)
    return d


def load_prep_population(prep_dir):
    """Population rows, sorted by ind_id. The analysis geoid is the first
    analysis_geo_len characters of the prep geoid (usually a block)."""
    global prep_geoids
    qa = read_csv(prep_dir / "population_qa.csv")
    prep_geo = qa["prep_geo"].iloc[0] if "prep_geo" in qa.columns else qa["analysis_geo"].iloc[0]  # older preps
    if C.geoid_nchar[prep_geo] < C.analysis_geo_len:
        stop(f"Prep folder is at {prep_geo} level, coarser than analysis_geo = \"{analysis_geo}\" in config.py. "
             "Re-run prepare_exposure_population.py with prep_geo = \"block\".")

    pop = pd.read_parquet(prep_dir / "population.parquet", columns=["ind_id", "geoid", "age", "sex", "race"])
    pop["geoid"] = pop["geoid"].astype(str)
    pop["age"] = pop["age"].astype(float)
    if pop["ind_id"].duplicated().any():
        stop("Duplicated ind_id values in population.parquet")
    if (pop["geoid"].str.len() != C.geoid_nchar[prep_geo]).any():
        stop(f"Some geoids in population.parquet are not {prep_geo} GEOIDs.")

    prep_geoids = pop["geoid"].to_numpy()
    pop["geoid"] = geo.geo_parent(pop["geoid"], analysis_geo).to_numpy()
    msg(f"Prep geography: {prep_geo} -> analysis geography: {analysis_geo}")
    return pop


def read_prep_exposure(src, scenario, pop):
    """Pollutant columns for one scenario × source, checked against the population rows"""
    f = manifest.loc[(manifest["scenario"] == scenario) & (manifest["source"] == src), "file"]
    if len(f) != 1:
        stop(f"Expected one manifest row for source '{src}' in scenario '{scenario}', found {len(f)}.")
    path = prep_dir / f.iloc[0]
    if not path.exists():
        stop(f"Exposure file not found: {path}")

    e = pd.read_parquet(path, columns=["ind_id", "geoid"] + pollutants)
    if len(e) != len(pop) or not np.array_equal(e["ind_id"].to_numpy(), pop["ind_id"].to_numpy()):
        stop(f"{f.iloc[0]}: persons do not match population.parquet.")
    if not np.array_equal(e["geoid"].astype(str).to_numpy(), prep_geoids):
        stop(f"{f.iloc[0]}: geoids do not match population.parquet.")
    return e


def load_comparison(comp_row, pop):
    """Population + base<p> (reference concentration) and delta<p> (Δx) per pollutant.
    Burden (reference = counterfactual): base = 0, delta = max(test − cf, 0)."""
    tst = read_prep_exposure(comp_row["source"], comp_row["test"], pop)
    pop = pop.copy()
    if comp_row["analysis"] == "burden":
        for p in pollutants:
            pop[f"base{p}"] = 0.0
            pop[f"delta{p}"] = np.maximum(tst[p].to_numpy(float) - counterfactuals[p], 0)
    else:
        ref = read_prep_exposure(comp_row["source"], comp_row["reference"], pop)
        for p in pollutants:
            pop[f"base{p}"] = ref[p].to_numpy(float)
            pop[f"delta{p}"] = tst[p].to_numpy(float) - ref[p].to_numpy(float)
    if all((pop[f"delta{p}"].dropna() == 0).all() for p in pollutants):
        msg(f"{comp_row['source']}: {comp_row['reference']} and {comp_row['test']} give all-zero Δx.")
    return pop


# =============================================================================
# G. Run every run_spec × pollutant for one comparison × source; write outputs
# =============================================================================


def write_if(x, path):
    if x is not None and len(x) > 0:
        write_csv(x, path)


def bind(results, part):
    xs = [r[part] for r in results.values() if r[part] is not None]
    return pd.concat(xs, ignore_index=True) if xs else None


def run_comparison(cmp, comp_row):
    is_burden = comp_row["analysis"] == "burden"
    comp_meta = {
        "analysis": comp_row["analysis"],
        "comparison": comp_row["comparison"],
        "source": comp_row["source"],       # pollutant source (exposure file)
        "reference": comp_row["reference"],
        "test": comp_row["test"],
    }

    msg(f"\n################ {comp_row['analysis'].upper()} | {comp_row['source']}: "
        f"{comp_row['reference']} -> {comp_row['test']} ################")

    results = {}
    for run_row in run_specs:
        msg(f"\n=== {comp_row['comparison']} | {comp_row['source']} | {run_row['run_id']}: {run_row['label']} ===")
        for p in pollutants:
            rr = rr_table[(rr_table["otcm_nm"] == run_row["otcm_nm"]) & (rr_table["exposure"] == rr_keys[p])]
            if len(rr) == 0:
                msg(f"  [{run_row['run_id']} | {p}] No RR — skipping.")
                continue
            res = run_hia_person(cmp, run_row, rr.iloc[0], p, comp_meta, is_burden, n_sim, chunk_rows)
            if res is not None:
                results[f"{run_row['run_id']}_{p}"] = res

    if not results:
        msg("No results for this comparison.")
        return None

    totals = bind(results, "total_ui").sort_values(["otcm_nm", "pollutant", "run_id"], kind="stable") \
        .reset_index(drop=True)

    # Side-by-side by pollutant — deliberately NOT summed across pollutants
    if is_burden:
        est = [f"{fmt_num(a, '.2f')} ({fmt_num(b, '.2f')}, {fmt_num(c, '.2f')}) | PAF {fmt_num(d, '.2f')}%"
               for a, b, c, d in zip(totals["y_central"], totals["y_lower"], totals["y_upper"], totals["pct_of_cases"])]
    else:
        est = [f"{fmt_num(a, '.2f')} ({fmt_num(b, '.2f')}, {fmt_num(c, '.2f')}) | {fmt_num(d, '+.1f')}%"
               for a, b, c, d in zip(totals["y_central"], totals["y_lower"], totals["y_upper"],
                                     totals["pct_change_attrib"])]
    tw = totals[["run_id", "run_label", "otcm_nm", "rr_key"]].assign(est=est)
    id_cols = ["run_id", "run_label", "otcm_nm"]
    rr_order = list(pd.unique(tw["rr_key"]))
    totals_wide = tw.pivot(index=id_cols, columns="rr_key", values="est")
    ids = tw[id_cols].drop_duplicates()
    totals_wide = totals_wide.reindex(pd.MultiIndex.from_frame(ids))[rr_order].reset_index()
    totals_wide.columns.name = None

    msg(f"\n=== {comp_row['analysis']} | {comp_row['source']}: "
        f"{'attributable cases' if is_burden else 'change in attributable cases'}, "
        f"{comp_row['reference']} -> {comp_row['test']} (median, 95% UI | "
        f"{'% of cases' if is_burden else '% change in attributable burden'}) ===")
    with pd.option_context("display.width", 250, "display.max_columns", 50, "display.max_colwidth", 80):
        print(totals_wide.to_string(index=False), flush=True)

    sub_dir = out_dir / comp_row["comparison"] / comp_row["source"]
    sub_dir.mkdir(parents=True, exist_ok=True)

    if write_cells:
        write_if(bind(results, "cells"), sub_dir / "cells_long.csv")
    write_if(totals, sub_dir / "totals.csv")
    write_if(totals_wide, sub_dir / "totals_wide.csv")
    for g in ("age", "geo", "tract", "county", "rate_geo", "race", "sex"):
        write_if(bind(results, f"{g}_ui"), sub_dir / f"by_{g}.csv")

    msg("Outputs written to ", sub_dir)
    return totals


# =============================================================================
# H. Comparisons to run (project config, checked against the manifest)
# =============================================================================

prep_dir = find_prep_dir(prep_dir_arg)
manifest = read_csv(prep_dir / "manifest.csv", dtype={"scenario": str, "source": str, "file": str})

if not cfg["comparisons"]:
    stop(f"No comparisons in config/projects/{project}.yml (setting `comparisons`).")
comparison_pairs = pd.DataFrame(cfg["comparisons"]).astype(str)
if not {"reference", "test"} <= set(comparison_pairs.columns):
    stop("`comparisons` needs columns reference and test.")

if cf_name in set(manifest["scenario"]):
    stop(f"A scenario is named '{cf_name}', which is reserved for burden analyses.")
if (comparison_pairs["test"] == cf_name).any():
    stop(f"'{cf_name}' can only be a reference, not a test.")
if (comparison_pairs["reference"] == comparison_pairs["test"]).any():
    stop("A comparison has the same reference and test.")
if (comparison_pairs["reference"] + " " + comparison_pairs["test"]).duplicated().any():
    stop("A comparison is listed twice.")

wanted = [s for s in comparison_pairs["reference"] if s != cf_name] + list(comparison_pairs["test"])
unknown_sc = sorted(set(wanted) - set(manifest["scenario"]), key=wanted.index)
if unknown_sc:
    stop(f"Scenario(s) not in the prep manifest: {', '.join(unknown_sc)}"
         f"\n  Scenarios available: {', '.join(pd.unique(manifest['scenario']))}")

hia_sources = list(pd.unique(manifest["source"])) if cfg["hia_sources"] is None else list(cfg["hia_sources"])
unknown_src = [s for s in hia_sources if s not in set(manifest["source"])]
if unknown_src:
    stop("Source(s) not in the prep manifest: " + ", ".join(unknown_src))

have = set(zip(manifest["scenario"], manifest["source"]))
comparisons = pd.DataFrame([{**r, "source": s} for r in comparison_pairs.to_dict("records") for s in hia_sources])
comparisons["analysis"] = np.where(comparisons["reference"] == cf_name, "burden", "impact")
comparisons["comparison"] = comparisons["reference"] + "_vs_" + comparisons["test"]
comparisons["available"] = [
    (a == "burden" or (ref, s) in have) and (t, s) in have
    for a, ref, t, s in zip(comparisons["analysis"], comparisons["reference"], comparisons["test"],
                            comparisons["source"])]

if (~comparisons["available"]).any():
    na = comparisons[~comparisons["available"]]
    msg("Skipped — source missing from a scenario: " + ", ".join(na["comparison"] + "/" + na["source"]))
comparisons = comparisons[comparisons["available"]].drop(columns="available").reset_index(drop=True)
if len(comparisons) == 0:
    stop("No comparisons to run.")

msg("Comparisons to run (Δx = test - reference; burden: test - counterfactual):")
print(comparisons.groupby(["analysis", "reference", "test"]).size().reset_index(name="n_sources")
      .to_string(index=False), flush=True)

out_dir = cfg["paths"]["results"] / f"{script_name}_{analysis_geo}_{hia_timestamp}"
out_dir.mkdir(parents=True, exist_ok=True)
with open(out_dir / "hia_config.json", "w", encoding="utf-8") as fh:
    json.dump({"project_config": {**{k: v for k, v in cfg.items() if k != "paths"},
                                  "paths": {k: str(v) for k, v in cfg["paths"].items()}},
               "hia_timestamp": hia_timestamp, "prep_dir": str(prep_dir), "analysis_geo": analysis_geo,
               "comparisons_run": comparisons.to_dict("records"), "rr_keys": rr_keys,
               "counterfactuals": counterfactuals, "n_sim": n_sim, "seed": seed,
               "run_specs": run_specs, "rr_table": rr_table.to_dict("records")}, fh, indent=2)

# =============================================================================
# I. Execute
# =============================================================================

pop = load_prep_population(prep_dir)
msg(f"Population: {len(pop):,} persons | analysis geography: {analysis_geo} ({pop['geoid'].nunique():,} units)")

all_totals = {}
for _, comp_row in comparisons.iterrows():
    cmp = load_comparison(comp_row, pop)
    all_totals[f"{comp_row['comparison']}/{comp_row['source']}"] = run_comparison(cmp, comp_row)
    del cmp

# =============================================================================
# J. Cross-comparison summary and checks
# =============================================================================

summary_all = pd.concat([t for t in all_totals.values() if t is not None], ignore_index=True)
write_csv(summary_all, out_dir / "totals_all.csv")

msg("\n=== Cases by comparison (median, 95% UI): burden = attributable, impact = change ===")
s = summary_all.assign(est=[f"{fmt_num(a, '.2f')} ({fmt_num(b, '.2f')}, {fmt_num(c, '.2f')})"
                            for a, b, c in zip(summary_all["y_central"], summary_all["y_lower"],
                                               summary_all["y_upper"])])
wide = s.pivot_table(index=["source", "run_id", "otcm_nm", "rr_key"], columns="comparison", values="est",
                     aggfunc="first", sort=False)
with pd.option_context("display.width", 250, "display.max_columns", 50, "display.max_rows", 10_000):
    print(wide[list(pd.unique(s["comparison"]))].reset_index().to_string(index=False), flush=True)

# Burden of scenario S should equal attrib_ref of every "S -> X" impact
# comparison (same seeds and draws), when the counterfactuals are all 0.
if all(v == 0 for v in counterfactuals.values()) and {"burden", "impact"} <= set(summary_all["analysis"]):
    burden_pts = summary_all[summary_all["analysis"] == "burden"][["source", "test", "run_id", "rr_key",
                                                                   "y_central_pt"]] \
        .rename(columns={"test": "scenario", "y_central_pt": "burden_pt"})
    impact_pts = summary_all[summary_all["analysis"] == "impact"][["source", "reference", "run_id", "rr_key",
                                                                   "attrib_ref_pt"]] \
        .rename(columns={"reference": "scenario", "attrib_ref_pt": "impact_pt"})
    xc = impact_pts.merge(burden_pts, on=["source", "scenario", "run_id", "rr_key"])
    if len(xc):
        with np.errstate(divide="ignore", invalid="ignore"):
            pct = 100 * (xc["impact_pt"] - xc["burden_pt"]) / xc["burden_pt"].abs()
        worst = pct.abs().max()
        msg(f"\nCross-check burden vs impact attrib_ref: {len(xc)} pairs, max |diff| {worst:.2g}%.")
        if worst > 1e-6:
            warn("Burden and impact attrib_ref differ — check which persons are kept (missing "
                 "concentrations in one scenario drop persons from the impact analysis).")

# Identical results for different tests (same reference and source) usually
# mean the same input was used twice
sg = summary_all.sort_values(["run_id", "pollutant"], kind="stable") \
    .groupby(["reference", "test", "source"], sort=True)["y_central_pt"] \
    .apply(lambda v: "|".join(format(x, ".10g") for x in v)).reset_index(name="sig")
dup = sg[sg.duplicated(["reference", "source", "sig"], keep=False)]
if len(dup):
    warn("Comparisons with identical results (check input files): "
         + ", ".join(f"{a}: {b} -> {c}" for a, b, c in zip(dup["source"], dup["reference"], dup["test"])))

msg(f"\nDone. {len(all_totals)} comparison x source sets written to {out_dir}")
