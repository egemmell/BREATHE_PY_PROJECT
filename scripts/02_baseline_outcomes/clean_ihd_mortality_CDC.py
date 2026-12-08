"""
clean_ihd_mortality_CDC.py — clean 2019 CDC WONDER IHD mortality rates
(Python port of clean_ihd_mortality_CDC.R)

State and county rates by age, sex and race/ethnicity. Suppressed county
cells are imputed from the nearest California counties (centroid distance)
in the same demographic stratum.

Sources: CDC WONDER Underlying Cause of Death 1999-2020, 2019, ICD-10 I20-I25,
Ten-Year Age Groups, Show Suppressed and Show Zero Values on. One export per
row of `files` (section A); county exports cover ALL California counties.

q_flag (pipeline-wide convention):
  0 = reliable estimate, reported as-is
  1 = includes suppressed fragments (underlying count 1-9) and the minimum
      possible count is < 20. A suppressed fragment's rate is imputed as the
      pooled rate (total deaths / total population) of the impute_k_neighbours
      (default 3) nearest California counties with an observed count in the
      same stratum (age x sex x race x Hispanic origin). Fallbacks, in order
      (recorded in impute_src):
        a. nearest counties, same stratum
        b. California, same stratum (if no county has a rate)
        c. midpoint of 1-9 (no rate anywhere; also used for state cells)
      The imputed count (rate x population) is limited to 1-9.
  2 = low/unstable count (< 20 deaths), observed rate retained
  3 = no estimate exists at this geography under any reliability tier

Rates and 95% CIs are computed from counts and population estimates:
  - observed fragment: Poisson variance = count
  - imputed fragment:  variance = (SE of the pooled rate x population)^2
  - midpoint fallback: variance of a uniform count on 1-9
  - groups sum counts and variances across fragments. A group with no imputed
    fragment gets an exact Poisson CI; a group with imputed fragments gets a
    log-scale CI, mx x exp(+/- 1.96 x SE/count).

Deaths with Hispanic origin "Not Stated" are counted as non-Hispanic in their
stated race group: they add to that group's deaths but not its population.
"Not Stated" cells' rates are expressed per non-Hispanic person of the same
race (pop_lambda).

Race/ethnicity: output race_grp uses config.race_labels. Each group comes
from the file that gives it with the least suppression (`role`):
  Hispanic (any race):   the Hispanic cell of the Hispanic-origin-only file
  non-Hispanic races:    race x Not Hispanic + race x Not Stated cells of the
                         race x Hispanic-origin file
  Total:                 files not split by race or Hispanic origin

Geography: SFBA counties and California. Other California counties are used
as imputation neighbours only. Units: deaths per person per year.
Counts are not written to the output (CDC WONDER data use terms).
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from scipy.stats import chi2  # noqa: E402

import config as C  # noqa: E402
from breathe_hia import geo  # noqa: E402
from breathe_hia.io import msg, warn, stop, read_csv, write_csv, str_pad, show  # noqa: E402
from breathe_hia.outcomes import check_outcome, impute_nearest, county_names  # noqa: E402

# =============================================================================
# A. Settings
# =============================================================================

raw_dir = C.RAW_DIR / "baseline_health_outcomes"
out_file = C.PROCESSED_DIR / "ihd_mortality_county_state_2019_CDC.csv"

# role: which output race/ethnicity groups a file supplies (section E)
#   "total"        files not split by race or Hispanic origin -> Total
#   "hispanic"     split by Hispanic origin only              -> Hispanic
#   "non_hispanic" split by race x Hispanic origin            -> non-Hispanic races
# County age_sex_race_hisp: exported as Female, Male and Both sexes separately
# and combined into one file, so it also holds the both-sexes race rows. Do
# not also list ihd_mortality_county_2019_CDC_age_race_hisp.csv.
files = pd.DataFrame([
    ("ihd_mortality_state_2019_CDC_age.csv", "state", "total"),
    ("ihd_mortality_state_2019_CDC_age_sex.csv", "state", "total"),
    ("ihd_mortality_state_2019_CDC_age_hisp.csv", "state", "hispanic"),
    ("ihd_mortality_state_2019_CDC_age_sex_hisp.csv", "state", "hispanic"),
    ("ihd_mortality_state_2019_CDC_age_race_hisp.csv", "state", "non_hispanic"),
    ("ihd_mortality_state_2019_CDC_age_sex_race.csv", "state", "non_hispanic"),
    ("ihd_mortality_county_2019_CDC_age.csv", "county", "total"),
    ("ihd_mortality_county_2019_CDC_age_sex.csv", "county", "total"),
    ("ihd_mortality_county_2019_CDC_age_hisp.csv", "county", "hispanic"),
    ("ihd_mortality_county_2019_CDC_age_sex_hisp.csv", "county", "hispanic"),
    ("ihd_mortality_county_2019_CDC_age_sex_race_hisp.csv", "county", "non_hispanic"),
], columns=["file", "geolevl", "role"])
assert files["role"].isin(["total", "hispanic", "non_hispanic"]).all(), \
    "files.role must be total, hispanic or non_hispanic"

otcm_nm = "Ischemic heart disease mortality"
yr = "2019"

supp_lo = 1              # WONDER suppresses sub-national counts of 1-9
supp_hi = 9
unreliable_below = 20    # WONDER flags rates on < 20 deaths as unreliable
ns_warn_share = 0.02     # warn if "Not Stated" deaths could exceed this share

hisp_ns = "Not Stated"   # WONDER Hispanic Origin values
hisp_nh = "Not Hispanic or Latino"
hisp_h = "Hispanic or Latino"

geoid_width = {"state": 2, "county": 5}

# WONDER column names -> standard names (first match used)
wonder_cols = {
    "geoid": ["County Code", "State Code"],
    "lctn_nm": ["County", "State"],
    "age_grp": ["Ten-Year Age Groups"],
    "sex_grp": ["Sex"],
    "race_grp": ["Race", "Single Race 6"],
    "hisp_grp": ["Hispanic Origin"],
}
# Value used when a file is not stratified by a dimension.
strata_default = {"age_grp": "All ages", "sex_grp": "Both", "race_grp": "Total", "hisp_grp": "Total"}

# WONDER race -> race_labels. Applied to non-Hispanic fragments only.
wonder_race_map = {
    "White": C.race_labels["White"],
    "Black or African American": C.race_labels["Black"],
    "American Indian or Alaska Native": C.race_labels["AIAN"],
    "Asian or Pacific Islander": C.race_labels["Asian"],
    "Asian": C.race_labels["Asian"],
    "Native Hawaiian or Other Pacific Islander": C.race_labels["Asian"],
}

age_recode = {
    "< 1 year": "< 1", "1-4 years": "1 to 4",
    "5-14 years": "5 to 14", "15-24 years": "15 to 24",
    "25-34 years": "25 to 34", "35-44 years": "35 to 44",
    "45-54 years": "45 to 54", "55-64 years": "55 to 64",
    "65-74 years": "65 to 74", "75-84 years": "75 to 84",
    "85+ years": "85 plus", "All ages": "All ages",
}

# =============================================================================
# B. Helpers
# =============================================================================


def pois_lo(x):
    x = np.asarray(x, float)
    with np.errstate(invalid="ignore"):
        return np.where(x > 0, chi2.ppf(0.025, 2 * x) / 2, 0.0)


def pois_hi(x):
    return chi2.ppf(0.975, 2 * (np.asarray(x, float) + 1)) / 2


def no_pop(p):
    p = np.asarray(p, float)
    return np.isnan(p) | (p <= 0)


def read_wonder(path, geolevl):
    """Read one WONDER export into standard fragment rows"""
    df = read_csv(path, all_str=True)

    # Drop WONDER's Total rows and the notes block (no geoid)
    if "Notes" in df.columns:
        df = df[df["Notes"].isna() | (df["Notes"] != "Total")]

    for nm, cands in wonder_cols.items():
        hit = [c for c in cands if c in df.columns]
        if hit:
            df = df.rename(columns={hit[0]: nm})
    df = df[df["geoid"].notna()]

    for nm, v in strata_default.items():
        if nm not in df.columns:
            df[nm] = v
    if "lctn_nm" not in df.columns:
        df["lctn_nm"] = None

    deaths_obs = pd.to_numeric(df["Deaths"], errors="coerce").astype(float)
    status = np.select([(df["Deaths"] == "Suppressed").fillna(False).to_numpy(), deaths_obs.notna().to_numpy()],
                       ["suppressed", "observed"], default="missing")
    return pd.DataFrame({
        "file": Path(path).name,
        "geoid": str_pad(df["geoid"], geoid_width[geolevl]) if geolevl in geoid_width else df["geoid"],
        "geolevl": geolevl,
        "lctn_nm": df["lctn_nm"].astype(object).str.replace(r" County, [A-Z]{2}$", "", regex=True),
        "age_grp": df["age_grp"].map(lambda a: age_recode.get(a, a)),
        "sex_grp": df["sex_grp"],
        "race_grp": df["race_grp"],
        "hisp_grp": df["hisp_grp"],
        "Population": pd.to_numeric(df["Population"], errors="coerce").astype(float),
        "deaths_obs": deaths_obs,
        "status": status,
    }).reset_index(drop=True)


def report_not_stated(frag):
    """Share of deaths with Hispanic origin "Not Stated" (bounded, since some are
    suppressed). Returns the per-file summary."""
    f = frag[(frag["age_grp"] != "Not Stated") & frag["age_grp"].notna() & (frag["hisp_grp"] != "Total")
             & frag["hisp_grp"].notna()].copy()
    if len(f) == 0:
        return pd.DataFrame(columns=["file", "ns_share_min", "ns_share_max"])
    f["ns"] = f["hisp_grp"] == "Not Stated"
    f["n_supp"] = f["status"] == "suppressed"
    s = f.groupby(["file", "ns"]).agg(obs=("deaths_obs", "sum"), n_supp=("n_supp", "sum")).reset_index()
    s["lo"] = s["obs"] + supp_lo * s["n_supp"]
    s["hi"] = s["obs"] + supp_hi * s["n_supp"]
    w = s.pivot(index="file", columns="ns", values=["lo", "hi"]).fillna(0)
    get = lambda v, b: w[(v, b)] if (v, b) in w.columns else 0.0  # noqa: E731
    out = pd.DataFrame({
        "file": w.index,
        "ns_share_min": get("lo", True) / (get("lo", True) + get("hi", False)),
        "ns_share_max": get("hi", True) / (get("hi", True) + get("lo", False)),
    })
    return out.reset_index(drop=True)


def select_obj(conds, choices):
    """case_when() for text: first true condition wins; NA (None) otherwise."""
    n = len(np.asarray(conds[0]))
    out = np.full(n, None, dtype=object)
    done = np.zeros(n, dtype=bool)
    for c, v in zip(conds, choices):
        c = np.asarray(pd.Series(c).fillna(False), dtype=bool) & ~done
        vals = np.asarray(v, dtype=object) if np.ndim(v) else np.full(n, v, dtype=object)
        out[c] = vals[c]
        done |= c
    return pd.Series(out).where(pd.notna(pd.Series(out)), None).to_numpy(dtype=object)


strata_cols = ["age_grp", "sex_grp", "race_grp", "hisp_grp"]
var_uniform = ((supp_hi - supp_lo + 1) ** 2 - 1) / 12   # variance of a uniform count on 1-9


def impute_ihd(frag):
    """Impute suppressed fragments: nearest California counties in the same
    stratum, else California, else the midpoint of 1-9. Adds deaths_pt,
    deaths_var, deaths_min, impute_src and frag_q to every fragment."""
    frag = frag.copy()
    has_pop = ~no_pop(frag["pop_lambda"])
    obs = (frag["status"] == "observed").to_numpy()
    with np.errstate(divide="ignore", invalid="ignore"):
        frag["mx_obs"] = np.where(obs & has_pop, frag["deaths_obs"] / frag["pop_lambda"], np.nan)
        frag["se_obs"] = np.where(obs & has_pop, np.sqrt(frag["deaths_obs"]) / frag["pop_lambda"], np.nan)
    frag["has_pop"] = has_pop
    need = frag[(frag["status"] == "suppressed") & frag["has_pop"]]

    # a. nearest counties, same stratum
    d = frag[(frag["geolevl"] == "county") & (frag["status"] == "observed") & frag["has_pop"]]
    donors = d[["geoid"] + strata_cols].assign(count=d["deaths_obs"].values, pop=d["pop_lambda"].values)
    nn = impute_nearest(need=need[need["geolevl"] == "county"], donors=donors, by=strata_cols, method="pooled")
    nn["impute_src"] = [f"pooled rate of {n} nearest counties ({nm})"
                        for n, nm in zip(nn["n_nb"], county_names(nn["nb_geoids"]))]

    # b. California, same stratum
    st_don = frag[(frag["geolevl"] == "state") & (frag["geoid"] == C.ca_fips)
                  & (frag["status"] == "observed") & frag["has_pop"]][strata_cols + ["mx_obs", "se_obs"]] \
        .rename(columns={"mx_obs": "mx_imp", "se_obs": "se_imp"})
    st = need[(need["geolevl"] == "county") & ~need["row_id"].isin(nn["row_id"])][["row_id"] + strata_cols] \
        .merge(st_don, on=strata_cols)
    st = st[["row_id", "mx_imp", "se_imp"]].assign(impute_src="California rate, same stratum")

    donors_all = pd.concat([nn[["row_id", "mx_imp", "se_imp", "impute_src"]], st], ignore_index=True)

    f = frag.merge(donors_all, on="row_id", how="left")
    supp = (f["status"] == "suppressed").to_numpy()
    obs = (f["status"] == "observed").to_numpy()
    hp = f["has_pop"].to_numpy(bool)
    imputed = supp & hp & f["mx_imp"].notna().to_numpy()
    midpoint = supp & hp & f["mx_imp"].isna().to_numpy()
    pl = f["pop_lambda"].to_numpy(float)
    dob = f["deaths_obs"].to_numpy(float)
    f["deaths_pt"] = np.select([obs, imputed, midpoint],
                               [dob, np.minimum(np.maximum(f["mx_imp"] * pl, supp_lo), supp_hi),
                                (supp_lo + supp_hi) / 2], default=np.nan)
    f["deaths_var"] = np.select([obs, imputed, midpoint],
                                [dob, (f["se_imp"] * pl) ** 2, var_uniform], default=np.nan)
    f["deaths_min"] = np.select([obs, supp], [dob, supp_lo], default=np.nan)
    f["impute_src"] = select_obj(
        [supp & ~hp, midpoint, imputed],
        ["not imputed (no population)", "midpoint of 1-9 (no rate in any donor)", f["impute_src"]])
    f["frag_q"] = np.select([supp, obs & (dob < unreliable_below), obs], [1, 2, 0], default=3)
    return f.drop(columns=["has_pop", "mx_obs", "se_obs", "mx_imp", "se_imp"])


# =============================================================================
# C. Read all files as fragments
# =============================================================================

parts = []
for file, geolevl, role in files.itertuples(index=False):
    f = raw_dir / file
    if not f.exists():
        stop("WONDER file not found: ", f)
    parts.append(read_wonder(f, geolevl).assign(role=role))
frag_raw = pd.concat(parts, ignore_index=True)

# "Not Stated" Hispanic origin: report share of deaths
ns_share = report_not_stated(frag_raw)
if len(ns_share):
    msg("Deaths with Hispanic origin 'Not Stated' (counted as non-Hispanic), share of deaths:")
    for file, a, b in ns_share.itertuples(index=False):
        msg(f"  {file:<50} {100 * a:.2f}% to {100 * b:.2f}%")
    if (ns_share["ns_share_max"] > ns_warn_share).any():
        warn(f"'Not Stated' deaths may exceed {100 * ns_warn_share:g}% of deaths in at least one file; "
             "counting them as non-Hispanic inflates non-Hispanic rates and understates Hispanic rates.")

# Deaths of unknown age have no denominator and are dropped.
# pop_lambda: the population a cell's rate is expressed per. For "Not Stated"
# cells this is the non-Hispanic population of the same stratum; Population
# is set to 0 so they add deaths, not people, when aggregated.
nh_pop = frag_raw[frag_raw["hisp_grp"] == hisp_nh][["geoid", "geolevl", "age_grp", "sex_grp", "race_grp",
                                                     "Population"]].rename(columns={"Population": "nh_pop"})

frag = frag_raw[(frag_raw["age_grp"] != "Not Stated") & frag_raw["age_grp"].notna()]
frag = frag.merge(nh_pop, on=["geoid", "geolevl", "age_grp", "sex_grp", "race_grp"], how="left")
is_ns = (frag["hisp_grp"] == hisp_ns).to_numpy()
frag["pop_lambda"] = np.where(is_ns, frag["nh_pop"], frag["Population"])
frag["Population"] = np.where(is_ns, 0.0, frag["Population"])
frag = frag.drop(columns="nh_pop").reset_index(drop=True)
frag["row_id"] = np.arange(1, len(frag) + 1)

# Each file must be grouped as its role needs
grouping = frag.groupby(["file", "role"]).agg(
    has_hisp=("hisp_grp", lambda s: s.isin([hisp_h, hisp_nh, hisp_ns]).any()),
    has_race=("race_grp", lambda s: s.isin(list(wonder_race_map)).any())).reset_index()
bad_grp = grouping[(grouping["role"].isin(["hispanic", "non_hispanic"]) & ~grouping["has_hisp"])
                   | ((grouping["role"] == "non_hispanic") & ~grouping["has_race"])]
if len(bad_grp):
    lines = []
    for r in bad_grp.itertuples(index=False):
        why = ("no Hispanic Origin categories" if not r.has_hisp else "") \
            + ("; " if (not r.has_hisp and not r.has_race) else "") \
            + ("no Race categories" if (r.role == "non_hispanic" and not r.has_race) else "")
        lines.append(f"  {r.file} (role {r.role}): {why}")
    stop("WONDER file(s) not grouped as their role needs:\n" + "\n".join(lines)
         + "\n  Re-export with Group By including Hispanic Origin (and Race for race x Hispanic-origin files).")

dups = frag.groupby(["geoid", "geolevl"] + strata_cols, dropna=False).size().reset_index(name="n")
dups = dups[dups["n"] > 1]
if len(dups):
    stop("Duplicate strata across input files:\n" + dups.to_string(index=False))

unk_age = sorted(set(frag["age_grp"].dropna()) - set(age_recode.values()))
if unk_age:
    warn("Age groups not in age_recode: ", ", ".join(unk_age))

# =============================================================================
# D. Impute suppressed fragments from the nearest counties
# =============================================================================

cty_per_file = frag[frag["geolevl"] == "county"].groupby("file")["geoid"].nunique() \
    .reset_index(name="n_counties")
msg("Counties per WONDER county file:")
show(cty_per_file)
n_ca = len(geo.load_ca_county_centroids())
short = cty_per_file[cty_per_file["n_counties"] < n_ca]
if len(short):
    stop(f"These county files do not cover all {n_ca} California counties: {', '.join(short['file'])}"
         "\n  Re-export them from WONDER with 'States: California' and no county selection.")

frag_imp = impute_ihd(frag)

# =============================================================================
# E. Aggregate fragments into race/ethnicity groups and compute rates
# =============================================================================

role = frag_imp["role"]
hg = frag_imp["hisp_grp"]
rg = frag_imp["race_grp"]
frag_race = frag_imp.copy()
frag_race["race_out"] = select_obj(
    [(role == "total") & (hg == strata_default["hisp_grp"]) & (rg == strata_default["race_grp"]),
     (role == "hispanic") & (hg == hisp_h),
     (role == "non_hispanic") & hg.isin([hisp_nh, hisp_ns]) & rg.isin(list(wonder_race_map))],
    [C.race_labels["Total"], C.race_labels["Hispanic"], rg.map(wonder_race_map)])

dropped = frag_race[frag_race["race_out"].isna()][["role", "race_grp", "hisp_grp"]] \
    .drop_duplicates().sort_values(["role", "race_grp", "hisp_grp"])
if len(dropped):
    msg("Cells not used in the output (outside their file's role, or no IHME group):\n"
        + "\n".join(f"  {a}: {b} / {c}" for a, b, c in dropped.itertuples(index=False)))

# Each output group must come from one input file, or strata would be counted twice
used = frag_race[frag_race["race_out"].notna()]
mixed = used.groupby(["geoid", "geolevl", "age_grp", "sex_grp", "race_out"], dropna=False)["file"].nunique()
if (mixed > 1).any():
    stop(f"{int((mixed > 1).sum())} output groups combine fragments from more than one file — "
         "check that the input files do not overlap in stratification.")


def _sum_na(s):
    """sum() with R's NA propagation"""
    return s.sum(min_count=1) if not s.isna().any() else np.nan


u = used.assign(race_grp=used["race_out"],
                is_supp=(used["status"] == "suppressed"),
                is_missing=(used["status"] == "missing"))
u["is_nopop"] = u["is_supp"] & no_pop(u["pop_lambda"])
gcols = ["geoid", "geolevl", "lctn_nm", "age_grp", "sex_grp", "race_grp"]
ihd = u.groupby(gcols, dropna=False, sort=True).agg(
    Population=("Population", _sum_na),
    deaths_pt=("deaths_pt", _sum_na),
    deaths_var=("deaths_var", _sum_na),
    deaths_min=("deaths_min", _sum_na),
    n_imputed=("is_supp", "sum"),
    n_missing=("is_missing", "sum"),
    n_nopop=("is_nopop", "sum"),
    impute_src=("impute_src", lambda s: "; ".join(sorted(set(s.dropna())))),
).reset_index()

P = ihd["Population"].to_numpy(float)
dpt = ihd["deaths_pt"].to_numpy(float)
with np.errstate(invalid="ignore"):
    q_flag = np.select(
        [np.isnan(P) | (P <= 0) | (ihd["n_missing"] > 0) | (ihd["n_nopop"] > 0),
         (ihd["n_imputed"] > 0) & (ihd["deaths_min"] < unreliable_below),
         dpt < unreliable_below],
        [3, 1, 2], default=0)
with np.errstate(divide="ignore", invalid="ignore"):
    mx = np.where(q_flag == 3, np.nan, dpt / P)
    se_log = np.where(dpt > 0, np.sqrt(ihd["deaths_var"]) / dpt, np.nan)
    noimp = (ihd["n_imputed"] == 0).to_numpy()
    ihd["mx_lower"] = np.select([q_flag == 3, noimp], [np.nan, pois_lo(dpt) / P], default=mx * np.exp(-1.96 * se_log))
    ihd["mx_upper"] = np.select([q_flag == 3, noimp], [np.nan, pois_hi(dpt) / P], default=mx * np.exp(1.96 * se_log))
ihd["q_flag"] = q_flag
ihd["mx"] = mx
ihd["impute_src"] = ihd["impute_src"].replace("", None)
ihd["otcm_nm"] = otcm_nm
ihd["year"] = yr
ihd["source"] = "CDC Wonder"
ihd["mx_name"] = "deaths per person-year"

# =============================================================================
# F. QA checks
# =============================================================================

msg(f"Fragments read:              {len(frag)}")
msg(f"Output rows:                 {len(ihd)}")
show(ihd.groupby(["geolevl", "q_flag"]).size().reset_index(name="n"))

msg("Donor used for imputed fragments:")
show(frag_imp[frag_imp["status"] == "suppressed"].groupby(["geolevl", "impute_src"], dropna=False).size()
     .reset_index(name="n").sort_values("n", ascending=False))

assert not (ihd["mx"].isna() & (ihd["q_flag"] != 3)).any(), "Missing rates outside q_flag 3"
r = ihd[ihd["q_flag"] != 3]
assert ((r["mx_lower"] <= r["mx"] + 1e-12) & (r["mx"] <= r["mx_upper"] + 1e-12)).all(), \
    "CI does not contain rate"

msg("Rates (per 100k) by q_flag:")
show(ihd.groupby(["geolevl", "q_flag"])["mx"].agg(["min", "median", "max"]).mul(1e5).reset_index())

# =============================================================================
# G. Write output (no counts, per WONDER data use terms)
# =============================================================================

ihd_out = ihd[(((ihd["geolevl"] == "state") & (ihd["geoid"] == C.ca_fips))
               | ((ihd["geolevl"] == "county") & ihd["geoid"].isin(C.sfba_fips)))
              & (ihd["age_grp"] != strata_default["age_grp"])].copy()     # "All ages" rows: donors only
ihd_out["lctn_nm"] = np.where(ihd_out["geolevl"] == "state", "California", ihd_out["geoid"].map(C.sfba_lookup))
ihd_out = ihd_out[["geoid", "geolevl", "lctn_nm", "age_grp", "sex_grp", "race_grp", "otcm_nm", "year", "source",
                   "mx_name", "mx", "mx_lower", "mx_upper", "q_flag", "n_imputed", "impute_src"]] \
    .reset_index(drop=True)

n_county = ihd_out.loc[ihd_out["geolevl"] == "county", "geoid"].nunique()
if n_county != len(C.sfba_fips):
    stop(f"Expected {len(C.sfba_fips)} SFBA counties, found {n_county}.")

check_outcome(ihd_out, "CDC WONDER IHD, county + state")

msg("Rows by geography, sex and race_grp:")
t = ihd_out.groupby(["geolevl", "sex_grp", "race_grp"]).size().unstack(fill_value=0)
show(t.reindex(columns=[x for x in C.race_grps if x in t.columns]).reset_index())

# Every geography x sex should have all six groups
cnt = ihd_out.groupby(["geolevl", "sex_grp", "race_grp"]).size()
gaps = [(g, s, r) for (g, s) in sorted({k[:2] for k in cnt.index}) for r in C.race_grps
        if cnt.get((g, s, r), 0) == 0]
if gaps:
    warn("No rows for: " + "; ".join(f"{g} / {s} / {r}" for g, s, r in gaps))

write_csv(ihd_out, out_file)
msg("Saved ", out_file)

# check number of imputed cells (unique age, sex, race, hisp strata) per county
x = frag_race[(frag_race["status"] == "suppressed") & (frag_race["geolevl"] == "county")
              & frag_race["geoid"].isin(C.sfba_fips) & frag_race["race_out"].notna()]
if len(x):
    show(x.assign(county=x["geoid"].map(C.sfba_lookup)).groupby(["county", "race_out"]).size()
         .unstack(fill_value=0).reset_index())
