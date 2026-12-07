"""
clean_alri_county_HCAI.py
Acute lower respiratory infection (ALRI), children 0-17, by county, sex and
race/ethnicity, 2019 (HCAI)  (Python port of clean_alri_county_HCAI.R)

Source: HCAI PDD and EDAS datasets, custom request CS3044. ED visits and
  hospitalizations with a primary ICD-10 diagnosis of ALRI (J09-J18, J20-J22).
Denominator: SEER 2019 population aged 0-17 (prepare_pop_0_17_SEER.py).
Units: ED visits + hospitalizations per person per year.
Geography: SFBA counties (config.sfba_lookup; HCAI gives county names).
Race/ethnicity: IHME labels via hcai_race_map. HCAI "Other" counts toward
  Total but gets no rate of its own. Visits of unknown sex count toward Both only.

Suppression: HCAI reports counts of 1-10 as "<11". Each suppressed cell is
  treated as a Poisson count with mean supp_lambda (5.5) truncated to 1-10:
  mean 5.36, variance 4.49.
q_flag: 0 reliable | 1 includes suppressed cells and the minimum possible count
  is < 20 | 2 fewer than 20 visits | 3 no population denominator.
CI: no suppressed cells: exact Poisson CI for the count / population. With
  suppressed cells: rate x exp(+/- 1.96 x SD / count).

Output: data/processed/alri_county_2019_HCAI.csv (rates only, no counts)
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from scipy.stats import chi2, poisson  # noqa: E402

import config as C  # noqa: E402
from breathe_hia.io import msg, warn, stop, read_csv, write_csv, parse_number, match_rank, show  # noqa: E402
from breathe_hia.outcomes import check_outcome  # noqa: E402

in_file = C.RAW_DIR / "baseline_health_outcomes" / "ALRI_2019_CS3044.csv"
pop_file = C.RAW_DIR / "population_data" / "pop_0_17_sex_race_county_2019.csv"
out_file = C.PROCESSED_DIR / "alri_county_2019_HCAI.csv"

supp_label = "<11"
supp_lo = 1
supp_hi = 10
supp_lambda = (supp_lo + supp_hi) / 2   # Poisson mean before truncation to 1-10
unreliable_below = 20

# HCAI Race -> race_labels. "Other" is kept for Total only.
hcai_race_map = {
    "White": C.race_labels["White"],
    "Black": C.race_labels["Black"],
    "Asian/Pacific Islander": C.race_labels["Asian"],
    "Hispanic": C.race_labels["Hispanic"],
    "Other": "Other",
}
hcai_sex_map = {"Male": "Male", "Female": "Female"}   # anything else: Both only


def pois_lo(x):
    x = np.asarray(x, float)
    with np.errstate(invalid="ignore"):
        return np.where(x > 0, chi2.ppf(0.025, 2 * x) / 2, 0.0)


def pois_hi(x):
    return chi2.ppf(0.975, 2 * (np.asarray(x, float) + 1)) / 2


def trunc_pois(lam, lo, hi):
    """Mean and variance of a Poisson(lambda) count truncated to [lo, hi]"""
    k = np.arange(lo, hi + 1)
    p = poisson.pmf(k, lam)
    p = p / p.sum()
    m = (k * p).sum()
    return {"mean": m, "var": ((k - m) ** 2 * p).sum()}


supp_tp = trunc_pois(supp_lambda, supp_lo, supp_hi)
msg(f"Suppressed cell: Poisson({supp_lambda:.1f}) truncated to {supp_lo}-{supp_hi} -> "
    f"mean {supp_tp['mean']:.2f}, variance {supp_tp['var']:.2f}")

# =============================================================================
# A. Read and recode
# =============================================================================

raw = read_csv(in_file, all_str=True, encoding="utf-8")

bad = sorted(set(raw["Race"].dropna()) - set(hcai_race_map))
if bad:
    stop("HCAI Race values with no mapping: ", ", ".join(bad))
bad = sorted(set(raw["County"].dropna()) - set(C.sfba_names))
if bad:
    stop("HCAI County values not in config.sfba_names: ", ", ".join(bad))
other_sex = [s for s in pd.unique(raw["Sex"]) if s not in hcai_sex_map]
if other_sex:
    msg("Sex values counted toward Both only: ", ", ".join(map(str, other_sex)))

name_to_fips = {v: k for k, v in C.sfba_lookup.items()}
supp = (raw["Number of Cases"] == supp_label).fillna(False).to_numpy()
n_obs = parse_number(raw["Number of Cases"]).to_numpy()
cases = pd.DataFrame({
    "geoid": raw["County"].map(name_to_fips),
    "sex_grp": raw["Sex"].map(hcai_sex_map).fillna("Unknown"),
    "race_grp": raw["Race"].map(hcai_race_map),
    "supp": supp,
    "n_pt": np.where(supp, supp_tp["mean"], n_obs),
    "n_var": np.where(supp, supp_tp["var"], n_obs),     # observed: Poisson
    "n_min": np.where(supp, supp_lo, n_obs),
})
if cases["n_pt"].isna().any():
    stop(f"Non-numeric case counts other than '{supp_label}'.")
cases["n_supp"] = cases["supp"].astype(int)

# =============================================================================
# B. Sum ED visits and hospitalizations; add Both sexes and Total race
# =============================================================================


def sum_counts(d, by):
    out = d.groupby(by, as_index=False, dropna=False)[["n_pt", "n_var", "n_min", "n_supp"]].sum()
    out["supp"] = out["n_supp"] > 0
    return out


by_sex_race = sum_counts(cases, ["geoid", "sex_grp", "race_grp"])
both = sum_counts(cases, ["geoid", "race_grp"]).assign(sex_grp="Both")
cells = pd.concat([by_sex_race, both], ignore_index=True)
total_race = sum_counts(cells, ["geoid", "sex_grp"]).assign(race_grp=C.race_labels["Total"])

counts = pd.concat([cells, total_race], ignore_index=True)
counts = counts[(counts["sex_grp"] != "Unknown") & (counts["race_grp"] != "Other")]

# =============================================================================
# C. Rates
# =============================================================================

pop = read_csv(pop_file, dtype={"geoid": str, "sex_grp": str, "race_grp": str})
pop = pop[["geoid", "sex_grp", "race_grp", "population"]]
pop["population"] = pop["population"].astype(float)

a = counts.merge(pop, on=["geoid", "sex_grp", "race_grp"], how="left")
P = a["population"].to_numpy(float)
q_flag = np.select([np.isnan(P) | (P <= 0),
                    a["supp"].to_numpy() & (a["n_min"].to_numpy() < unreliable_below),
                    a["n_pt"].to_numpy() < unreliable_below],
                   [3, 1, 2], default=0)
with np.errstate(divide="ignore", invalid="ignore"):
    mx = np.where(q_flag == 3, np.nan, a["n_pt"] / P)
    se_log = np.sqrt(a["n_var"].to_numpy()) / a["n_pt"].to_numpy()
    s = a["supp"].to_numpy()
    mx_lower = np.select([q_flag == 3, ~s], [np.nan, pois_lo(a["n_pt"]) / P], default=mx * np.exp(-1.96 * se_log))
    mx_upper = np.select([q_flag == 3, ~s], [np.nan, pois_hi(a["n_pt"]) / P], default=mx * np.exp(1.96 * se_log))

alri = pd.DataFrame({
    "geoid": a["geoid"],
    "geolevl": "county",
    "lctn_nm": a["geoid"].map(C.sfba_lookup),
    "age_grp": "0 to 17",
    "sex_grp": a["sex_grp"],
    "race_grp": a["race_grp"],
    "otcm_nm": "Acute lower respiratory infection (children)",
    "year": "2019",
    "source": "HCAi",
    "mx_name": "cases per person-year",
    "mx": mx, "mx_lower": mx_lower, "mx_upper": mx_upper, "q_flag": q_flag,
})
alri = alri.assign(_r=match_rank(alri["race_grp"], C.race_grps).values) \
    .sort_values(["geoid", "sex_grp", "_r"], kind="stable").drop(columns="_r").reset_index(drop=True)

if (alri["q_flag"] == 3).any():
    warn(f"{int((alri['q_flag'] == 3).sum())} ALRI cells have no population denominator (q_flag 3).")

# =============================================================================
# D. Check and write
# =============================================================================

check_outcome(alri, "HCAI ALRI, county")

msg("q_flag by sex and race_grp:")
show(alri.groupby(["sex_grp", "race_grp", "q_flag"]).size().reset_index(name="n"))

msg("Rate (visits per 1,000 children per year), both sexes:")
b = alri[alri["sex_grp"] == "Both"].assign(mx=lambda x: (1000 * x["mx"]).round(1))
t = b.pivot(index="lctn_nm", columns="race_grp", values="mx")
show(t.reindex(columns=[r for r in C.race_grps if r in t.columns]).reset_index())

write_csv(alri, out_file)
msg("Written: ", out_file)
