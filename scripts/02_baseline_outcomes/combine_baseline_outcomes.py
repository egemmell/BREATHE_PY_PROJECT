"""
combine_baseline_outcomes.py
Combine the cleaned baseline health outcome datasets into one file for
hia_person.py.  (Python port of combine_baseline_outcomes.R)

Every cleaned file must already use (and passes check_outcome()):
  - per-person units: mx_name one of config.mx_names
  - 2010-census SFBA tracts, SFBA counties or California
  - race_grp from config.race_labels; sex_grp from sex_codes
  - no aggregate age rows ("All ages", "Age-standardized")
Nothing is converted or recoded here. Missing CIs stay missing: hia_person.py
then uses the rate with no rate uncertainty (and reports how many).

Run order: prepare_pop_0_17_SEER.py -> cleaning scripts -> this script -> hia_person.py.

Output: config.baseline_outcomes_file
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import pandas as pd  # noqa: E402

import config as C  # noqa: E402
from breathe_hia.io import msg, stop, read_csv, write_csv, show  # noqa: E402
from breathe_hia.outcomes import check_outcome  # noqa: E402

# =============================================================================
# A. Files (one per cleaned dataset)
# =============================================================================

P = C.PROCESSED_DIR
outcome_files = {
    "ac_tract": P / "ac_mortality_ct_tract_2020_USALEEP.csv",                         # clean_ac_mortality_tract_USALEEP
    "ac_county": P / "ac_mortality_county_2019_IHME.csv",                             # clean_ac_mortality_county_IHME
    "lcan": P / "lcan_mortality_county_2019_IHME.csv",                                # clean_lcan_mortality_county_IHME
    "ihd": P / "ihd_mortality_county_state_2019_CDC.csv",                             # clean_ihd_mortality_CDC
    "asth_prev_child": P / "child_current_asthma_state_county_2021_2022_CHIS.csv",    # clean_asthma_prevalence_CHIS
    "alri": P / "alri_county_2019_HCAI.csv",                                          # clean_alri_county_HCAI
    "asth_inc": P / "asthma_incidence_2019_IHMEGBD.csv",                              # clean_asthma_incidence_GBD
    "asth_prev_adult": P / "adult_current_asthma_state_county_2021_2022_CHIS.csv",    # clean_asthma_prevalence_CHIS
    "asth_places": P / "adult_current_asthma_ctract_county_2019_CDCPlaces.csv",       # clean_adult_asthma_prevalence_CDCPlaces
}

text_cols = ["geoid", "geolevl", "lctn_nm", "age_grp", "sex_grp", "race_grp", "otcm_nm", "year",
             "source", "mx_name", "impute_src"]


def read_outcome(f):
    d = read_csv(f, dtype={c: str for c in text_cols})
    for c in ("mx", "mx_lower", "mx_upper"):
        d[c] = pd.to_numeric(d[c]).astype(float)
    d["q_flag"] = pd.to_numeric(d["q_flag"]).astype("Int64")
    return d


# =============================================================================
# B. Load and check each file
# =============================================================================

outcomes = {}
for nm, f in outcome_files.items():
    if not f.exists():
        stop(f"File not found: {f}\n  Run its cleaning script first.")
    d = read_outcome(f)
    check_outcome(d, nm)
    outcomes[nm] = d

# =============================================================================
# C. Combine and check
# =============================================================================

# Optional columns (n_imputed, impute_src) are NA for files that do not have them
all_outcomes = pd.concat([d.assign(dataset=nm) for nm, d in outcomes.items()], ignore_index=True, sort=False)
all_outcomes = all_outcomes[["dataset"] + [c for c in all_outcomes.columns if c != "dataset"]]

check_outcome(all_outcomes, "all outcomes combined")

n_na = int((all_outcomes["mx"].isna() & (all_outcomes["q_flag"] != 3)).sum())
if n_na > 0:
    stop(f"{n_na} rows have no rate but q_flag is not 3.")

# =============================================================================
# D. QA summaries
# =============================================================================

msg("\nRows by outcome, source and geography, by race_grp:")
t = all_outcomes.groupby(["otcm_nm", "source", "geolevl", "race_grp"]).size().unstack(fill_value=0)
show(t.reindex(columns=[r for r in C.race_grps if r in t.columns]).reset_index())

msg("\nq_flag by outcome and source:")
t = all_outcomes.groupby(["otcm_nm", "source", "q_flag"]).size().unstack(fill_value=0)
t.columns = [f"q{c}" for c in t.columns]
show(t.reset_index())

msg("\nRate range by outcome and unit (all per person; median per 100,000 shown for scale):")
g = all_outcomes.groupby(["otcm_nm", "source", "mx_name"])
s = g["mx"].agg(["min", "median", "max"])
s["median_100k"] = (1e5 * s["median"]).round(1)
s["n_no_ci"] = g.apply(lambda x: int((x["mx"].notna() & (x["mx_lower"].isna() | x["mx_upper"].isna())).sum()),
                       include_groups=False)
show(s.reset_index())

# =============================================================================
# E. Write
# =============================================================================

write_csv(all_outcomes.drop(columns="dataset"), C.baseline_outcomes_file)
msg(f"\nWritten: {C.baseline_outcomes_file} ({len(all_outcomes):,} rows)")
