"""
clean_ac_mortality_county_IHME.py
All-cause mortality by county, race/ethnicity and age, 2019 (IHME)
(Python port of clean_ac_mortality_county_IHME.R)

Source: IHME, United States Causes of Death and Life Expectancy by County,
  Race, and Ethnicity 2000-2019.
Geography: counties (2010-vintage county GEOIDs).
Units: val, lower, upper as deaths per person per year.
Strata: age x race/ethnicity, both sexes. Hispanic (IHME "Latino", any race)
  is its own group; the others are non-Hispanic single race.
Aggregate rows ("All Ages", "Age-standardized") are removed here.

Output: data/processed/ac_mortality_county_2019_IHME.csv
  Checked with check_outcome() before writing.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import pandas as pd  # noqa: E402

import config as C  # noqa: E402
from breathe_hia.io import msg, stop, read_csv, write_csv, str_pad, match_rank, show  # noqa: E402
from breathe_hia.outcomes import check_outcome  # noqa: E402

in_file = C.RAW_DIR / "baseline_health_outcomes" / \
    "IHME_USA_COD_COUNTY_RACE_ETHN_2000_2019_MX_2019_ALL_BOTH_Y2023M06D12.CSV"
out_file = C.PROCESSED_DIR / "ac_mortality_county_2019_IHME.csv"

# =============================================================================
# A. Read
# =============================================================================

raw = read_csv(in_file, dtype={"fips": str, "year": str})

unmapped = sorted(set(raw["race_name"].dropna()) - set(C.ihme_race_map))
if unmapped:
    stop("IHME race_name values with no race code: ", ", ".join(unmapped))
unmapped = sorted(set(raw["sex_name"].dropna()) - set(C.ihme_sex_map))
if unmapped:
    stop("IHME sex_name values with no sex code: ", ", ".join(unmapped))

# =============================================================================
# B. Clean
# =============================================================================

d = raw[~raw["age_name"].isin(C.ihme_aggregate_ages)].copy()
d["fips"] = str_pad(d["fips"], 5)
d = d[d["fips"].isin(C.sfba_fips)]

acm = pd.DataFrame({
    "geoid": d["fips"],
    "geolevl": "county",
    "lctn_nm": d["fips"].map(C.sfba_lookup),
    "age_grp": d["age_name"],
    "sex_grp": d["sex_name"].map(C.ihme_sex_map),
    "race_grp": d["race_name"].map(C.ihme_race_map),
    "otcm_nm": "All-cause mortality",
    "year": d["year"],
    "source": "IHME",
    "mx_name": "deaths per person-year",
    "mx": d["val"].astype(float),
    "mx_lower": d["lower"].astype(float),
    "mx_upper": d["upper"].astype(float),
    "q_flag": d["val"].isna().map({True: 3, False: 0}).astype(int),   # 3 = no IHME estimate
})
acm = acm.assign(_r=match_rank(acm["race_grp"], C.race_grps).values) \
    .sort_values(["geoid", "_r", "age_grp"], kind="stable").drop(columns="_r").reset_index(drop=True)

if acm["geoid"].nunique() != len(C.sfba_fips):
    stop(f"Expected {len(C.sfba_fips)} SFBA counties, found {acm['geoid'].nunique()}: "
         + ", ".join(sorted(set(C.sfba_fips) - set(acm["geoid"]))) + " missing.")

# =============================================================================
# C. Check and write
# =============================================================================

check_outcome(acm, "IHME all-cause, county")

msg("Rows by county and race_grp:")
t = acm.groupby(["lctn_nm", "race_grp"]).size().unstack(fill_value=0)
show(t.reindex(columns=[r for r in C.race_grps if r in t.columns]).reset_index())

msg("Median mx by age, race_grp = Total (deaths per person-year):")
show(acm[acm["race_grp"] == "Total"].groupby("age_grp", as_index=False)["mx"].median()
     .rename(columns={"mx": "median_mx"}))

write_csv(acm, out_file)
msg(f"Written: {out_file} ({len(acm):,} rows)")
