"""
clean_lcan_mortality_county_IHME.py
Lung cancer mortality by county (and California), sex, race/ethnicity and
age, 2019 (IHME)  (Python port of clean_lcan_mortality_county_IHME.R)

Source: IHME, US lung cancer mortality by county and race/ethnicity 2000-2019.
  One file per sex (Both, Female, Male).
Geography: SFBA counties and California (2010-vintage GEOIDs).
Units: deaths per person per year.
Strata: age x sex x race/ethnicity (IHME groups; config.ihme_race_map).
Aggregate rows ("All Ages", "Age-standardized") are removed here.
q_flag: 0 = IHME estimate; 3 = no estimate (IHME leaves some small groups blank).

Output: data/processed/lcan_mortality_county_2019_IHME.csv
  Checked with check_outcome() before writing.
NOTE: No lung cancer mortality for American Indian/Alaska Native residents of
Marin and Napa counties (small cells).
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

import config as C  # noqa: E402
from breathe_hia.io import msg, stop, read_csv, write_csv, match_rank, show  # noqa: E402
from breathe_hia.outcomes import check_outcome  # noqa: E402

d_raw = C.RAW_DIR / "baseline_health_outcomes"
in_files = [d_raw / f"IHME_USA_LUNG_CANCER_COUNTY_RACE_ETHNICITY_2000_2019_MX_2019_{s}_Y2025M06D15.csv"
            for s in ("BOTH", "FEMALE", "MALE")]
out_file = C.PROCESSED_DIR / "lcan_mortality_county_2019_IHME.csv"

# =============================================================================
# A. Read (California rows only) and check codes
# =============================================================================

parts = []
for f in in_files:
    if not f.exists():
        stop("File not found: ", f)
    x = read_csv(f, dtype={"fips": str, "year": str})
    x = x[x["location_name"].fillna("").str.contains("California")]
    parts.append(x[["fips", "location_name", "age_name", "sex_name", "race_name", "cause_name",
                    "year", "metric_name", "val", "lower", "upper"]])
raw = pd.concat(parts, ignore_index=True)

unmapped = sorted(set(raw["race_name"].dropna()) - set(C.ihme_race_map))
if unmapped:
    stop("IHME race_name values with no race code: ", ", ".join(unmapped))
unmapped = sorted(set(raw["sex_name"].dropna()) - set(C.ihme_sex_map))
if unmapped:
    stop("IHME sex_name values with no sex code: ", ", ".join(unmapped))

metrics = list(pd.unique(raw["metric_name"]))
if len(metrics) != 1:
    stop("Expected one metric_name, found: ", ", ".join(map(str, metrics)))
msg("metric_name: ", metrics[0])

# =============================================================================
# B. Clean
# =============================================================================

d = raw[~raw["age_name"].isin(C.ihme_aggregate_ages)].copy()
d["geolevl"] = np.where(d["fips"].str.len() <= 2, "state", "county")    # "6" = California
d["fips"] = [f if pd.isna(f) else f.rjust(2 if g == "state" else 5, "0")
             for f, g in zip(d["fips"], d["geolevl"])]
d = d[d["fips"].isin([C.ca_fips] + C.sfba_fips)]

lcan = pd.DataFrame({
    "geoid": d["fips"],
    "geolevl": d["geolevl"],
    "lctn_nm": np.where(d["geolevl"] == "state", "California", d["fips"].map(C.sfba_lookup)),
    "age_grp": d["age_name"],
    "sex_grp": d["sex_name"].map(C.ihme_sex_map),
    "race_grp": d["race_name"].map(C.ihme_race_map),
    "otcm_nm": "Lung cancer mortality",
    "year": d["year"],
    "source": "IHME",
    "mx_name": "deaths per person-year",
    "mx": d["val"].astype(float),
    "mx_lower": d["lower"].astype(float),
    "mx_upper": d["upper"].astype(float),
    "q_flag": np.where(d["val"].isna(), 3, 0),
})
lcan = lcan.assign(_r=match_rank(lcan["race_grp"], C.race_grps).values) \
    .sort_values(["geolevl", "geoid", "sex_grp", "_r", "age_grp"], kind="stable") \
    .drop(columns="_r").reset_index(drop=True)

n_county = lcan.loc[lcan["geolevl"] == "county", "geoid"].nunique()
if n_county != len(C.sfba_fips):
    stop(f"Expected {len(C.sfba_fips)} SFBA counties, found {n_county}: "
         + ", ".join(sorted(set(C.sfba_fips) - set(lcan["geoid"]))) + " missing.")
if C.ca_fips not in set(lcan["geoid"]):
    stop("California (state) rows are missing.")

# =============================================================================
# C. Check and write
# =============================================================================

check_outcome(lcan, "IHME lung cancer, county + state")

msg("Rows by area, sex and race_grp:")
t = lcan.groupby(["lctn_nm", "sex_grp", "race_grp"]).size().unstack(fill_value=0)
show(t.reindex(columns=[r for r in C.race_grps if r in t.columns]).reset_index())

msg("Median mx by age, both sexes, race_grp = Total (deaths per person-year):")
show(lcan[(lcan["sex_grp"] == "Both") & (lcan["race_grp"] == "Total")]
     .groupby("age_grp", as_index=False)["mx"].median().rename(columns={"mx": "median_mx"}))

write_csv(lcan, out_file)
msg(f"Written: {out_file} ({len(lcan):,} rows)")
