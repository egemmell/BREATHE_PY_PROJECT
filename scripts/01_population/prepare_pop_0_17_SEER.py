"""
prepare_pop_0_17_SEER.py
County population aged 0-17 by sex and race/ethnicity, 2019 (SEER)
Denominator for the HCAI ALRI rates (clean_alri_county_HCAI.py).
(Python port of prepare_pop_0_17_SEER.R)

Source: SEER U.S. county population estimates, single ages, California,
  1990-2024 (https://seer.cancer.gov/popdata/download.html).
  Fixed-width file: year 1-4, state FIPS 7-8, county FIPS 9-11, race 14,
  Hispanic origin 15, sex 16, age 17-18, population 19-26.
Geography: SFBA counties (config.sfba_fips), 2010-vintage county GEOIDs.
Race/ethnicity: IHME labels from config.race_labels. Hispanic = Hispanic of
  any race; the race groups are non-Hispanic only. "Total" = everyone.

Output: data/raw/population_data/pop_0_17_sex_race_county_2019.csv
  geoid, lctn_nm, age_grp, sex_grp, race_grp, year, population
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import pandas as pd  # noqa: E402

import config as C  # noqa: E402
from breathe_hia.io import msg, stop, write_csv, match_rank, show  # noqa: E402

in_file = C.RAW_DIR / "population_data" / "ca.1990_2024.singleages.through89.90plus.txt"
out_file = C.RAW_DIR / "population_data" / "pop_0_17_sex_race_county_2019.csv"
yr = "2019"

# SEER codes -> config labels
seer_race_map = {"1": C.race_labels["White"], "2": C.race_labels["Black"],
                 "3": C.race_labels["AIAN"], "4": C.race_labels["Asian"]}
seer_hisp_map = {"0": "Non-Hispanic", "1": "Hispanic"}
seer_sex_map = {"1": "Male", "2": "Female"}

# =============================================================================
# A. Read (fixed width) and keep SFBA, 2019, ages 0-17
# =============================================================================

cols = {"year": (1, 4), "st_fips": (7, 8), "co_fips": (9, 11), "race": (14, 14),
        "hisp": (15, 15), "sex": (16, 16), "age": (17, 18), "population": (19, 26)}
raw = pd.read_fwf(in_file, colspecs=[(a - 1, b) for a, b in cols.values()], names=list(cols),
                  dtype=str, header=None, keep_default_na=False, na_values=["", "NA"])
raw["population"] = pd.to_numeric(raw["population"]).astype(float)
raw["geoid"] = raw["st_fips"] + raw["co_fips"]
raw["age"] = pd.to_numeric(raw["age"])
raw = raw[(raw["year"] == yr) & raw["geoid"].isin(C.sfba_fips) & (raw["age"] <= 17)]

for v, m in (("race", seer_race_map), ("hisp", seer_hisp_map), ("sex", seer_sex_map)):
    bad = sorted(set(raw[v]) - set(m))
    if bad:
        stop(f"SEER {v} codes with no mapping: {', '.join(bad)}")
if raw["geoid"].nunique() != len(C.sfba_fips):
    stop(f"Expected {len(C.sfba_fips)} SFBA counties, found {raw['geoid'].nunique()}.")

# =============================================================================
# B. Race/ethnicity groups (IHME), sex, and totals
# =============================================================================

pop = pd.DataFrame({
    "geoid": raw["geoid"],
    "sex_grp": raw["sex"].map(seer_sex_map),
    "race_grp": raw["race"].map(seer_race_map).where(raw["hisp"] != "1", C.race_labels["Hispanic"]),
    "population": raw["population"],
})
pop = pop.groupby(["geoid", "sex_grp", "race_grp"], as_index=False)["population"].sum()

both = pop.groupby(["geoid", "race_grp"], as_index=False)["population"].sum().assign(sex_grp="Both")
pop = pd.concat([pop, both], ignore_index=True)
tot = pop.groupby(["geoid", "sex_grp"], as_index=False)["population"].sum() \
    .assign(race_grp=C.race_labels["Total"])
pop = pd.concat([pop, tot], ignore_index=True)
pop["lctn_nm"] = pop["geoid"].map(C.sfba_lookup)
pop["age_grp"] = "0 to 17"
pop["year"] = yr
pop = pop[["geoid", "lctn_nm", "age_grp", "sex_grp", "race_grp", "year", "population"]]
pop = pop.assign(_r=match_rank(pop["race_grp"], C.race_grps).values) \
    .sort_values(["geoid", "sex_grp", "_r"], kind="stable").drop(columns="_r").reset_index(drop=True)

assert pop["race_grp"].isin(C.race_grps).all(), "Unexpected race_grp values"

msg("Population 0-17 by county and race_grp (both sexes):")
show(pop[pop["sex_grp"] == "Both"].pivot(index="lctn_nm", columns="race_grp", values="population")
     .reindex(columns=[r for r in C.race_grps if r in set(pop["race_grp"])]).reset_index())

write_csv(pop, out_file)
msg("Written: ", out_file)
