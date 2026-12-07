"""
clean_ac_mortality_tract_USALEEP.py
All-cause mortality by census tract and age (USALEEP, BenMAP-ready file)
(Python port of clean_ac_mortality_tract_USALEEP.R)

Source: U.S. Small-area Life Expectancy Estimates Project (USALEEP), abridged
  period life tables for 2010-2015, as prepared for BenMAP (2020 estimates).
Geography: 2010 census tracts. Row = state-county FIPS (5 digits),
  Column = tract code (6 digits).
Units: deaths per person per year (already annual).
Strata: age only. race_grp = "Total", sex_grp = "Both".
All tracts are kept, including water-only tracts (codes 99xxxx).

Output: data/processed/ac_mortality_ct_tract_2020_USALEEP.csv
  Checked with check_outcome() before writing.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import pandas as pd  # noqa: E402

import config as C  # noqa: E402
from breathe_hia.io import msg, stop, read_csv, write_csv, str_pad, match_rank, show  # noqa: E402
from breathe_hia.outcomes import check_outcome  # noqa: E402

in_file = C.RAW_DIR / "baseline_health_outcomes" / "BenMAP_Ready_USALEEP_AllCauseRates_2020.csv"
out_file = C.PROCESSED_DIR / "ac_mortality_ct_tract_2020_USALEEP.csv"

# =============================================================================
# A. Read
# =============================================================================

raw = read_csv(in_file, dtype={"Row": str, "Column": str})

# =============================================================================
# B. Age bands: USALEEP Start/End Age -> age_grp (matches the "USALEEP" age
#    lookup in hia_person.py). Any other band stops the script.
# =============================================================================

usaleep_ages = pd.DataFrame(
    [(0, 0, "<1 year"), (1, 4, "1 to 4"), (5, 14, "5 to 14"), (15, 24, "15 to 24"),
     (25, 34, "25 to 34"), (35, 44, "35 to 44"), (45, 54, "45 to 54"), (55, 64, "55 to 64"),
     (65, 74, "65 to 74"), (75, 84, "75 to 84"), (85, 99, "85 to 99")],
    columns=["Start Age", "End Age", "age_grp"])
raw["Start Age"] = pd.to_numeric(raw["Start Age"])
raw["End Age"] = pd.to_numeric(raw["End Age"])
raw = raw.merge(usaleep_ages, on=["Start Age", "End Age"], how="left")

unknown = raw.loc[raw["age_grp"].isna(), ["Start Age", "End Age"]].drop_duplicates()
if len(unknown):
    stop("Unrecognised USALEEP age bands: "
         + ", ".join(f"{a}-{b}" for a, b in unknown.itertuples(index=False)))

# =============================================================================
# C. Clean
# =============================================================================

raw["Row"] = str_pad(raw["Row"], 5)
raw["Column"] = str_pad(raw["Column"], 6)
raw["geoid"] = raw["Row"] + raw["Column"]
d = raw[raw["geoid"].str[:5].isin(C.sfba_fips)]

ac = pd.DataFrame({
    "geoid": d["geoid"],
    "geolevl": "tract",
    "lctn_nm": d["Row"].map(C.sfba_lookup) + " tract " + d["Column"],
    "age_grp": d["age_grp"],
    "sex_grp": "Both",
    "race_grp": C.race_labels["Total"],          # USALEEP has no race detail
    "otcm_nm": "All-cause mortality",
    "year": "2020",
    "source": "USALEEP",
    "mx_name": "deaths per person-year",
    "mx": pd.to_numeric(d["Value"]).astype(float),
    "mx_lower": float("nan"),                     # no intervals in the file
    "mx_upper": float("nan"),
    "q_flag": 0,
})
ac = ac.assign(_r=match_rank(ac["age_grp"], list(usaleep_ages["age_grp"])).values) \
    .sort_values(["geoid", "_r"], kind="stable").drop(columns="_r").reset_index(drop=True)

# =============================================================================
# D. Check and write
# =============================================================================

check_outcome(ac, "USALEEP all-cause, tract")

msg("Median mx by age (deaths per person-year):")
s = ac.groupby("age_grp").agg(median_mx=("mx", "median"), n_tracts=("mx", "size"))
show(s.reindex([a for a in usaleep_ages["age_grp"] if a in s.index]).reset_index())

write_csv(ac, out_file)
msg(f"Written: {out_file} ({len(ac):,} rows)")
