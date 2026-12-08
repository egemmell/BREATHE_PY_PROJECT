"""
clean_asthma_incidence_GBD.py
Asthma incidence by age and sex, California, 2019 (IHME GBD 2019)
(Python port of clean_asthma_incidence_GBD.R)

Geography: California (state). hia_person.py attaches the state rate to every
  person by GEOID prefix ("06").
Units: GBD rates per 100,000 converted to cases per person per year.
Race/ethnicity: none (race_grp = race_labels["Total"]).
Outputs two outcomes from one file:
  "Asthma incidence (children)": GBD bands <1 year to 15 to 19
  "Asthma incidence (adults)":   15 to 19 and older
  The 15 to 19 band is in both (ages 15-17 children, 18-19 adults; see the
  IHMEGBDc / IHMEGBDa age lookups in hia_person.py).

Output: data/processed/asthma_incidence_2019_IHMEGBD.csv
  Checked with check_outcome() before writing.
"""

import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import pandas as pd  # noqa: E402

import config as C  # noqa: E402
from breathe_hia.io import msg, warn, stop, read_csv, write_csv, parse_number, show  # noqa: E402
from breathe_hia.outcomes import check_outcome  # noqa: E402

in_file = C.RAW_DIR / "baseline_health_outcomes" / "IHME_GBD_2019_asthma.csv"
out_file = C.PROCESSED_DIR / "asthma_incidence_2019_IHMEGBD.csv"

gbd_sex_map = {"Male": "Male", "Males": "Male", "Female": "Female", "Females": "Female",
               "Both": "Both", "Both sexes": "Both"}
gbd_aggregate_ages = ["All ages", "All Ages", "Age-standardized", "Age-standardised"]

child_bands = ["<1 year", "12 to 23 months", "2 to 4", "5 to 9", "10 to 14", "15 to 19"]

# =============================================================================
# A. Read and check
# =============================================================================

raw = read_csv(in_file, all_str=True)
raw = raw[(raw["Measure"] == "Incidence") & (raw["Metric"] == "Rate") & ~raw["age"].isin(gbd_aggregate_ages)]

if len(raw) == 0:
    stop("No Incidence / Rate rows in ", in_file)
if raw["year"].nunique(dropna=False) != 1:
    stop("Expected one year, found: ", ", ".join(map(str, pd.unique(raw["year"]))))
bad_sex = sorted(set(raw["sex"].dropna()) - set(gbd_sex_map))
if bad_sex:
    stop("GBD sex values with no mapping: ", ", ".join(bad_sex))

# =============================================================================
# B. Clean
# =============================================================================


def gbd_age(age):
    if age == "<1 year":
        return "<1 year"
    if age == "12-23 months":
        return "12 to 23 months"
    if "+" in age:
        return re.sub(r"\+ years$", " plus", age)          # "95+ years" -> "95 plus"
    return re.sub(r" years$", "", age).replace("-", " to ", 1)   # "5-9 years" -> "5 to 9"


gbd = pd.DataFrame({
    "geoid": C.ca_fips,
    "geolevl": "state",
    "lctn_nm": "California",
    "age_grp": raw["age"].map(gbd_age),
    "sex_grp": raw["sex"].map(gbd_sex_map),
    "race_grp": C.race_labels["Total"],
    "year": raw["year"],
    "source": "IHMEGBD",
    "mx_name": "cases per person-year",
    # parse_number(): some GBD values have thousands separators ("6,279.76")
    "mx": parse_number(raw["value"]).values / 1e5,      # per 100,000 -> per person
    "mx_lower": parse_number(raw["lower"]).values / 1e5,
    "mx_upper": parse_number(raw["upper"]).values / 1e5,
    "q_flag": 0,
})

known = set(child_bands) | {f"{a} to {a + 4}" for a in range(20, 95, 5)} | {"95 plus"}
unk_age = [a for a in pd.unique(gbd["age_grp"]) if a not in known]
if unk_age:
    warn("Age groups not used by the IHMEGBDc/IHMEGBDa lookups: ", ", ".join(map(str, unk_age)))

child = gbd[gbd["age_grp"].isin(child_bands)].assign(otcm_nm="Asthma incidence (children)")
adult = gbd[~gbd["age_grp"].isin(child_bands) | (gbd["age_grp"] == "15 to 19")] \
    .assign(otcm_nm="Asthma incidence (adults)")
asth_inc = pd.concat([child, adult], ignore_index=True)
cols = list(gbd.columns)
cols.insert(cols.index("race_grp") + 1, "otcm_nm")       # relocate(otcm_nm, .after = race_grp)
asth_inc = asth_inc[cols]

# =============================================================================
# C. Check and write
# =============================================================================

check_outcome(asth_inc, "GBD asthma incidence, state")

msg("Incidence (cases per 1,000 per year), both sexes:")
b = asth_inc[asth_inc["sex_grp"] == "Both"]
show(pd.DataFrame({"otcm_nm": b["otcm_nm"], "age_grp": b["age_grp"], "per_1000": (1000 * b["mx"]).round(2)}))

write_csv(asth_inc, out_file)
msg("Written: ", out_file)
