"""
clean_asthma_prevalence_CHIS.py — CHIS 2021-2022 current asthma prevalence
(Python port of clean_asthma_prevalence_CHIS.R)

Adult (18+) and child (0-17) current asthma prevalence by county and state.
Suppressed county cells are imputed from the nearest California counties
(centroid distance), following the same approach as clean_ihd_mortality_CDC.py.

Source: CHIS current asthma prevalence, CA Health and Human Services Open
  Data Portal (data.chhs.ca.gov), resource a440b99b-ccc6-473c-bea1-2baf36b05dbe.
  Read from chis_raw_file (data/raw/...). If that file does not exist, the
  table is downloaded through the CKAN API and saved there.
CDPH suppresses CHIS prevalence estimates when the relative standard error
(SE / estimate) is 0.5 or more ("Prevalence not available due to unreliable
estimate") and marks other imprecise estimates as statistically unstable.

q_flag (pipeline-wide convention):
  0 = reliable estimate, reported as-is
  1 = suppressed cell; prevalence imputed (recorded in impute_src):
        a. mean of the impute_k_neighbours (default 3) nearest California
           counties, by centroid distance, with a published estimate
           (q_flag 0 or 2) for the same age group
        b. California, same age group (if no county has an estimate)
      A suppressed cell with neither becomes q_flag 3.
  2 = statistically unstable estimate, observed rate retained
  3 = no estimate exists at this geography under any reliability tier

Uncertainty of an imputed prevalence: RSE = rse_suppressed (0.5):
se = 0.5 x mx, and a log-scale 95% CI, mx x exp(+/- 1.96 x 0.5) (capped at 1).

mx is a proportion (CHIS percentages / 100).
Geography: SFBA counties and California are written; every other California
  county is read as a possible neighbour only.
Each output is checked with check_outcome() before writing.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

import config as C  # noqa: E402
from breathe_hia import geo  # noqa: E402
from breathe_hia.io import msg, warn, stop, read_csv, write_csv, show  # noqa: E402
from breathe_hia.outcomes import check_outcome, impute_nearest, ci_from_se, county_names  # noqa: E402

# =============================================================================
# A. Settings
# =============================================================================

resource_id = "a440b99b-ccc6-473c-bea1-2baf36b05dbe"
chis_raw_file = C.RAW_DIR / "baseline_health_outcomes" / \
    "current-asthma-prevalence-by-county-2015-2022_CHIS.csv"   # your saved copy
chis_years = "2021-2022"
state_name = "California"

msg_suppressed = "Prevalence not available due to unreliable estimate"
rse_suppressed = 0.5   # CDPH suppresses estimates with RSE >= 0.5; RSE given to imputed values
pat_unstable = "statistically unstable"

chis_outputs = {
    "adult": {
        "otcm_suffix": " (adults)",
        "age_recode": {"18+ years": "18 plus", "18-64 years": "18 to 64", "65+ years": "65 plus"},
        "file": C.PROCESSED_DIR / "adult_current_asthma_state_county_2021_2022_CHIS.csv",
    },
    "child": {
        "otcm_suffix": " (children)",
        "age_recode": {"0-4 years": "0 to 4", "5-17 years": "5 to 17", "0-17 years": "0 to 17"},
        "file": C.PROCESSED_DIR / "child_current_asthma_state_county_2021_2022_CHIS.csv",
    },
}

# California counties: GEOID and name
ca_cty = geo.load_ca_county_centroids()[["geoid", "name"]]
name_to_geoid = dict(zip(ca_cty["name"], ca_cty["geoid"]))

# =============================================================================
# B. Raw data: saved file, or CKAN download (saved for later runs)
# =============================================================================


def fetch_all_ckan(resource_id, query, limit=500):
    import requests
    base_url = "https://data.chhs.ca.gov/api/3/action/datastore_search"
    offset, out = 0, []
    while True:
        r = requests.get(base_url, params={"resource_id": resource_id, "q": query,
                                           "limit": limit, "offset": offset}, timeout=300)
        records = r.json().get("result", {}).get("records", [])
        if len(records) == 0:
            break
        out.extend(records)
        offset += limit
    return pd.DataFrame(out)


chis_cols = ["COUNTY", "YEARS", "AGE GROUP", "CURRENT PREVALENCE", "95% CONFIDENCE INTERVAL", "COMMENT"]

if chis_raw_file.exists():
    chis = read_csv(chis_raw_file, all_str=True)
    msg(f"Read {len(chis)} CHIS rows from {chis_raw_file}")
else:
    msg(f"No saved CHIS file ({chis_raw_file}); downloading {chis_years} data...")
    chis = fetch_all_ckan(resource_id, chis_years)
    chis = chis.map(lambda v: v if pd.isna(v) else str(v))
    write_csv(chis, chis_raw_file)
    msg(f"Downloaded {len(chis)} rows; saved to {chis_raw_file}")

miss = [c for c in chis_cols if c not in chis.columns]
if miss:
    stop(f"CHIS data lacks column(s): {', '.join(miss)}\n  Columns found: {', '.join(chis.columns)}")

not_county = sorted(set(chis["COUNTY"].dropna()) - set(ca_cty["name"]) - {state_name})
if not_county:
    msg("CHIS areas that are not single California counties (not used): ", "; ".join(not_county))

# =============================================================================
# C. Helpers
# =============================================================================


def dash(x):
    return x.str.replace("–", "-", regex=False)


def clean_chis(data, age_recode, otcm_suffix):
    """One outcome (adult or child): clean and flag every California county and
    the state; complete the grid for the output areas (SFBA counties + state)."""
    d = data.copy()
    d["YEARS"] = dash(d["YEARS"].astype(object))
    d["age_raw"] = dash(d["AGE GROUP"])
    d = d[(d["YEARS"] == chis_years) & d["COUNTY"].isin(list(ca_cty["name"]) + [state_name])
          & d["age_raw"].isin(list(age_recode))]

    if len(d) == 0:
        stop(f"No CHIS rows for {chis_years}{otcm_suffix} — check YEARS / AGE GROUP labels.")

    dups = d.groupby(["COUNTY", "age_raw"]).size()
    dups = dups[dups > 1]
    if len(dups):
        stop("Duplicate CHIS rows for: " + "; ".join(f"{a} / {b}" for a, b in dups.index))

    ci = dash(d["95% CONFIDENCE INTERVAL"]).str.extract(r"([0-9.]+)\s*-\s*([0-9.]+)")
    d = d.assign(
        mx=pd.to_numeric(d["CURRENT PREVALENCE"], errors="coerce").astype(float) / 100,
        mx_lower=pd.to_numeric(ci[0], errors="coerce").astype(float) / 100,
        mx_upper=pd.to_numeric(ci[1], errors="coerce").astype(float) / 100,
        comment=d["COMMENT"].fillna("").astype(str).str.strip(),
        age_grp=d["age_raw"].map(age_recode),
    )
    q = pd.Series(np.select(
        [d["comment"] == msg_suppressed,
         d["comment"].str.contains(pat_unstable, regex=True),
         (d["comment"] == "") & d["mx"].notna(),
         (d["comment"] == "") & d["mx"].isna()],
        [1, 2, 0, 3], default=-1), index=d.index)
    unknown = list(pd.unique(d.loc[q == -1, "comment"]))
    if unknown:
        warn("Unrecognised CHIS comment(s), treated as unstable (2) if a value is given, else 3: "
             + " | ".join(unknown))
        q = q.where(q != -1, np.where(d["mx"].isna(), 3, 2))
    d["q_flag"] = q.astype(int)

    # Suppressed cells carry no value of their own
    for v in ("mx", "mx_lower", "mx_upper"):
        d.loc[d["q_flag"] == 1, v] = np.nan
    d = d[["COUNTY", "age_grp", "mx", "mx_lower", "mx_upper", "q_flag"]]

    # Output areas: every SFBA county and the state x age group appears;
    # unpublished cells become q_flag 3. Other counties: published rows only.
    out_areas = C.sfba_names + [state_name]
    grid = pd.DataFrame([(c, a) for c in out_areas for a in age_recode.values()],
                        columns=["COUNTY", "age_grp"])
    g = grid.merge(d, on=["COUNTY", "age_grp"], how="left")
    g["q_flag"] = g["q_flag"].fillna(3).astype(int)
    g["is_output"] = True
    other = d[~d["COUNTY"].isin(out_areas)].assign(is_output=False)
    x = pd.concat([g, other], ignore_index=True)
    x["geolevl"] = np.where(x["COUNTY"] == state_name, "state", "county")
    x["geoid"] = np.where(x["geolevl"] == "state", C.ca_fips, x["COUNTY"].map(name_to_geoid))
    x["otcm_nm"] = "Current asthma prevalence" + otcm_suffix
    x["sex_grp"] = "Both"
    x["race_grp"] = C.race_labels["Total"]
    x["source"] = "CHIS"
    x["mx_name"] = "prevalence"
    x["year"] = chis_years
    return x.rename(columns={"COUNTY": "lctn_nm"})


def impute_chis(d):
    """Impute suppressed output county cells: nearest counties, else the state"""
    d = d.copy()
    d["row_id"] = np.arange(1, len(d) + 1)
    d["impute_src"] = pd.Series([None] * len(d), dtype=object)
    d["n_imputed"] = 0

    need = d[d["is_output"] & (d["geolevl"] == "county") & (d["q_flag"] == 1)]
    if len(need) == 0:
        return d.drop(columns=["row_id", "is_output"])

    # a. nearest counties with a published estimate, same age group
    donors = d[(d["geolevl"] == "county") & d["q_flag"].isin([0, 2]) & d["mx"].notna()]
    nn = impute_nearest(need=need, donors=donors, by="age_grp", method="mean")
    nn["impute_src"] = [f"mean of {n} nearest counties ({nm})"
                        for n, nm in zip(nn["n_nb"], county_names(nn["nb_geoids"]))]

    # b. California, same age group
    st_don = d[(d["geolevl"] == "state") & d["q_flag"].isin([0, 2]) & d["mx"].notna()][["age_grp", "mx"]] \
        .rename(columns={"mx": "mx_imp"})
    st = need[~need["row_id"].isin(nn["row_id"])][["row_id", "age_grp"]].merge(st_don, on="age_grp")
    st["impute_src"] = "California, same age group"

    # Point estimate from the donors; uncertainty from the suppression rule (RSE 0.5)
    imp = pd.concat([nn[["row_id", "mx_imp", "impute_src"]], st[["row_id", "mx_imp", "impute_src"]]],
                    ignore_index=True)
    imp["se_imp"] = rse_suppressed * imp["mx_imp"]
    ci = ci_from_se(imp["mx_imp"], imp["se_imp"], cap=1)

    # rows_update(d, imp, by = "row_id")
    pos = d.set_index("row_id").index.get_indexer(imp["row_id"])
    d.iloc[pos, d.columns.get_loc("mx")] = imp["mx_imp"].to_numpy()
    d.iloc[pos, d.columns.get_loc("mx_lower")] = ci["lower"]
    d.iloc[pos, d.columns.get_loc("mx_upper")] = ci["upper"]
    d.iloc[pos, d.columns.get_loc("impute_src")] = imp["impute_src"].to_numpy()
    d.iloc[pos, d.columns.get_loc("n_imputed")] = 1

    no_donor = sorted(set(need["row_id"]) - set(imp["row_id"]))
    if no_donor:
        warn(f"{len(no_donor)} suppressed county cell(s) have no donor — set to q_flag 3.")
        m = d["row_id"].isin(no_donor)
        d.loc[m, "q_flag"] = 3
        d.loc[m, "impute_src"] = "no donor"

    return d.drop(columns=["row_id", "is_output"])


# =============================================================================
# D. Clean, impute, write (SFBA counties + state only)
# =============================================================================

chis_clean = {nm: clean_chis(chis, o["age_recode"], o["otcm_suffix"]) for nm, o in chis_outputs.items()}

n_cty = chis_clean["adult"].loc[chis_clean["adult"]["geolevl"] == "county", "geoid"].nunique()
msg(f"California counties available as neighbours: {n_cty}")

chis_imp = {}
for nm, x in chis_clean.items():
    y = impute_chis(x)
    chis_imp[nm] = y[(y["geolevl"] == "state") | y["geoid"].isin(C.sfba_fips)].reset_index(drop=True)

for nm, d in chis_imp.items():
    msg(f"\n--- {nm} asthma: {len(d)} rows ---")
    show(d.groupby(["geolevl", "q_flag"]).size().reset_index(name="n"))
    if (d["n_imputed"] > 0).any():
        show(d[d["n_imputed"] > 0].groupby(["lctn_nm", "age_grp", "impute_src"]).size().reset_index(name="n"))

    v = d[d["mx"].notna()]
    ok = ((v["mx_lower"] <= v["mx"] + 1e-12) & (v["mx"] <= v["mx_upper"] + 1e-12))
    if not ok[v["mx_lower"].notna() & v["mx_upper"].notna()].all():
        warn(f"{nm}: some CIs do not contain the rate.")
    if (d["mx"].isna() & (d["q_flag"] != 3)).any():
        warn(f"{nm}: missing rates outside q_flag 3.")
    if d["geoid"].isna().any():
        stop(f"{nm}: missing geoid for " + ", ".join(pd.unique(d.loc[d["geoid"].isna(), "lctn_nm"])))

    out = d[["geoid", "geolevl", "lctn_nm", "age_grp", "sex_grp", "race_grp", "otcm_nm", "year", "source",
             "mx_name", "mx", "mx_lower", "mx_upper", "q_flag", "n_imputed", "impute_src"]]
    check_outcome(out, f"CHIS {nm} asthma")
    write_csv(out, chis_outputs[nm]["file"])
    msg("Saved ", chis_outputs[nm]["file"])
