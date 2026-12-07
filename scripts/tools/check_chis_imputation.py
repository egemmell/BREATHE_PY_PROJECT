"""
check_chis_imputation.py  (Python port of check_chis_imputation.R)
Which imputation suits suppressed CHIS child asthma prevalence (ages 0-17):
the California rate, or the mean of the k nearest counties?

1. SFBA means: the 9 SFBA county rates with suppressed counties filled by
   each method; simple and child-weighted means, next to the published-only mean.
2. Leave-one-out test: every California county WITH a published estimate is
   predicted as if it were suppressed, by
      a. the California rate (same age group)
      b. the mean of its k nearest counties with a published estimate
   and the errors are compared (mean error = bias, mean absolute error, RMSE).
   Done for all published counties and for reliable ones only (q_flag 0).

Run:  python scripts/tools/check_chis_imputation.py
"""

import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

import config as C  # noqa: E402
from breathe_hia import geo  # noqa: E402
from breathe_hia.io import msg, warn, stop, read_csv, write_csv, show  # noqa: E402

# =============================================================================
# A. Settings
# =============================================================================

chis_resource_id = "a440b99b-ccc6-473c-bea1-2baf36b05dbe"
chis_download = C.RAW_DIR / "baseline_health_outcomes" / "chis_current_asthma_ckan.csv"
chis_years = "2021-2022"
age_label = "0-17 years"
k = C.impute_k_neighbours

msg_suppressed = "Prevalence not available due to unreliable estimate"
pat_unstable = "statistically unstable"

# Children per SFBA county, for weighted means: by_county.csv of a tract-level
# HIA run (run_11s2 analysed population). None = newest hia_tract_* folder.
hia_dir = None
kids_run = "run_11s2"

# =============================================================================
# B. CHIS county rates, all California counties (as clean_chis())
# =============================================================================

ca = geo.load_ca_county_centroids()[["geoid", "name"]]


def fetch_all_ckan(resource_id, query, limit=500):
    import requests
    base_url = "https://data.chhs.ca.gov/api/3/action/datastore_search"
    offset, out = 0, []
    while True:
        r = requests.get(base_url, params={"resource_id": resource_id, "q": query, "limit": limit,
                                           "offset": offset}, timeout=300)
        recs = r.json().get("result", {}).get("records", [])
        if not recs:
            break
        out.extend(recs)
        offset += limit
    return pd.DataFrame(out)


if chis_download.exists():
    msg("Reading saved CHIS download: ", chis_download)
    raw = read_csv(chis_download, all_str=True)
else:
    msg(f"Downloading CHIS {chis_years} asthma data from CKAN...")
    raw = fetch_all_ckan(chis_resource_id, chis_years)
    if len(raw) == 0:
        stop("CKAN returned no rows (check the connection and chis_resource_id).")
    raw = raw.map(lambda v: v if pd.isna(v) else str(v))
    write_csv(raw, chis_download)
    msg(f"Saved {len(raw)} rows to {chis_download}")
for v in ("YEARS", "COUNTY", "AGE GROUP", "CURRENT PREVALENCE", "COMMENT"):
    if v not in raw.columns:
        stop(f"CHIS data has no column '{v}' (columns: {', '.join(raw.columns)}).")


def dash(x):
    return x.astype(object).str.replace("–", "-", regex=False)


d = raw.assign(YEARS=dash(raw["YEARS"]), age_raw=dash(raw["AGE GROUP"]),
               comment=raw["COMMENT"].fillna("").astype(str).str.strip(),
               mx=pd.to_numeric(raw["CURRENT PREVALENCE"], errors="coerce").astype(float) / 100)
d = d[(d["YEARS"] == chis_years) & (d["age_raw"] == age_label)]
if len(d) == 0:
    stop(f"No CHIS rows for {chis_years} / {age_label}.")

state_mx = d.loc[d["COUNTY"] == "California", "mx"]
if len(state_mx) != 1 or state_mx.isna().iloc[0]:
    stop(f"No California rate for {age_label}.")
state_mx = float(state_mx.iloc[0])

c = d[d["COUNTY"].isin(ca["name"])]
q_flag = np.select([c["comment"] == msg_suppressed, c["comment"].str.contains(pat_unstable), c["mx"].notna()],
                   [1, 2, 0], default=3)
cty = pd.DataFrame({"geoid": c["COUNTY"].map(dict(zip(ca["name"], ca["geoid"]))).values,
                    "county": c["COUNTY"].values, "mx": np.where(q_flag == 1, np.nan, c["mx"]),
                    "q_flag": q_flag})
published = cty[cty["q_flag"].isin([0, 2]) & cty["mx"].notna()]

msg(f"CHIS {chis_years}, {age_label}: {len(cty)} counties ({len(published)} published: "
    f"{int((published['q_flag'] == 0).sum())} reliable, {int((published['q_flag'] == 2).sum())} unstable; "
    f"{int((cty['q_flag'] == 1).sum())} suppressed). California: {100 * state_mx:.1f}%")

# Mean of the k nearest counties with a published estimate, excluding the county itself
nb = geo.ca_county_neighbours()
pub_mx = dict(zip(published["geoid"], published["mx"]))
names = dict(zip(ca["geoid"], ca["name"]))


def knn_mean(g):
    cand = nb[(nb["geoid"] == g) & nb["nb_geoid"].isin(published["geoid"])] \
        .sort_values("dist_km", kind="stable").head(k)
    return {"geoid": g, "mx_knn": np.mean([pub_mx[x] for x in cand["nb_geoid"]]) if len(cand) else np.nan,
            "donors": ", ".join(names[x] for x in cand["nb_geoid"])}


# =============================================================================
# C. SFBA: rates under each method, and their means
# =============================================================================

if hia_dir is None:
    root = C.load_project("port_elec")["paths"]["results"]
    dirs = sorted([p for p in root.iterdir() if p.is_dir() and re.fullmatch(r"hia_tract_\d{8}_\d{6}", p.name)],
                  reverse=True) if root.is_dir() else []
    hia_dir = dirs[0] if dirs else None
f_kids = next(iter(sorted(Path(hia_dir).rglob("by_county.csv"))), None) if hia_dir else None
if f_kids is not None:
    kd = read_csv(f_kids, dtype={"county": str})
    kids = kd[kd["run_id"] == kids_run][["county", "P"]].drop_duplicates() \
        .rename(columns={"county": "geoid", "P": "children"})
else:
    warn("No by_county.csv found: weighted means skipped (set hia_dir).")
    kids = pd.DataFrame({"geoid": C.sfba_fips, "children": np.nan})

sfba = cty[cty["geoid"].isin(C.sfba_fips)]
sfba = sfba.merge(pd.DataFrame([knn_mean(g) for g in sfba["geoid"]]), on="geoid", how="left") \
    .merge(kids, on="geoid", how="left")
sfba["status"] = sfba["q_flag"].map({0: "reliable", 1: "SUPPRESSED", 2: "unstable", 3: "none"})
sfba["mx_state"] = np.where(sfba["q_flag"] == 1, state_mx, sfba["mx"])     # published, else California
sfba["mx_knnfill"] = np.where(sfba["q_flag"] == 1, sfba["mx_knn"], sfba["mx"])   # published, else k nearest

msg("\n== SFBA counties, child asthma prevalence (%) ==")
show(pd.DataFrame({"county": sfba["county"], "status": sfba["status"], "published": (100 * sfba["mx"]).round(1),
                   "if_state": (100 * sfba["mx_state"]).round(1), "if_knn": (100 * sfba["mx_knnfill"]).round(1),
                   "knn_donors": np.where(sfba["q_flag"] == 1, sfba["donors"], ""),
                   "children": sfba["children"]})
     .assign(_s=lambda x: x["status"] != "SUPPRESSED").sort_values(["_s", "county"]).drop(columns="_s"))


def wmean(x, w):
    x, w = np.asarray(x, float), np.asarray(w, float)
    if np.isnan(w).all():
        return np.nan
    ok = ~np.isnan(x) & ~np.isnan(w)
    return np.sum(x[ok] * w[ok]) / np.sum(w[ok])


pub = sfba[sfba["q_flag"].isin([0, 2])]
means = pd.DataFrame({
    "rates": ["Published counties only", "All 9: suppressed = California rate",
              f"All 9: suppressed = mean of {k} nearest"],
    "n_counties": [len(pub), len(sfba), len(sfba)],
    "mean": 100 * np.array([pub["mx"].mean(), sfba["mx_state"].mean(), sfba["mx_knnfill"].mean()]),
    "weighted": 100 * np.array([wmean(pub["mx"], pub["children"]), wmean(sfba["mx_state"], sfba["children"]),
                                wmean(sfba["mx_knnfill"], sfba["children"])]),
})
msg("\n== SFBA mean prevalence (%), simple and weighted by children ==")
show(means.round({"mean": 2, "weighted": 2}))
msg(f"California rate: {100 * state_mx:.2f}%")

# =============================================================================
# D. Leave-one-out: predict each published county as if it were suppressed
# =============================================================================

loo = published.merge(pd.DataFrame([knn_mean(g) for g in published["geoid"]]), on="geoid", how="left")
loo["pred_state"] = state_mx
loo["err_state"] = loo["pred_state"] - loo["mx"]
loo["err_knn"] = loo["mx_knn"] - loo["mx"]
loo["sfba"] = loo["geoid"].isin(C.sfba_fips)


def score(x, label):
    ek = x["err_knn"]
    es = x["err_state"]
    return {"targets": label, "n": len(x),
            "bias_state": 100 * es.mean(), "mae_state": 100 * es.abs().mean(),
            "rmse_state": 100 * np.sqrt((es ** 2).mean()),
            "bias_knn": 100 * ek.mean(), "mae_knn": 100 * ek.abs().mean(),
            "rmse_knn": 100 * np.sqrt((ek ** 2).mean()),
            "knn_closer": (ek.abs() < es.abs())[ek.notna()].mean()}


scores = pd.DataFrame([score(loo, "All published counties"),
                       score(loo[loo["q_flag"] == 0], "Reliable only (q_flag 0)"),
                       score(loo[loo["sfba"]], "SFBA published counties")])

msg("\n== Leave-one-out errors, percentage points (prediction - published) ==")
msg("bias = mean error, mae = mean absolute error, rmse = root mean square error;")
msg("knn_closer = share of counties the nearest-county mean predicts better")
show(scores.round(2))

msg("\n== SFBA published counties: predictions ==")
s = loo[loo["sfba"]]
show(pd.DataFrame({"county": s["county"], "status": np.where(s["q_flag"] == 0, "reliable", "unstable"),
                   "published": (100 * s["mx"]).round(1), "state": (100 * s["pred_state"]).round(1),
                   "knn": (100 * s["mx_knn"]).round(1), "donors": s["donors"]}))
