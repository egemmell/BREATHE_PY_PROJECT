"""
breathe_hia/outcomes.py — checks and imputation for cleaned baseline outcome
files (Python port of R/outcomes.R).

Settings (race_labels, race_grps, sex_codes, outcome_cols, mx_names, FIPS
codes, geoid_nchar) live in config.py; this module only defines functions.
"""

import numpy as np
import pandas as pd

import config as C
from breathe_hia import geo
from breathe_hia.io import msg, warn, stop


def check_outcome(d, name):
    """Every cleaned outcome dataset passes this before it is written.

    Stops on any problem; warns if rates look like per 1,000 / per 100,000;
    returns d.
    """
    miss = [c for c in C.outcome_cols if c not in d.columns]
    if miss:
        stop(f"{name}: missing column(s) {', '.join(miss)}")

    # Codes and labels (config.py)
    for col, allowed, what in (("race_grp", C.race_grps, "race_labels"),
                               ("sex_grp", C.sex_codes, "sex_codes"),
                               ("mx_name", C.mx_names, "mx_names")):
        bad = [v for v in pd.unique(d[col]) if v not in allowed]
        if bad:
            stop(f"{name}: {col} not in {what}: {', '.join(map(str, bad))}")

    # Ages: every row has a band; aggregate rows removed in the cleaning script
    if d["age_grp"].isna().any():
        stop(f"{name}: {int(d['age_grp'].isna().sum())} rows with no age_grp.")
    agg = [a for a in pd.unique(d["age_grp"]) if a in ("All ages", "All Ages", "Age-standardized")]
    if agg:
        stop(f"{name}: aggregate age rows must be removed in the cleaning script: {', '.join(agg)}")

    # Geography: 2010-census SFBA tracts, SFBA counties, California
    bad = [v for v in pd.unique(d["geolevl"]) if v not in ("tract", "county", "state")]
    if bad:
        stop(f"{name}: unknown geolevl: {', '.join(map(str, bad))}")
    want = d["geolevl"].map(C.geoid_nchar)
    n_len = int((d["geoid"].astype(str).str.len() != want).sum())
    if n_len > 0:
        stop(f"{name}: {n_len} geoids have the wrong length for their geolevl.")

    bad = list(pd.unique(d.loc[(d["geolevl"] == "county") & ~d["geoid"].isin(C.sfba_fips), "geoid"]))
    bad += list(pd.unique(d.loc[(d["geolevl"] == "state") & (d["geoid"] != C.ca_fips), "geoid"]))
    if (d["geolevl"] == "tract").any():
        # Valid: any 2010 SFBA tract, water-only included (tracts of all blocks).
        # Coverage: land tracts only, since persons are assigned to land blocks.
        all_tracts = set(geo.geo_parent(geo.sfba_block_geoids(land_only=False), "tract"))
        land_tracts = geo.sfba_tract_geoids()
        tr = d.loc[d["geolevl"] == "tract", "geoid"]
        bad += list(pd.unique(tr[~tr.isin(all_tracts)]))
        n_miss = len(set(land_tracts) - set(tr))
        if n_miss > 0:
            msg(f"{name}: {n_miss} of {len(land_tracts)} SFBA land tracts have no rate "
                "(persons there are dropped from that run).")
    if bad:
        stop(f"{name}: {len(bad)} geoids are not 2010 SFBA tracts / SFBA counties / CA, e.g. "
             + ", ".join(map(str, bad[:5])))

    # One row per geography x age x sex x race for each outcome, source and year
    key = ["geoid", "age_grp", "sex_grp", "race_grp", "otcm_nm", "source", "year"]
    n_dup = int(d.duplicated(subset=key).sum())
    if n_dup > 0:
        stop(f"{name}: {n_dup} duplicated geoid x age x sex x race rows.")

    # Every row has a rate unless it is flagged as having no estimate (q_flag 3)
    bad_na = d["mx"].isna() & (d["q_flag"] != 3)
    if bad_na.any():
        ex = (d.loc[bad_na, "geoid"].astype(str) + " / " + d.loc[bad_na, "age_grp"].astype(str) + " / "
              + d.loc[bad_na, "sex_grp"].astype(str) + " / " + d.loc[bad_na, "race_grp"].astype(str))
        stop(f"{name}: {int(bad_na.sum())} rows have no rate (mx is NA) but q_flag is not 3, e.g. "
             + "; ".join(pd.unique(ex)[:3]))

    # Units: per person (or per person-year)
    mx = pd.to_numeric(d["mx"])
    if (mx < 0).any():
        stop(f"{name}: negative mx values.")
    if (mx > 1).any():
        warn(f"{name}: max mx = {mx.max():.3g} — rates above 1 suggest per 1,000 or per "
             "100,000 units; convert to per person.")

    msg(f"{name}: OK — {len(d):,} rows; race_grp: {', '.join(sorted(map(str, pd.unique(d['race_grp']))))}")
    return d


# -----------------------------------------------------------------------------
# Nearest-neighbour imputation of suppressed county rates
# -----------------------------------------------------------------------------
def impute_nearest(need, donors, by, k=None, method="pooled"):
    """Impute suppressed county cells from the k nearest California counties.

    For each row of `need` (a suppressed county cell), the k nearest California
    counties by centroid distance (geo.ca_county_neighbours()) that have a
    usable value in the SAME stratum (the `by` columns, e.g. age, sex, race)
    are combined. Two methods:

      "pooled" (counts available, e.g. CDC WONDER deaths): the neighbours are
        treated as one combined area,
          mx_imp = sum(count_i) / sum(pop_i)
          se_imp = sqrt(sum(count_i)) / sum(pop_i)       (Poisson)
        donors need columns count and pop.

      "mean" (only published estimates available, e.g. survey prevalences):
          mx_imp = mean(mx_i)
          se_imp = NA   (the calling script sets the uncertainty)
        donors need column mx.

    Fewer than k neighbours are used only if fewer have a value in that stratum.

      need:   DataFrame with row_id, geoid (5-digit county) and the `by` columns
      donors: DataFrame with geoid, the `by` columns and the method's columns
    Returns one row per imputed row_id: row_id, mx_imp, se_imp, n_nb,
      nb_geoids (comma-separated, nearest first), max_dist_km.
    """
    k = C.impute_k_neighbours if k is None else k
    assert method in ("pooled", "mean")
    by = [by] if isinstance(by, str) else list(by)
    vals = ["count", "pop"] if method == "pooled" else ["mx"]
    empty = pd.DataFrame({"row_id": pd.Series(dtype="int64"), "mx_imp": pd.Series(dtype=float),
                          "se_imp": pd.Series(dtype=float), "n_nb": pd.Series(dtype="int64"),
                          "nb_geoids": pd.Series(dtype=object), "max_dist_km": pd.Series(dtype=float)})
    if len(need) == 0:
        return empty

    miss = [v for v in vals if v not in donors.columns]
    if miss:
        stop(f"impute_nearest(method = '{method}'): donors need column(s) {', '.join(miss)}")

    need = need[["row_id", "geoid"] + by]
    if method == "pooled":
        ok = (np.isfinite(donors["count"].astype(float)) & np.isfinite(donors["pop"].astype(float))
              & (donors["pop"] > 0))
    else:
        ok = np.isfinite(donors["mx"].astype(float))
    donors = donors.loc[ok, ["geoid"] + by + vals].rename(columns={"geoid": "nb_geoid"})

    nb = geo.ca_county_neighbours()[["geoid", "nb_geoid", "dist_km"]]
    cand = need.merge(nb, on="geoid")
    cand = cand.merge(donors, on=["nb_geoid"] + by)
    if len(cand) == 0:
        return empty

    # Nearest first; equal distances in FIPS order (as base R's merge() sorts by key)
    cand = cand.sort_values(["row_id", "dist_km", "nb_geoid"], kind="stable")
    cand = cand[cand.groupby("row_id").cumcount() < k]

    rows = []
    for rid, g in cand.groupby("row_id", sort=True):
        if method == "pooled":
            est = (g["count"].sum() / g["pop"].sum(), np.sqrt(g["count"].sum()) / g["pop"].sum())
        else:
            est = (g["mx"].mean(), np.nan)
        rows.append({"row_id": rid, "mx_imp": est[0], "se_imp": est[1], "n_nb": len(g),
                     "nb_geoids": ",".join(g["nb_geoid"]), "max_dist_km": g["dist_km"].max()})
    return pd.DataFrame(rows)


def ci_from_se(mx, se, cap=np.inf):
    """Log-scale 95% CI around an imputed rate from its SE (delta method:
    se_log = se / mx), matching the lognormal rate draws in hia_person.py."""
    mx = np.asarray(mx, dtype=float)
    se = np.asarray(se, dtype=float)
    with np.errstate(divide="ignore", invalid="ignore"):
        se_log = np.where(mx > 0, se / mx, np.nan)
        return {"lower": mx * np.exp(-1.96 * se_log),
                "upper": np.minimum(cap, mx * np.exp(1.96 * se_log))}


def county_names(geoid_list):
    """County names for impute_src labels: "06041,06097" -> "Marin, Sonoma"."""
    cty = geo.load_ca_county_centroids()
    lookup = dict(zip(cty["geoid"], cty["name"]))
    return [", ".join(str(lookup.get(g, "NA")) for g in s.split(",")) for s in geoid_list]
