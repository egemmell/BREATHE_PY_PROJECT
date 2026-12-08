"""
clean_adult_asthma_prevalence_CDCPlaces.py
Current asthma prevalence, adults 18+, by census tract and county (CDC PLACES)
(Python port of clean_adult_asthma_prevalence_CDCPlaces.R)

Source: CDC PLACES 2021 release (model year 2019), crude prevalence with 95% CI,
  Socrata API (data.cdc.gov): tracts 373s-ayzu, counties pqpp-u99h.
  Read from places_raw_files (data/raw/...). A file that does not exist is
  downloaded through the API (California, CASTHMA, crude prevalence) and saved
  there, so later runs do not change if the release is revised.
  Two layouts are read, with any capitalisation of column names:
    long  one row per area x measure (API download; "Local Data for Better
          Health" CSV): LocationID, MeasureId, Data_Value_Type, Data_Value,
          Low_Confidence_Limit, High_Confidence_Limit
    wide  one row per tract ("GIS Friendly Format" CSV): TractFIPS,
          CASTHMA_CrudePrev, CASTHMA_Crude95CI ("(lower, upper)")
Geography: SFBA tracts and counties (2010-census tracts).
Units: proportion (PLACES percentages / 100), mx_name "prevalence".
Strata: adults 18+ ("18 plus"), both sexes, race_grp = "Total".
q_flag: 0 = published estimate; 3 = no estimate in PLACES for that area.

Output: data/processed/adult_current_asthma_ctract_county_2019_CDCPlaces.csv
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

import config as C  # noqa: E402
from breathe_hia.io import msg, stop, read_csv, write_csv, parse_number, str_pad, show  # noqa: E402
from breathe_hia.outcomes import check_outcome  # noqa: E402

# =============================================================================
# A. Settings
# =============================================================================

endpoints = {
    "tract": "https://data.cdc.gov/resource/373s-ayzu.json",
    "county": "https://data.cdc.gov/resource/pqpp-u99h.json",
}
_raw = C.RAW_DIR / "baseline_health_outcomes"
places_raw_files = {
    "tract": _raw / "PLACES__Census_Tract_Data_(GIS_Friendly_Format),_2021_release_20260402.csv",
    "county": _raw / "PLACES__Local_Data_for_Better_Health,_County_Data_2021_release_20260402.csv",
}
out_file = C.PROCESSED_DIR / "adult_current_asthma_ctract_county_2019_CDCPlaces.csv"

ca_state = "CA"
measure_id = "CASTHMA"
mx_type = "Crude prevalence"
batch_size = 50000

# Long-format PLACES field names (lower case; the file's names are lower-cased
# before matching).
fields = {
    "geoid": "locationid",
    "lctn_nm": "locationname",
    "state": "stateabbr",
    "measure": "measureid",
    "mx": "data_value",
    "mx_type": "data_value_type",
    "mx_lower": "low_confidence_limit",
    "mx_upper": "high_confidence_limit",
}

# =============================================================================
# B. Raw data: saved file, or API download (saved for later runs)
# =============================================================================


def download_places(endpoint):
    import requests
    where = (f"{fields['state']}='{ca_state}' AND {fields['measure']}='{measure_id}' AND "
             f"{fields['mx_type']}='{mx_type}'")
    out, offset = [], 0
    while True:
        resp = requests.get(endpoint, params={"$select": ",".join(fields.values()), "$where": where,
                                              "$limit": batch_size, "$offset": offset}, timeout=300)
        if not resp.ok:
            stop(f"PLACES API request failed: HTTP {resp.status_code}\n{resp.text}")
        batch = pd.DataFrame(resp.json())
        if len(batch) == 0:
            break
        out.append(batch)
        if len(batch) < batch_size:
            break
        offset += batch_size
    return pd.concat(out, ignore_index=True) if out else pd.DataFrame()


def read_places(level):
    """Read the saved file (or download and save it); return the raw table"""
    f = places_raw_files[level]
    if f.exists():
        d = read_csv(f, all_str=True)
        msg(f"Read {len(d)} PLACES {level} rows from {f}")
    else:
        msg(f"No saved PLACES {level} file ({f}); downloading...")
        d = download_places(endpoints[level])
        d = d.map(lambda v: v if pd.isna(v) else str(v))
        write_csv(d, f)
        msg(f"Downloaded {len(d)} rows; saved to {f}")
    return d


def standardise_places(raw, level):
    """Either layout -> one row per area: geoid, mx, mx_lower, mx_upper (percent)"""
    raw = raw.copy()
    raw.columns = [c.lower() for c in raw.columns]
    wide_prev = (measure_id + "_CrudePrev").lower()
    wide_ci = (measure_id + "_Crude95CI").lower()

    if all(c in raw.columns for c in ("tractfips", wide_prev, wide_ci)):
        # Wide (GIS friendly): one row per tract, CI as "(lower, upper)"
        ci = raw[wide_ci].str.extract(r"([0-9.]+)\s*,\s*([0-9.]+)")
        out = pd.DataFrame({"geoid": raw["tractfips"],
                            "mx": parse_number(raw[wide_prev]).values,
                            "mx_lower": pd.to_numeric(ci[0], errors="coerce").values,
                            "mx_upper": pd.to_numeric(ci[1], errors="coerce").values,
                            "state": raw["stateabbr"]})
    elif all(c in raw.columns for c in fields.values()):
        # Long: one row per area x measure x value type
        r = raw[(raw[fields["measure"]] == measure_id) & (raw[fields["mx_type"]] == mx_type)]
        out = pd.DataFrame({"geoid": r[fields["geoid"]],
                            "mx": parse_number(r[fields["mx"]]).values,
                            "mx_lower": parse_number(r[fields["mx_lower"]]).values,
                            "mx_upper": parse_number(r[fields["mx_upper"]]).values,
                            "state": r[fields["state"]]})
    else:
        stop(f"PLACES {level} file is in neither the long nor the wide (GIS friendly) layout."
             f"\n  Long needs: {', '.join(fields.values())}"
             f"\n  Wide needs: tractfips, {wide_prev}, {wide_ci}"
             f"\n  Columns found: {', '.join(raw.columns)}")
    return out[out["state"] == ca_state].drop(columns="state")


# =============================================================================
# C. Clean
# =============================================================================


def clean_places(std, level):
    d = std.copy()
    d["geoid"] = str_pad(d["geoid"], C.geoid_nchar[level])
    for v in ("mx", "mx_lower", "mx_upper"):
        d[v] = d[v] / 100                                            # percent -> proportion
    d = d[d["geoid"].str[:5].isin(C.sfba_fips)]                      # SFBA tracts / counties

    if d["geoid"].duplicated().any():
        stop(f"PLACES {level}: duplicated geoids.")

    d["geolevl"] = level
    if level == "county":
        d["lctn_nm"] = d["geoid"].map(C.sfba_lookup)
    else:
        d["lctn_nm"] = d["geoid"].str[:5].map(C.sfba_lookup) + " tract " + d["geoid"].str[5:11]
    d["age_grp"] = "18 plus"
    d["sex_grp"] = "Both"
    d["race_grp"] = C.race_labels["Total"]
    d["otcm_nm"] = "Current asthma prevalence (adults)"
    d["year"] = "2019"
    d["source"] = "CDC Places"
    d["mx_name"] = "prevalence"
    d["q_flag"] = np.where(d["mx"].isna(), 3, 0)                     # 3 = no PLACES estimate
    return d[["geoid", "geolevl", "lctn_nm", "age_grp", "sex_grp", "race_grp", "otcm_nm", "year",
              "source", "mx_name", "mx", "mx_lower", "mx_upper", "q_flag"]] \
        .sort_values("geoid", kind="stable").reset_index(drop=True)


places = {lv: clean_places(standardise_places(read_places(lv), lv), lv) for lv in ("tract", "county")}

if len(places["county"]) != len(C.sfba_fips):
    stop(f"Expected {len(C.sfba_fips)} SFBA counties, found {len(places['county'])}.")

# =============================================================================
# D. Check and write
# =============================================================================

out = pd.concat([places["tract"], places["county"]], ignore_index=True)
check_outcome(out, "CDC PLACES adult asthma, tract + county")

msg("Rows by geography and q_flag:")
show(out.groupby(["geolevl", "q_flag"]).size().reset_index(name="n"))
msg("Prevalence (%) by geography:")
show(out.groupby("geolevl")["mx"].agg(["min", "median", "max"]).mul(100).reset_index())

write_csv(out, out_file)
msg(f"Written: {out_file} ({len(out):,} rows)")
