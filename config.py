"""
config.py — central settings for the BREATHE HIA pipeline (Python version).

Python port of config.R. Settings only: functions live in breathe_hia/
(geo.py, outcomes.py, io.py, rrng.py). Every script imports this module, e.g.

    python scripts/04_hia/hia_person.py port_elec

Scripts can be run from any folder: all paths are built from DATA_ROOT and
OUTPUT_ROOT below, not from the working directory.

Where the data live
-------------------
DATA_ROOT    the folder that holds data/raw/ (inputs). Default: this repository.
OUTPUT_ROOT  the folder that receives data/processed/ and results/. Default:
             DATA_ROOT.
Set them with environment variables to share one data folder with the R
pipeline (or between collaborators) without copying anything:

    export BREATHE_DATA_ROOT=~/BREATHE/BREATHE_PROJECT      # macOS / Linux
    $env:BREATHE_DATA_ROOT = "Z:\\BREATHE\\breathe-hia"     # PowerShell

Set BREATHE_OUTPUT_ROOT as well to keep Python outputs apart from R outputs
that use the same raw data (e.g. when checking the two against each other).
"""

import os
from pathlib import Path

# -----------------------------------------------------------------------------
# Folders
# -----------------------------------------------------------------------------
REPO_ROOT   = Path(__file__).resolve().parent
DATA_ROOT   = Path(os.environ.get("BREATHE_DATA_ROOT", REPO_ROOT)).expanduser().resolve()
OUTPUT_ROOT = Path(os.environ.get("BREATHE_OUTPUT_ROOT", DATA_ROOT)).expanduser().resolve()

RAW_DIR       = DATA_ROOT / "data" / "raw"
PROCESSED_DIR = OUTPUT_ROOT / "data" / "processed"
RESULTS_DIR   = OUTPUT_ROOT / "results"

# -----------------------------------------------------------------------------
# Study area
# -----------------------------------------------------------------------------
# San Francisco Bay Area county FIPS codes (9 counties)
sfba_fips = ["06001", "06013", "06041", "06055", "06075",
             "06081", "06085", "06095", "06097"]

# County-only FIPS (3-digit, for tract-level filtering)
sfba_fips_3 = ["001", "013", "041", "055", "075", "081", "085", "095", "097"]

# County names (for datasets that use names instead of FIPS)
sfba_names = ["Alameda", "Contra Costa", "Marin", "Napa", "San Francisco",
              "San Mateo", "Santa Clara", "Solano", "Sonoma"]

# FIPS -> name
sfba_lookup = dict(zip(sfba_fips, sfba_names))

# State FIPS
ca_fips = "06"

# All 58 California counties (FIPS -> name). Used for nearest-county imputation
# (neighbours outside the SFBA) and to match datasets that give county names.
_ca_names = [
    "Alameda", "Alpine", "Amador", "Butte", "Calaveras", "Colusa", "Contra Costa",
    "Del Norte", "El Dorado", "Fresno", "Glenn", "Humboldt", "Imperial", "Inyo",
    "Kern", "Kings", "Lake", "Lassen", "Los Angeles", "Madera", "Marin", "Mariposa",
    "Mendocino", "Merced", "Modoc", "Mono", "Monterey", "Napa", "Nevada", "Orange",
    "Placer", "Plumas", "Riverside", "Sacramento", "San Benito", "San Bernardino",
    "San Diego", "San Francisco", "San Joaquin", "San Luis Obispo", "San Mateo",
    "Santa Barbara", "Santa Clara", "Santa Cruz", "Shasta", "Sierra", "Siskiyou",
    "Solano", "Sonoma", "Stanislaus", "Sutter", "Tehama", "Trinity", "Tulare",
    "Tuolumne", "Ventura", "Yolo", "Yuba"]
ca_county_names = {f"{ca_fips}{i:03d}": n for i, n in zip(range(1, 116, 2), _ca_names)}
assert [ca_county_names[f] for f in sfba_fips] == sfba_names, \
    "sfba_lookup must agree with ca_county_names"

# -----------------------------------------------------------------------------
# Analysis geography
# -----------------------------------------------------------------------------
# "block" (default), "block_group" or "tract". The smallest geography results
# are built on. Persons are always assigned to BLOCKS in the prep; block groups
# and tracts are the first 12 / 11 characters of the block GEOID. Baseline
# outcome rates keep their own geography (tract / county / state).
analysis_geo = "tract"
assert analysis_geo in ("tract", "block", "block_group")

# GEOID lengths (state 06 | county 06001 | tract 06001400100 |
# block group 060014001001 | block 060014001001000)
geoid_nchar = {"state": 2, "county": 5, "tract": 11, "block_group": 12, "block": 15}
analysis_geo_len = geoid_nchar[analysis_geo]

# -----------------------------------------------------------------------------
# Census boundaries: vintage and source
# -----------------------------------------------------------------------------
# All geographies are 2010-census definitions (2010 blocks, block groups and
# tracts). TIGER/Line releases 2011-2019 use these; 2020 and later use 2020
# definitions, which do NOT match the 2010 block GEOIDs in the prep output.
tiger_year = 2019
assert 2011 <= tiger_year <= 2019, "tiger_year must be 2011-2019 (2010-census geographies)"

# "local":  read the GeoPackage written once by prepare_sfba_blocks.py
#           (analysis layers + water-erased map layers). Default: a fixed
#           snapshot, works offline.
# "pygris": download from the Census Bureau with the pygris package (the
#           Python counterpart of tigris); map layers are water-erased on the
#           fly (slow for blocks).
geo_source = "local"
assert geo_source in ("pygris", "local")

sfba_blocks_file = (RAW_DIR / "census_boundaries" / "tiger_line_shapefiles" / str(tiger_year)
                    / f"tl_{tiger_year}_06_sfbablock10.gpkg")

# California county centroids (all 58), for nearest-county imputation.
# Built once from the TIGER/Line California tract file by
# geo.load_ca_county_centroids().
ca_county_centroid_file = RAW_DIR / "census_boundaries" / f"ca_county_centroids_{tiger_year}.csv"

# Old scripts only (see geo.load_legacy_tracts())
legacy_tract_file = (RAW_DIR / "census_boundaries" / "tiger_line_shapefiles" / "2019"
                     / "tl_2019_06_sfbatract_cleaned.shp")

# -----------------------------------------------------------------------------
# Shared inputs (the same for every project)
# -----------------------------------------------------------------------------
population_file = (RAW_DIR / "simulated_population"
                   / "sfbay-tr_capacity_1_5-20230608_activitysim_data_persons.csv")
pop_crs = 4269    # home_x / home_y (NAD83 lon/lat)

# Combined baseline outcomes: written by combine_baseline_outcomes.py, read by hia_person.py
baseline_outcomes_file = PROCESSED_DIR / "all_baseline_outcomes.csv"

# Minimum age for outcomes whose relative risks come from adult studies.
# Used by hia_person.py (persons below it are excluded from the run) and by
# the app (age groups below it are not offered). Though the RRs are based on
# ages 18+, the mortality baseline rates are only available in 5-year age
# groups (e.g. 15-19): only ages 18+ are included, and the 15-19 baseline
# rate is applied to 18 and 19 year-olds.
outcome_min_age = {
    "All-cause mortality": 18,
    "Ischemic heart disease mortality": 18,
    "Lung cancer mortality": 18,
}

# -----------------------------------------------------------------------------
# Relative risks (hia_person.py)
# -----------------------------------------------------------------------------
# One row per exposure x outcome. RR per `increment` of the exposure
# (ug/m3); hia_person.py uses beta = log(RR) / increment, with the 95% CI
# giving the SE of beta. `exposure` is the RR key (rr_keys below), not the
# pollutant column name.
rr_columns = ["exposure", "otcm_nm", "rr_central", "rr_lower", "rr_upper", "increment", "note"]
rr_table = [
    ("NO2",       "All-cause mortality",                          1.04, 1.01, 1.06, 10, ""),
    ("BC",        "All-cause mortality",                          1.02, 1.00, 1.04,  1, ""),
    ("TotalPM25", "All-cause mortality",                          1.03, 1.01, 1.05,  5, ""),
    ("NO2",       "Ischemic heart disease mortality",             1.05, 1.03, 1.08, 10, ""),
    ("BC",        "Ischemic heart disease mortality",             1.05, 0.99, 1.11,  1, ""),
    ("TotalPM25", "Ischemic heart disease mortality",             1.07, 1.04, 1.10,  5, ""),
    ("NO2",       "Lung cancer mortality",                        1.04, 1.01, 1.07, 10, ""),
    ("BC",        "Lung cancer mortality",                        1.02, 0.88, 1.19,  1, ""),
    ("TotalPM25", "Lung cancer mortality",                        1.06, 0.99, 1.13,  5, ""),
    ("NO2",       "Current asthma prevalence (children)",         1.12, 1.02, 1.23, 10, "active asthma RR"),
    ("BC",        "Current asthma prevalence (children)",         1.25, 0.98, 1.59,  1, "active asthma RR"),
    ("NO2",       "Asthma incidence (children)",                  1.05, 0.99, 1.12, 10, "asthma onset RR"),
    ("BC",        "Asthma incidence (children)",                  1.11, 0.94, 1.31,  1, "asthma onset RR"),
    ("TotalPM25", "Asthma incidence (children)",                  1.33, 0.90, 1.98,  5, "asthma onset RR"),
    ("NO2",       "Asthma incidence (adults)",                    1.10, 1.01, 1.21, 10, "adult asthma onset RR"),
    ("NO2",       "Acute lower respiratory infection (children)", 1.09, 1.03, 1.16, 10, ""),
    ("BC",        "Acute lower respiratory infection (children)", 1.30, 0.78, 2.18,  1, ""),
]

# rr_keys: pollutant (column in the prep exposure files) -> `exposure` in
# rr_table. Kept as "TotalPM25" so Monte Carlo seeds (and results) match
# earlier runs: hia_person.py seeds each run from run_id and this key.
rr_keys = {"PM25": "TotalPM25", "NO2": "NO2", "BC": "BC"}

# Counterfactual concentration per pollutant (ug/m3), burden analyses only:
# delta = max(test - counterfactual, 0).
counterfactuals = {"PM25": 0.0, "NO2": 0.0, "BC": 0.0}

# -----------------------------------------------------------------------------
# Baseline health outcomes: race/ethnicity, sex, units, imputation
# -----------------------------------------------------------------------------
# IHME categories: Hispanic (any race) is its own group; the others are
# non-Hispanic single race. The VALUES are what race_grp (outcome data) and
# race (population) contain; the keys are handles for scripts, e.g.
# race_labels["Asian"]. Change a label here and nowhere else.
race_labels = {
    "Total": "Total",
    "Hispanic": "Hispanic",
    "White": "White",
    "Black": "Black",
    "AIAN": "American Indian / Alaskan Native",
    "Asian": "Asian / Pacific Islander",
}
race_grps = list(race_labels.values())    # allowed race_grp values
sex_codes = ["Both", "Male", "Female"]

# IHME files: race_name / sex_name -> race_grp / sex_grp. IHME calls the
# Hispanic group "Latino" and spells Asian / Pacific Islander "API" (all-cause
# file) or "Asian" (lung cancer file).
ihme_race_map = {
    "Total": race_labels["Total"],
    "Latino": race_labels["Hispanic"],
    "White": race_labels["White"],
    "Black": race_labels["Black"],
    "AIAN": race_labels["AIAN"],
    "API": race_labels["Asian"],
    "Asian": race_labels["Asian"],
}
ihme_sex_map = {"Both": "Both", "Male": "Male", "Female": "Female"}
ihme_aggregate_ages = ["All Ages", "Age-standardized"]

# Columns every cleaned outcome file has, and the allowed units of mx (per person)
outcome_cols = ["geoid", "geolevl", "lctn_nm", "age_grp", "sex_grp", "race_grp",
                "otcm_nm", "year", "source", "mx_name", "mx", "mx_lower", "mx_upper", "q_flag"]
mx_names = ["deaths per person-year", "cases per person-year", "prevalence"]

# Imputation of suppressed county rates (IHD, CHIS): the k nearest California
# counties by centroid distance (outcomes.impute_nearest()).
impute_k_neighbours = 3

# -----------------------------------------------------------------------------
# Projects: one config file per project in config/projects/{project}.yml
# -----------------------------------------------------------------------------
project_config_dir = REPO_ROOT / "config" / "projects"

project_defaults = {
    "scenarios": None,                     # None = every scenario folder
    "scenario_exclude": r"^[._]|^archive$",  # folders skipped when scenarios = None
    "grid_scenario": "baseline",           # scenario whose grid locates people
    "comparisons": None,                   # list of {reference, test}; reference "counterfactual" = burden
    "run_specs": None,                     # health outcome runs for hia_person.py (see port_elec.yml)
    "hia_sources": None,                   # pollutant sources to analyse; None = every source in the manifest
    "grid_crs": 26910,                     # IMPACTS grid (UTM 10N)
    "pollutant_cols": {"PM25": "TotalPM25", "NO2": "NO2", "BC": "BC"},  # output = input column
    "source_labels": {},                   # plot labels; file stems are used otherwise
    "scenario_labels": {},                 # plot labels; scenario folder names are used otherwise
}

# Labels for plots, maps and the app, the same for every project
# (names as in the data -> wording)
pollutant_labels = {"PM25": "PM2.5", "NO2": "NO2", "BC": "BC"}
outcome_labels = {"Current asthma prevalence (children)": "Annual child asthma prevalence"}


def load_project(project):
    """Project settings: config/projects/<project>.yml over project_defaults."""
    import copy
    import yaml
    f = project_config_dir / f"{project}.yml"
    if not f.exists():
        raise SystemExit(f"No project config found: {f}")
    with open(f, encoding="utf-8") as fh:
        user = yaml.safe_load(fh) or {}
    if not isinstance(user, dict):
        raise SystemExit(f"{f} must be a mapping of settings.")
    unknown = sorted(set(user) - set(project_defaults))
    if unknown:
        raise SystemExit(f"Unknown setting(s) in {f}: {', '.join(unknown)}\n"
                         f"  Allowed: {', '.join(project_defaults)}")
    cfg = copy.deepcopy(project_defaults)
    for k, v in user.items():
        # modifyList(): named lists are merged, anything else replaced
        if isinstance(v, dict) and isinstance(cfg.get(k), dict):
            cfg[k] = {**cfg[k], **v}
        else:
            cfg[k] = v
    for k in ("pollutant_cols", "source_labels", "scenario_labels"):
        cfg[k] = {str(a): str(b) for a, b in (cfg[k] or {}).items()}
    cfg["project"] = project
    cfg["paths"] = {
        "exposure_raw": RAW_DIR / "exposure_data" / project,
        "processed": PROCESSED_DIR / project,
        "results": RESULTS_DIR / project,
    }
    return cfg
