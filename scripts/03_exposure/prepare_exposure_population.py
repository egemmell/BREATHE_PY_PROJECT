"""
prepare_exposure_population.py
Joins IMPACTS concentration grids to the simulated population's home locations.
(Python port of prepare_exposure_population.R)

Scenario-agnostic: the project, its scenarios and its sources are all taken from
folder and file names; nothing project-specific is coded here.

Run as:  python scripts/03_exposure/prepare_exposure_population.py <project>   (default: port_elec)

Inputs
  config.py                      study area, analysis geography, population file
  config/projects/<project>.yml  scenarios, grid_scenario, pollutant column names, plot labels
  data/raw/exposure_data/<project>/<scenario>/**/<source>_concentrations.parquet
    scenario = folder name (e.g. baseline, BF-06EP)
    source   = file name minus "_concentrations.parquet", unchanged
    columns: aermod_cell_id, the input columns in pollutant_cols, geometry (WKB)
  A source may be absent from some scenarios; that scenario then has no file for it.

Method
  1. Each person is assigned ONCE to a census polygon at prep_geo (default
     "block") and to a grid cell (largest file with geometry in grid_scenario).
  2. Every concentration file is matched to people by aermod_cell_id, so each
     person has the same cell and geoid in every output. The script stops if
     a file lacks a cell where people live.
  Comparisons between scenarios (delta = test - reference) are made in
  hia_person.py, so any two scenarios can be compared without re-running prep.

Outputs: data/processed/<project>/prep_<timestamp>/
  population.parquet                ind_id, hsld_id, geoid (prep_geo level), age, sex, race,
                                    aermod_cell_id
  exposure/<scenario>/<source>.parquet  geoid, ind_id, one column per pollutant
  manifest.csv                      one row per exposure file, with QA stats
  population_qa.csv                 prep_geo; persons read, snapped, dropped, deduplicated
  input_inventory.csv               every input file found, with schema checks
  prep_config.json                  resolved settings, scenarios and grid file
                                    (prep_config.rds in the R version)

  All files are sorted by ind_id. The folder has the same layout as one
  written by the R script, so either HIA script can read it.
"""

import json
import re
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import geopandas as gpd  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402
import shapely  # noqa: E402

import config as C  # noqa: E402
from breathe_hia import geo  # noqa: E402
from breathe_hia.io import msg, warn, stop, read_csv, write_csv, show  # noqa: E402

# =============================================================================
# A. Settings
# =============================================================================

script_name = "prep"
prep_timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

# ---- A1. Project ------------------------------------------------------------
project = sys.argv[1] if len(sys.argv) >= 2 else "port_elec"
cfg = C.load_project(project)

# ---- A2. Paths --------------------------------------------------------------
exp_root = cfg["paths"]["exposure_raw"]
conc_suffix = "_concentrations.parquet"
out_dir = cfg["paths"]["processed"] / f"{script_name}_{prep_timestamp}"
# out_dir is created in B4, after every input check passes.


def name_ok(x):
    return re.fullmatch(r"[A-Za-z0-9_-]+", x) is not None   # safe in file and folder names


# ---- A3. Scenarios = folders -------------------------------------------------
if not exp_root.is_dir():
    stop(f"Exposure folder not found: {exp_root}")

scenarios = cfg["scenarios"]
if scenarios is None:
    scenarios = sorted([p.name for p in exp_root.iterdir() if p.is_dir()], key=lambda s: (s.lower(), s))
    scenarios = [s for s in scenarios if not re.search(cfg["scenario_exclude"], s)]
scenarios = [str(s) for s in scenarios]
if not scenarios:
    stop(f"No scenario folders found in {exp_root}")

missing_dirs = [s for s in scenarios if not (exp_root / s).is_dir()]
if missing_dirs:
    stop(f"Scenario folder(s) not found in {exp_root}: {', '.join(missing_dirs)}")
if not all(name_ok(s) for s in scenarios):
    stop("Scenario names may only use letters, digits, '_' and '-': "
         + ", ".join(s for s in scenarios if not name_ok(s)))
if cfg["grid_scenario"] not in scenarios:
    stop(f"grid_scenario '{cfg['grid_scenario']}' is not among the scenarios.")

# ---- A4. Sources = file stems -----------------------------------------------
def rel_to_root(f):
    """Input paths are recorded relative to DATA_ROOT (data/raw/...), as in the R version."""
    try:
        return Path(f).relative_to(C.DATA_ROOT).as_posix()
    except ValueError:
        return str(f)


def abs_path(f):
    return Path(f) if Path(f).is_absolute() else C.DATA_ROOT / f



rows = []
for sc in scenarios:
    for f in sorted((exp_root / sc).rglob(f"*{conc_suffix}"), key=lambda p: (str(p).lower(), str(p))):
        rows.append({"scenario": sc, "source": f.name[: -len(conc_suffix)], "path": rel_to_root(f)})
inventory = pd.DataFrame(rows, columns=["scenario", "source", "path"])

empty = [s for s in scenarios if s not in set(inventory["scenario"])]
if empty:
    stop(f"No concentration files in scenario folder(s): {', '.join(empty)}")

bad_src = sorted({s for s in inventory["source"] if not name_ok(s)})
if bad_src:
    stop("Source names may only use letters, digits, '_' and '-': " + ", ".join(bad_src))

dup = inventory.assign(key=inventory["source"].str.lower()).groupby(["scenario", "key"]).size()
dup = dup[dup > 1]
if len(dup):
    stop("Same source twice in a scenario (nested folders or case): "
         + ", ".join(f"{a}/{b}" for a, b in dup.index))

# ---- A5. Report -------------------------------------------------------------
msg(f"Project: {project} | scenarios: {', '.join(scenarios)} | grid from: {cfg['grid_scenario']}")
msg("Which sources are in which scenario:")
print(pd.crosstab(inventory["source"], inventory["scenario"]).reindex(columns=scenarios, fill_value=0)
      .to_string(), flush=True)

# =============================================================================
# B. Check concentration file contents (schema and row counts only)
# =============================================================================

required_cols = ["aermod_cell_id"] + list(cfg["pollutant_cols"].values())


def schema_info(p):
    pf = pq.ParquetFile(abs_path(p))
    cols = pf.schema_arrow.names
    return {"n_cells": int(pf.metadata.num_rows),
            "missing_cols": ", ".join(c for c in required_cols if c not in cols),
            "has_geometry": "geometry" in cols}


inventory = pd.concat([inventory, pd.DataFrame([schema_info(p) for p in inventory["path"]])], axis=1)

# ---- B1. Required columns in every file ------------------------------------
bad = inventory[inventory["missing_cols"] != ""]
if len(bad):
    stop("Concentration file(s) missing column(s):\n"
         + "\n".join(f"  {r.scenario}/{r.source}: {r.missing_cols}" for r in bad.itertuples()))

# ---- B2. Grid file: largest file with geometry in grid_scenario ------------
g = inventory[(inventory["scenario"] == cfg["grid_scenario"]) & inventory["has_geometry"]]
if len(g) == 0:
    stop(f"No file in grid_scenario '{cfg['grid_scenario']}' has a geometry column.")
grid_file = g.assign(_n=-g["n_cells"]).sort_values(["_n", "source"], kind="stable").iloc[0]
msg(f"Grid for locating people: {grid_file['scenario']}/{grid_file['source']} "
    f"({grid_file['n_cells']:,} cells)")

# ---- B3. Sources not in every scenario (information only) ------------------
n_sc = inventory.groupby("source").size()
partial = n_sc[n_sc < len(scenarios)]
if len(partial):
    msg("Sources not in every scenario (no exposure file where absent): " + ", ".join(partial.index))

# ---- B4. Create output folder and record inputs ----------------------------
(out_dir / "exposure").mkdir(parents=True, exist_ok=True)
write_csv(inventory, out_dir / "input_inventory.csv")
prep_record = {**{k: v for k, v in cfg.items() if k != "paths"},
               "paths": {k: str(v) for k, v in cfg["paths"].items()},
               "prep_timestamp": prep_timestamp, "scenarios": scenarios, "grid_file": grid_file["path"]}
with open(out_dir / "prep_config.json", "w", encoding="utf-8") as fh:
    json.dump(prep_record, fh, indent=2)

# =============================================================================
# C. Population (once) — recode and locate homes
# =============================================================================

pop = pd.read_csv(C.population_file,
                  usecols=["person_id", "household_id", "age", "sex", "hispanic", "race_id", "home_x", "home_y"])
hisp = pd.to_numeric(pop["hispanic"])
rid = pd.to_numeric(pop["race_id"])
# IHME race/ethnicity, labels from config.race_labels (must match race_grp in
# the baseline outcome data). "Other" (non-Hispanic other or multiple races)
# has no IHME rate: hia_person.py gives it the Total rate.
race = np.select(
    [hisp == 1, rid == 1, rid == 2, rid.isin([3, 4, 5]), rid.isin([6, 7]), rid.isin([8, 9])],
    [C.race_labels["Hispanic"], C.race_labels["White"], C.race_labels["Black"], C.race_labels["AIAN"],
     C.race_labels["Asian"], "Other"], default="__NA__")
sex_num = pd.to_numeric(pop["sex"], errors="coerce")
sex = pop["sex"].astype(str).where(sex_num.isna(), sex_num.map(lambda v: f"{v:g}" if pd.notna(v) else v))
sex = sex.replace({"1": "Male", "2": "Female"})

pop = gpd.GeoDataFrame(
    {"ind_id": pop["person_id"], "hsld_id": pop["household_id"], "age": pop["age"], "sex": sex,
     "race": pd.Series(race, dtype=object).replace("__NA__", None)},
    geometry=gpd.points_from_xy(pop["home_x"], pop["home_y"]), crs=C.pop_crs).to_crs(cfg["grid_crs"])

n_pop = len(pop)

if pop["ind_id"].duplicated().any():
    stop(f"Population file has duplicate person_id values: {int(pop['ind_id'].duplicated().sum())} rows.")

n_race_na = int(pop["race"].isna().sum())
n_sex_bad = int((~pop["sex"].isin(["Male", "Female"])).sum())
if n_race_na + n_sex_bad > 0:
    warn(f"Unrecognised codes: race NA for {n_race_na:,} persons, sex not 1/2 for {n_sex_bad:,} persons.")

# =============================================================================
# D. Census geography (once) — blocks by default, so one prep serves every level
# =============================================================================

# prep_geo: the finest level the HIA can use with this prep. "block" (default)
# serves block, block-group and tract analyses. "tract" is faster but serves
# tract analyses only.
prep_geo = "block"
snap_max_m = 500   # homes outside every land polygon are snapped to the nearest one within this distance

assert prep_geo in ("tract", "block_group", "block")
prep_geo_len = C.geoid_nchar[prep_geo]

# Exact (unclipped) TIGER/Line polygons at prep_geo, in the grid CRS. Blocks:
# land blocks only (water-only blocks have no residents); homes outside a land
# block are snapped to the nearest one below.
gsrc = geo.load_sfba_blocks(land_only=True) if prep_geo == "block" else geo.load_sfba_geo(prep_geo, map=False)
geo_poly = gpd.GeoDataFrame({"geoid": gsrc["GEOID"].values}, geometry=gsrc.geometry.values,
                            crs=gsrc.crs).to_crs(cfg["grid_crs"]).reset_index(drop=True)

if (geo_poly["geoid"].str.len() != prep_geo_len).any():
    stop(f"Some {prep_geo} GEOIDs are not {prep_geo_len} characters long.")


def join_points(points, polys):
    """st_join(points, polys, st_intersects): one row per (point, polygon) hit,
    in point order then polygon order; positions of the polygons (-1 = none)."""
    tree = shapely.STRtree(polys.geometry.values)
    pi, gi = tree.query(points.geometry.values, predicate="intersects")
    order = np.lexsort((gi, pi))
    return pi[order], gi[order]


pt_idx, poly_idx = join_points(pop, geo_poly)
hit = np.zeros(n_pop, dtype=bool)
hit[pt_idx] = True

# Left join: every person keeps a row; people with no polygon get NA
pg_rows = np.concatenate([pt_idx, np.flatnonzero(~hit)])
pg_poly = np.concatenate([poly_idx, np.full((~hit).sum(), -1)])
o = np.argsort(pg_rows, kind="stable")
pg_rows, pg_poly = pg_rows[o], pg_poly[o]

n_snapped = 0
no_geo = pg_poly == -1
if no_geo.any():
    tree = shapely.STRtree(geo_poly.geometry.values)
    pts = pop.geometry.values[pg_rows[no_geo]]
    (qi, ti), dist = tree.query_nearest(pts, return_distance=True, all_matches=True)
    near = pd.DataFrame({"q": qi, "t": ti, "d": dist}).sort_values(["q", "t"]).drop_duplicates("q")
    near = near.set_index("q").reindex(range(len(pts)))
    ok = (near["d"] <= snap_max_m).to_numpy()
    idx = np.flatnonzero(no_geo)
    pg_poly[idx[ok]] = near["t"].to_numpy()[ok].astype(int)
    n_snapped = int(ok.sum())
    msg(f"Snapped {n_snapped} persons to nearest {prep_geo} (max {max([0.0] + list(near['d'][ok])):.0f} m); "
        f"{int((~ok).sum())} left unassigned.")
    keep = pg_poly != -1
    pg_rows, pg_poly = pg_rows[keep], pg_poly[keep]

n_boundary_dup = int(pd.Series(pg_rows).duplicated().sum())
first = ~pd.Series(pg_rows).duplicated().to_numpy()        # one match for homes on a boundary
pg_rows, pg_poly = pg_rows[first], pg_poly[first]
pop_geo = pop.iloc[pg_rows].reset_index(drop=True)
pop_geo["geoid"] = geo_poly["geoid"].to_numpy()[pg_poly]

pop_qa = {
    "prep_geo": prep_geo,
    "tiger_year": C.tiger_year,
    "n_pop": n_pop,
    "n_snapped": n_snapped,
    "n_dropped": n_pop - len(pop_geo),
    "n_boundary_dup": n_boundary_dup,
    "n_race_na": n_race_na,
    "n_sex_bad": n_sex_bad,
}
msg(f"Persons: {n_pop:,} | outside SFBA {prep_geo}s (dropped): {pop_qa['n_dropped']:,} | "
    f"on boundaries (deduplicated): {n_boundary_dup:,}")

del pop, geo_poly

# =============================================================================
# E. Person -> grid cell (once, from the grid file chosen in B2)
# =============================================================================


def read_grid(path):
    t = pd.read_parquet(path, columns=["aermod_cell_id", "geometry"])
    return gpd.GeoDataFrame({"aermod_cell_id": t["aermod_cell_id"]},
                            geometry=shapely.from_wkb(t["geometry"].to_numpy()), crs=cfg["grid_crs"])


grid = read_grid(abs_path(grid_file["path"]))

if grid["aermod_cell_id"].duplicated().any():
    stop(f"Grid file has duplicate aermod_cell_id values: {grid_file['path']}")

pi, gi = join_points(pop_geo, grid)
person_cell = pop_geo.drop(columns="geometry").iloc[pi].reset_index(drop=True)
person_cell["aermod_cell_id"] = grid["aermod_cell_id"].to_numpy()[gi]
person_cell = pd.DataFrame(person_cell)

n_cell_dup = int(person_cell["ind_id"].duplicated().sum())
person_cell = person_cell.drop_duplicates("ind_id")                       # homes on a cell edge
person_cell = person_cell.sort_values("ind_id", kind="stable").reset_index(drop=True)   # every output file uses this row order

pop_qa.update({"n_outside_grid": len(pop_geo) - len(person_cell),
               "n_cell_dup": n_cell_dup,
               "n_final": len(person_cell)})

msg(f"Persons outside the grid (dropped): {pop_qa['n_outside_grid']:,} | "
    f"on cell edges (deduplicated): {n_cell_dup:,}")

cells_used = pd.unique(person_cell["aermod_cell_id"])
del pop_geo, grid

# =============================================================================
# F. Population file (once)
# =============================================================================

f_pop = out_dir / "population.parquet"
person_cell[["ind_id", "hsld_id", "geoid", "age", "sex", "race", "aermod_cell_id"]] \
    .to_parquet(f_pop, index=False)
write_csv(pd.DataFrame([pop_qa]), out_dir / "population_qa.csv")

msg(f"\nSaved {f_pop} ({len(person_cell):,} persons, {person_cell['geoid'].nunique():,} {prep_geo}s)")

# =============================================================================
# G. Read one concentration file (cells where people live only)
# =============================================================================

pollutants = list(cfg["pollutant_cols"])   # output names, e.g. PM25, NO2, BC


def read_conc(path, label):
    conc = pd.read_parquet(path, columns=["aermod_cell_id"] + list(cfg["pollutant_cols"].values()))
    conc = conc.rename(columns={v: k for k, v in cfg["pollutant_cols"].items()})
    if conc["aermod_cell_id"].duplicated().any():
        stop(f"{label}: duplicated aermod_cell_id in concentration file.")
    miss = np.setdiff1d(cells_used, conc["aermod_cell_id"].to_numpy())
    if len(miss):
        stop(f"{label}: {len(miss)} grid cells used by the population are missing — "
             "this file's grid differs from the grid used to locate people.")
    return conc[conc["aermod_cell_id"].isin(cells_used)].reset_index(drop=True)


# =============================================================================
# H. One slim exposure file per scenario x source
# =============================================================================

inventory = inventory.assign(_s=inventory["scenario"].map({s: i for i, s in enumerate(scenarios)})) \
    .sort_values(["_s", "source"], kind="stable").drop(columns="_s").reset_index(drop=True)
manifest = []

for i, r in inventory.iterrows():
    sc, s = r["scenario"], r["source"]
    if i == 0 or sc != inventory.loc[i - 1, "scenario"]:
        msg(f"\n=== {sc} ===")

    conc = read_conc(abs_path(r["path"]), f"{sc}/{s}")
    idx = pd.Index(conc["aermod_cell_id"]).get_indexer(person_cell["aermod_cell_id"])   # every cell present

    exp = pd.DataFrame({"geoid": person_cell["geoid"].to_numpy(), "ind_id": person_cell["ind_id"].to_numpy()})
    for p in pollutants:
        exp[p] = conc[p].to_numpy()[idx]

    rel_path = f"exposure/{sc}/{s}.parquet"
    (out_dir / "exposure" / sc).mkdir(parents=True, exist_ok=True)
    exp.to_parquet(out_dir / rel_path, index=False)

    q = {"scenario": sc, "source": s, "file": rel_path, "input_path": r["path"],
         "n_cells_input": r["n_cells"], "n_persons": len(exp),
         "n_missing": int(exp[pollutants].isna().any(axis=1).sum())}
    for p in pollutants:
        v = exp[p]
        q[f"{p}_mean"] = v.mean()
        q[f"{p}_max"] = v.max() if v.notna().any() else -np.inf
        q[f"{p}_n_neg"] = int((v < 0).sum())
    manifest.append(q)

    msg(f"{s:<48} missing {q['n_missing']} | mean "
        + "  ".join(f"{p} {q[p + '_mean']:.4g}" for p in pollutants))

# =============================================================================
# I. Manifest and QA
# =============================================================================

manifest_tbl = pd.DataFrame(manifest)
write_csv(manifest_tbl, out_dir / "manifest.csv")

msg("\n=== Population-mean concentrations by scenario x source ===")
show(manifest_tbl[["scenario", "source", "n_missing"] + [c for c in manifest_tbl if c.endswith("_mean")]])

# Grid size: all input files are expected to share one grid
if manifest_tbl["n_cells_input"].nunique() > 1:
    warn("Input files have different numbers of grid cells — see n_cells_input in manifest.csv.")

# Whole scenarios that look identical (same sources, same means) usually mean a copied folder.
sig_cols = ["source"] + [c for c in manifest_tbl if c.endswith("_mean")]
sig = (manifest_tbl.sort_values(["scenario", "source"])
       .groupby("scenario")[sig_cols].apply(lambda x: "|".join(map(str, x.to_numpy().ravel()))))
dup_sc = sig[sig.duplicated(keep=False)]
if len(dup_sc):
    warn("Scenarios with identical concentrations for every source (check inputs): " + ", ".join(dup_sc.index))

if (manifest_tbl["n_missing"] > 0).any():
    warn("Some persons have missing concentrations — see n_missing in manifest.csv.")

msg(f"\nDone. Prep folder for hia_person.py: {out_dir}")
