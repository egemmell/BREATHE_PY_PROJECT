# SPHERE (Python)

**SPHERE** (Simulated Population Health Estimates from Road-transport
Exposures) is a person-level health impact assessment (HIA) pipeline for
traffic-related air pollution (PM2.5, NO2, BC) in the San Francisco Bay Area.
This repository, `BREATHE_PY_PROJECT`, is the Python implementation.

The pipeline is scenario-agnostic: nothing project-specific is coded in the
scripts. A project's scenarios and pollutant sources come from its exposure
folders (recorded in the prep folder's `manifest.csv`), and what to analyse
(comparisons, sources, health outcome runs) is set in
`config/projects/<project>.yml`.

## Setup

```bash
git clone https://github.com/<you>/BREATHE_PY_PROJECT.git
cd BREATHE_PY_PROJECT
conda env create -f environment.yml      # or: pip install -r requirements.txt
conda activate breathe-hia
python -m pytest tests                   # optional: checks the random number generator
```

## Where the data live

`data/` and `results/` are not in git. By default the scripts use `data/raw/`,
`data/processed/` and `results/` inside this repository.

To use data stored elsewhere (for example, the data folder of the R version,
`breathe-hia`), set these environment variables:

```bash
# macOS / Linux
export BREATHE_DATA_ROOT="/path/to/root"      # folder that contains data/raw
export BREATHE_OUTPUT_ROOT="/path/to/root"    # folder for data/processed and results
```

```powershell
# Windows PowerShell
$env:BREATHE_DATA_ROOT   = "C:\path\to\root"
$env:BREATHE_OUTPUT_ROOT = "C:\path\to\root"
```

`BREATHE_OUTPUT_ROOT` defaults to `BREATHE_DATA_ROOT`. Set it to a different
folder to keep one set of outputs apart from another made from the same raw
data. The cleaned outcome files and `all_baseline_outcomes.csv` have fixed
names and are overwritten by the last run; prep and results folders have
timestamps, so they never collide.

## Repository layout

```
BREATHE_PY_PROJECT/
├── config.py                   # shared settings: geography, relative risks, counterfactuals, minimum ages
├── config/projects/
│   └── port_elec.yml           # one file per project: scenarios, comparisons, sources, outcome runs
├── breathe_hia/                # functions only
│   ├── geo.py                  # census geography, California county centroids / neighbours
│   ├── outcomes.py             # check_outcome(), impute_nearest(), ci_from_se()
│   ├── io.py                   # messages and CSV reading/writing
│   └── rrng.py                 # random number generator (reproducible Monte Carlo draws)
├── scripts/
│   ├── 00_geography/           # prepare_sfba_blocks.py
│   ├── 01_population/          # prepare_pop_0_17_SEER.py
│   ├── 02_baseline_outcomes/   # 8 cleaning scripts + combine_baseline_outcomes.py
│   ├── 03_exposure/            # prepare_exposure_population.py
│   ├── 04_hia/                 # hia_person.py
│   └── tools/                  # compare_hia_runs.py, check_chis_imputation.py
├── tests/test_rrng.py
├── data/   results/            # not in git
├── environment.yml   requirements.txt
```

## Run order

| Step | Command | Writes |
|---|---|---|
| 0 | `python scripts/00_geography/prepare_sfba_blocks.py` (once) | `tl_2019_06_sfbablock10.gpkg` |
| 1 | `python scripts/01_population/prepare_pop_0_17_SEER.py` | `data/raw/population_data/pop_0_17_sex_race_county_2019.csv` |
| 2 | `python scripts/02_baseline_outcomes/clean_*.py` (any order, after step 1) | one file per outcome in `data/processed/` |
| 3 | `python scripts/02_baseline_outcomes/combine_baseline_outcomes.py` | `data/processed/all_baseline_outcomes.csv` |
| 4 | `python scripts/03_exposure/prepare_exposure_population.py port_elec` | `data/processed/port_elec/prep_<timestamp>/` |
| 5 | `python scripts/04_hia/hia_person.py port_elec [prep folder]` | `results/port_elec/hia_<geo>_<timestamp>/` |

Run the scripts from the repository root. Steps 0–3 are shared by all
projects; steps 4–5 are run per project. Step 0 only needs to run once; the
water-erased map layers it makes need `pygris` and internet access (set
`make_map_layers = False` in the script to skip them).

Step 5 uses the newest complete `prep_*` folder unless one is named, e.g.
`python scripts/04_hia/hia_person.py port_elec prep_20261130_124700`.

## Where settings live

| Setting | Where |
|---|---|
| Analysis geography (`analysis_geo`: tract, block group or block) | `config.py` |
| Relative risks (`rr_table`), which RR each pollutant uses (`rr_keys`) | `config.py` |
| Counterfactual concentrations for burden analyses (`counterfactuals`) | `config.py` |
| Minimum age per outcome for adult-derived RRs (`outcome_min_age`) | `config.py` |
| Scenarios, pollutant column names, source and scenario labels | `config/projects/<project>.yml` |
| Comparisons to run (`comparisons`) and sources (`hia_sources`) | `config/projects/<project>.yml` |
| Health outcome runs (`run_specs`) | `config/projects/<project>.yml` |
| Monte Carlo draws (`n_sim`), seed, imputed-rate draw sharing | `hia_person.py`, section A3 |
| Age bands of each baseline-rate source (`age_lookups`) | `hia_person.py`, section B |

Settings left out of a project file use `project_defaults` in `config.py`.
To check a project's resolved settings:

```bash
python -c "import config; print(config.load_project('port_elec'))"
```

### Health outcome runs

Each entry in `run_specs` is one health outcome definition:

| Field | Meaning |
|---|---|
| `run_id` | unique ID; it also seeds the Monte Carlo draws, so renaming a run changes its results slightly |
| `otcm_nm` | outcome, as in `all_baseline_outcomes.csv` and `rr_table` |
| `rate_source` | baseline-rate data source (`source` in `all_baseline_outcomes.csv`) |
| `geolevl` | geography of the baseline rates: tract, county or state |
| `age_lookup_key` | age bands of the rate source (`age_lookups` in `hia_person.py`) |
| `strata` | `[]` for age only, or `sex_grp` and/or `race_grp` |
| `q_flags` | baseline-rate cells used: 0 reliable, 1 imputed, 2 unstable |
| `label` | description written to the outputs |

Runs whose outcome has no relative risk in `rr_table` are skipped with a
warning. To add or drop a run, comment or uncomment all lines of its entry.

## How the HIA works (step 5)

Every analysis is a comparison, reference → test, for one pollutant source:

- **Baseline burden**: reference `counterfactual`, test = a scenario. The
  result is the number of cases attributable to the test scenario's
  concentrations above the counterfactual.
- **Scenario impact**: reference and test are both scenarios. The result is
  the change in cases, test − reference; negative means fewer cases under the
  test (a benefit).

For each person, the attributable fraction `1 − exp(−β × Δx)` is calculated
from their own exposure change and multiplied by the baseline rate of their
population cell (analysis geography × age band × any strata). It is then
summed over persons, never evaluated at an average exposure. Persons with
identical cell and exposure values are grouped and weighted by their count,
which gives the same result as computing each person separately.

Persons younger than the outcome's minimum age (`outcome_min_age`) are
excluded, and persons in cells without a baseline rate are dropped (the share
is reported as `pct_pop_excluded`). With race strata, persons with no rate
for their race group get the "Total" rate.

**Uncertainty (Monte Carlo).** Each of `n_sim` draws takes one β from the
relative-risk confidence interval and one baseline rate per rate cell from
its confidence interval (lognormal). Imputed copies of one rate share a draw.
Summaries are summed within each draw, then the median and 95% uncertainty
interval are taken across draws. Seeds depend only on the run and the RR key,
so every comparison and source uses the same draws, and reruns with the same
inputs give the same results.

### Outputs

`results/<project>/hia_<analysis_geo>_<timestamp>/`

| File | Contents |
|---|---|
| `<reference>_vs_<test>/<source>/totals.csv` | study-area totals per run × pollutant: point estimate, median, 95% UI, % of cases (PAF for a burden), % change in attributable burden |
| `.../totals_wide.csv` | the same, one column per pollutant |
| `.../by_geo.csv` | by analysis geography; `by_tract.csv` (block-group and block analyses), `by_county.csv`, `by_rate_geo.csv` |
| `.../by_age.csv`, `by_race.csv`, `by_sex.csv` | by age band and strata |
| `.../cells_long.csv` | every population cell (not written for block analyses) |
| `totals_all.csv` | every comparison × source × run × pollutant |
| `hia_config.json` | settings used: prep folder, comparisons, relative risks, counterfactuals, minimum ages, run specs, seed, `n_sim` |

Every output row records its run settings (outcome, rate source and
geography, strata, q_flags, RR key, counterfactual, `min_age`, `n_sim`).

## Comparing two analyses (sensitivity analysis)

`scripts/tools/compare_hia_runs.py` compares two `hia_*` folders of a project,
for example after changing a minimum age, q_flags, relative risks or the prep.
In section A of the script, set `run_a` (reference) and `run_b` (alternative)
to the folder names, e.g. `"hia_tract_20261207_103531"`; `None` uses the
newest folder for B and the second newest for A. Everything both folders have
in common is compared (comparisons, sources, runs, pollutants).

It reports the settings that differ (from the totals and `hia_config.json`),
study-area totals with their 95% UIs, and agreement by area, and writes
`settings_compare.csv`, `config_compare.csv`, `rr_compare.csv`,
`totals_compare.csv`, `geo_compare.csv`, `summary_by_run.csv` and plots to
`results/<project>/sensitivity/<A>_vs_<B>_<timestamp>/`.

## Raw inputs

| Folder | Files |
|---|---|
| `data/raw/baseline_health_outcomes/` | IHME, USALEEP, CDC WONDER, CHIS, CDC PLACES, HCAI and GBD baseline rates |
| `data/raw/population_data/` | SEER population (children 0–17 by sex and race) |
| `data/raw/simulated_population/` | ActivitySim persons file |
| `data/raw/exposure_data/<project>/<scenario>/` | IMPACTS `<source>_concentrations.parquet`, one per pollutant source |

The CHIS and PLACES cleaning scripts download their files if they are
missing.
