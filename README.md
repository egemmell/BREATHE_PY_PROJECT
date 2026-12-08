# BREATHE HIA pipeline (Python)

Person-level health impact assessment of traffic-related air pollution (PM2.5,
NO2, BC) in the San Francisco Bay Area. This is the Python version of the R
pipeline in `breathe-hia`: same steps, settings, file names and outputs.

The pipeline is scenario-agnostic. A project's scenarios and pollutant sources
come from its exposure folder and file names, and project settings are in
`config/projects/<project>.yml`.

## Same results as the R version

The scripts are line-by-line ports of the R scripts. Both versions read and
write the same files: a prep folder or a results folder from either can be used
by the other, and the R Shiny app can map Python results.

- **Random draws are the same as R's.** `breathe_hia/rrng.py` reproduces R's
  `set.seed()` / `rnorm()` (Mersenne-Twister, inversion) bit for bit, so the
  Monte Carlo medians and 95% UIs match the R results, not just within Monte
  Carlo error. `tests/test_rrng.py` checks this against values printed by R.
- **Checked on test data.** Both versions were run end to end on the same
  synthetic inputs (all raw files, 30,000 persons, 4 scenarios, 4 sources):
  - every cleaned outcome file and `all_baseline_outcomes.csv` matches to 1e-12
  - every prep output matches: same persons, blocks and grid cells
  - all 85 HIA output files have the same columns, rows and row order, with
    every value equal to about 9 significant digits. The only differences
    come from adding up many numbers in a different order.
- **Known differences** (none changes a result):
  - The R scripts save settings as `prep_config.rds` and `hia_config.rds`;
    Python saves `prep_config.json` and `hia_config.json`.
  - Rows sorted by text (e.g. `by_age.csv`) may come out in a different order
    on a Mac, where R sorts text by the computer's locale.
  - Text output uses Python's formatting.
  - The Shiny app is R only.

## Setup

```bash
git clone https://github.com/<you>/<repo>.git
cd <repo>
conda env create -f environment.yml      # or: pip install -r requirements.txt
conda activate breathe-hia
python -m pytest tests                   # optional: RNG matches R
```

## Where the data live

`data/` and `results/` are not in git. By default the scripts use `data/raw/`,
`data/processed/` and `results/` inside this repository. To use a data folder
somewhere else, for example the one the R pipeline uses, set environment
variables. Nothing needs to be copied:

```bash
# macOS / Linux
export BREATHE_DATA_ROOT=~/BREATHE/BREATHE_PROJECT          # folder that contains data/raw
export BREATHE_OUTPUT_ROOT=~/BREATHE/breathe-hia-py-out     # optional: data/processed and results go here
```
```powershell
# Windows PowerShell
$env:BREATHE_DATA_ROOT = "Z:\BREATHE\breathe-hia"
```

`BREATHE_OUTPUT_ROOT` defaults to `BREATHE_DATA_ROOT`. Set it when you want
Python outputs kept apart from R outputs made from the same raw data, e.g.
to compare the two. Otherwise the cleaned outcome files and
`all_baseline_outcomes.csv` (fixed names) are overwritten by whichever version
ran last. Prep and results folders have timestamps, so they never collide.

## Repository layout

```
breathe-hia-py/
├── config.py                   # all settings (= config.R)
├── config/projects/
│   └── port_elec.yml           # one file per project (= config/projects/port_elec.R)
├── breathe_hia/                # functions only (= R/)
│   ├── geo.py                  # census geography, California county centroids / neighbours
│   ├── outcomes.py             # check_outcome(), impute_nearest(), ci_from_se()
│   ├── io.py                   # CSV reading/writing compatible with readr
│   └── rrng.py                 # R's random number generator
├── scripts/                    # same names and order as the R scripts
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

Scripts can be run from any folder.

| Step | Command | Writes |
|---|---|---|
| 0 | `python scripts/00_geography/prepare_sfba_blocks.py` (once) | `tl_2019_06_sfbablock10.gpkg` |
| 1 | `python scripts/01_population/prepare_pop_0_17_SEER.py` | `data/raw/population_data/pop_0_17_sex_race_county_2019.csv` |
| 2 | `python scripts/02_baseline_outcomes/clean_*.py` (any order, after step 1) | one file per outcome in `data/processed/` |
| 3 | `python scripts/02_baseline_outcomes/combine_baseline_outcomes.py` | `data/processed/all_baseline_outcomes.csv` |
| 4 | `python scripts/03_exposure/prepare_exposure_population.py port_elec` | `data/processed/port_elec/prep_<timestamp>/` |
| 5 | `python scripts/04_hia/hia_person.py port_elec [prep folder]` | `results/port_elec/hia_<geo>_<timestamp>/` |

Steps 0–3 are shared by all projects; steps 4–5 are run per project. The
GeoPackage from step 0 is the same file the R script writes, so if you already
have it, skip step 0. The water-erased map layers need `pygris` and internet
access; set `make_map_layers = False` in the script to skip them.

Settings that live inside scripts (Monte Carlo draws, relative risks, run
specifications, minimum ages) are in the same sections as in the R scripts.
For example, `run_specs` and `rr_table` are in sections C and D of
`hia_person.py`.

### Checking Python results against R results

`scripts/tools/compare_hia_runs.py` compares any two `hia_*` folders, from R
or Python. Set `run_a` to an R folder and `run_b` to a Python folder made from
the same prep (section A of the script). It writes `totals_compare.csv`,
`geo_compare.csv`, `summary_by_run.csv` and plots.

## Raw inputs

The same as for the R pipeline (see the R README): IHME, USALEEP, CDC WONDER,
CHIS, CDC PLACES, HCAI, GBD and SEER files in `data/raw/baseline_health_outcomes/`
and `data/raw/population_data/`, the ActivitySim persons file in
`data/raw/simulated_population/`, and IMPACTS
`<source>_concentrations.parquet` files in
`data/raw/exposure_data/<project>/<scenario>/`. The CHIS and PLACES scripts
download their files if they are missing, as in R.
