"""
BREATHE HIA explorer (Shiny for Python)  — Python port of the R app (app/app.R)

Run from the repo root:
    shiny run app/app.py            (add --reload while editing)
then open the address it prints (http://127.0.0.1:8000).

Paths and labels come from config.py, so set BREATHE_DATA_ROOT /
BREATHE_OUTPUT_ROOT as for the pipeline scripts.

Tabs (app/app_lib/):
  mod_baseline.py  Health outcomes at baseline — map of the combined baseline outcomes
  mod_results.py   Results map — attributable burden, or the change between two
                   scenarios, from hia_person.py (or hia_person.R)
Shared code: common.py (data, map shapes, formatting), results_data.py
(reading HIA outputs), map_helpers.py (colour scales, the leaflet map),
labels.py (wording for scenarios, sources, pollutants, outcomes).
"""

import sys
import warnings
from pathlib import Path

# Core-mode Shiny uses ui.download_button() + @render.download; the notice that
# render.download is deprecated concerns Shiny Express only.
warnings.filterwarnings("ignore", message="render.download is deprecated")

APP_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(APP_DIR.parent))   # repo root: config.py, breathe_hia/
sys.path.insert(0, str(APP_DIR))          # app_lib/

from shiny import App, reactive, ui  # noqa: E402

from app_lib.common import GeoStore, load_baseline  # noqa: E402
from app_lib.mod_baseline import baseline_server, baseline_ui  # noqa: E402
from app_lib.mod_results import results_server, results_ui  # noqa: E402


def notify(msg, duration=6, type="message"):
    """A notification in the app; printed when there is no session."""
    try:
        ui.notification_show(msg, duration=duration, type=type)
    except Exception:
        print(msg, flush=True)


baseline = load_baseline()
geo = GeoStore(notify=notify)          # map shapes, loaded on first use, shared by sessions
outcome_choices = sorted(baseline["otcm_nm"].dropna().unique())

# Tabs in one row beside the title at any window width; map titles above the maps
app_css = """
.navbar > .container-fluid { flex-wrap: nowrap !important; align-items: center; }
.navbar .navbar-collapse { display: flex !important; flex-basis: auto !important;
                           flex-grow: 1 !important; justify-content: flex-start !important; }
.navbar .navbar-nav, .navbar ul.nav { display: flex !important; flex-direction: row !important;
                                      flex-wrap: nowrap !important; align-items: center; gap: 1.5rem; }
.navbar .nav-link, .navbar-brand { white-space: nowrap; }
.navbar .navbar-toggler { display: none !important; }
.map-title { font-size: 14px; line-height: 1.4; margin: 0 0 8px 2px; }
.map-title-sub { color: #555; font-size: 13px; }
.leaflet-control .widget-html-content { background: rgba(255,255,255,0.92); padding: 6px 8px;
    border-radius: 4px; box-shadow: 0 1px 4px rgba(0,0,0,0.3); line-height: 1.3; font-size: 12px; }
.leaflet-control .widget-html { margin: 0; }
.leaflet-container { font-family: inherit; }
"""

navbar_args = ({"navbar_options": ui.navbar_options(collapsible=False)} if hasattr(ui, "navbar_options")
               else {"collapsible": False})

app_ui = ui.page_navbar(
    ui.nav_panel("Health outcomes at baseline", baseline_ui("baseline", outcome_choices)),
    ui.nav_panel("Results map", results_ui("results")),
    title="BREATHE HIA",
    id="main_tabs",
    theme=ui.Theme("flatly"),
    header=ui.tags.head(ui.tags.style(app_css)),
    fillable=False,
    **navbar_args,
)


def server(input, output, session):
    baseline_server("baseline", baseline, geo)
    # The Results tab reads its files when first opened, so large (block-level)
    # results don't hold up the baseline tab
    @reactive.calc
    def results_active():
        return input.main_tabs() == "Results map"

    results_server("results", geo, active=results_active)


app = App(app_ui, server)
