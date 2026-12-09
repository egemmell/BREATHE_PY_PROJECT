"""
app/app_lib/labels.py — wording for scenarios, sources, pollutants and outcomes
(Python port of app/R/labels.R)

Where the app gets labels, first match wins:
  scenarios, sources    config/projects/<project>.yml: scenario_labels, source_labels
  pollutants, outcomes  config.py: pollutant_labels, outcome_labels
  anything else         the fallbacks below; otherwise the name as it is
"""

import config as C

fallback_labels = {
    "scenario": {"counterfactual": "Counterfactual"},
    "source": {"road_total": "All road traffic", "Total": "All road traffic"},
    "pollutant": {"PM25": "PM2.5", "NO2": "NO2", "BC": "BC"},
    "outcome": {},
}


def project_labels(project):
    """Labels for one project: project file over config.py over fallbacks. The
    project file is read fresh each time, so edits show without a restart."""
    try:
        cfg = C.load_project(project)
    except BaseException as e:   # SystemExit from load_project, or a YAML error
        print(f"Labels: couldn't load project '{project}' ({e})", flush=True)
        cfg = {}
    return {
        "scenario": {**fallback_labels["scenario"], **(cfg.get("scenario_labels") or {})},
        "source": {**fallback_labels["source"], **(cfg.get("source_labels") or {})},
        "pollutant": {**fallback_labels["pollutant"], **getattr(C, "pollutant_labels", {})},
        "outcome": {**fallback_labels["outcome"], **getattr(C, "outcome_labels", {})},
    }


def lbl(x, labels):
    return labels.get(x, x)
