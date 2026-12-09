"""
app/app_lib/mod_results.py — "Results map" tab  (Python port of app/R/mod_results.R)

Maps hia_person outputs, one comparison x source x run x pollutant:
  Attributable burden   counterfactual -> scenario: cases attributable to the
                        scenario's concentrations (white -> dark red)
  Scenario difference   reference -> test: change in attributable cases,
                        test - reference (blue = fewer, red = more)
Values are Monte Carlo medians; rates are per 100,000 analysed residents of
each unit. Study-area totals come from totals.csv (exact 95% UIs).
"""

import re
from pathlib import Path

import numpy as np
import pandas as pd
from shiny import module, reactive, render, req, ui
from shinywidgets import output_widget, render_widget

from app_lib.common import fmt_num, fmt_signed, ordinal, sort_ages
from app_lib.labels import lbl, project_labels
from app_lib.map_helpers import LeafletMap, map_height, map_title_html, result_scale
from app_lib.results_data import (case_noun, find_hia_runs, hia_run_label, list_comparisons, list_sources,
                                  per_100k, read_result_csv, result_geos, results_root, std_geoid)
from app_lib.common import geo_word


@module.ui
def results_ui():
    return ui.layout_sidebar(
        ui.sidebar(
            ui.input_select("project", "Project", choices=[]),
            ui.input_select("hia", "HIA run", choices=[]),
            ui.input_radio_buttons("analysis", None, choices={
                "burden": "Attributable burden", "impact": "Difference between scenarios"}),
            ui.input_select("comparison", "Scenario", choices=[]),
            ui.input_select("source", "Exposure source", choices=[]),
            ui.input_select("run", "Health outcome run", choices=[]),
            ui.input_select("pollutant", "Pollutant", choices=[]),
            ui.output_ui("pollutant_note"),     # pollutants not analysed for this run
            ui.input_select("geo", "Geography", choices=[]),
            ui.input_radio_buttons("metric", "Show", choices={"rate_per_100k": "Rate per 100,000"}),
            ui.accordion(
                ui.accordion_panel(
                    "Colour scale",
                    ui.input_radio_buttons("trans", None, inline=True,
                                           choices={"sqrt": "Square root", "linear": "Linear"}),
                    ui.input_slider("cap_q", "Scale ends at percentile of |value|",
                                    min=0.90, max=1, value=0.99, step=0.005),
                    ui.input_numeric("min_pop", "Grey out units with fewer analysed residents than",
                                     value=0, min=0, step=5),
                ),
                open=False,
            ),
            ui.hr(),
            ui.output_ui("summary"),
            ui.div(
                ui.download_button("download", "Download (CSV)", class_="btn-sm"),
                ui.input_action_button("rescan", "Rescan results", class_="btn-sm btn-outline-secondary"),
                class_="d-flex gap-2",
            ),
            width=340,
        ),
        ui.navset_card_tab(
            ui.nav_panel("Map",
                         ui.output_ui("map_title"),          # what the map shows, above it
                         output_widget("map", height=map_height)),
            ui.nav_panel("Table", ui.output_data_frame("table")),
        ),
    )


@module.server
def results_server(input, output, session, geo, active=None):

    def update_keep(input_id, choices, prefer=None):
        with reactive.isolate():
            cur = getattr(input, input_id)()
        vals = list(choices)
        if cur in vals:
            sel = cur
        elif prefer and any(p in vals for p in prefer):
            sel = next(p for p in prefer if p in vals)
        else:
            sel = vals[0] if vals else None
        ui.update_select(input_id, choices=choices, selected=sel)

    # ---- HIA runs, comparisons, sources -----------------------------------------
    # Nothing is read until the tab is first opened, so large (block-level)
    # results don't hold up the app at start-up
    opened = reactive.value(active is None)

    @reactive.effect
    def _():
        if active is not None and active():
            opened.set(True)

    @reactive.calc
    def runs():
        req(opened())
        input.rescan()
        return find_hia_runs()

    @reactive.effect
    def _():
        update_keep("project", list(pd.unique(runs()["project"])))

    @reactive.effect
    def _():
        req(input.project())
        r = runs()
        r = r[r["project"] == input.project()]
        update_keep("hia", {p: hia_run_label(row, project=False) for p, row in zip(r["path"], r.to_dict("records"))})

    @reactive.calc
    def hia_row():
        r = runs()
        req(len(r) > 0, input.hia() in set(r["path"]))
        return r[r["path"] == input.hia()].iloc[0]

    @reactive.calc
    def labs():
        input.rescan()
        return project_labels(hia_row()["project"])

    @reactive.calc
    def comps():
        input.rescan()
        return list_comparisons(hia_row()["path"])

    @reactive.effect
    def _():
        cm = comps()
        cm = cm[cm["analysis"] == input.analysis()]
        L = labs()["scenario"]
        if input.analysis() == "burden":
            names = [lbl(t, L) for t in cm["test"]]
        else:
            names = [f"{lbl(t, L)} vs {lbl(r, L)}" for t, r in zip(cm["test"], cm["reference"])]
        update_keep("comparison", dict(zip(cm["path"], names)))

    @reactive.calc
    def cmp_row():
        cm = comps()
        req(input.comparison() in set(cm["path"]))
        row = cm[cm["path"] == input.comparison()].iloc[0]
        req(row["analysis"] == input.analysis())    # menu not yet updated for the analysis
        return row

    @reactive.effect
    def _():
        s = list_sources(cmp_row()["path"])
        req(len(s) > 0)
        update_keep("source", {x: lbl(x, labs()["source"]) for x in s})

    @reactive.calc
    def src_path():
        req(input.source())
        p = Path(cmp_row()["path"]) / input.source()
        req(input.source() in list_sources(cmp_row()["path"]))
        req(p.is_dir())
        return p

    @reactive.effect
    def _():
        g = result_geos(src_path(), hia_row()["geo"])
        # Tract by default: block results are slow to draw (pick them under Geography)
        update_keep("geo", {k: geo_word[v] for k, v in g.items()}, prefer=["by_tract", "by_geo"])

    @reactive.calc
    def level():
        g = result_geos(src_path(), hia_row()["geo"])
        req(input.geo() in g)
        return g[input.geo()]

    # ---- Data -----------------------------------------------------------------
    @reactive.calc
    def dat():
        f = src_path() / f"{input.geo()}.csv"
        req(f.exists())
        with ui.Progress() as p:
            p.set(0.5, message=f"Reading {f.name}")
            return std_geoid(read_result_csv(f), level())

    @reactive.calc
    def totals():
        f = src_path() / "totals.csv"
        return read_result_csv(f) if f.exists() else None

    @reactive.effect
    def _():
        d = dat()
        r = d.drop_duplicates("run_id").sort_values("run_id")
        if "otcm_nm" in r.columns:
            ch = {a: f"{a} · {lbl(o, labs()['outcome'])}" for a, o in zip(r["run_id"], r["otcm_nm"])}
        else:
            ch = {a: a for a in r["run_id"]}
        update_keep("run", ch)

    # Pollutants with results for the selected run (e.g. no PM2.5 for child
    # asthma prevalence): the selection moves to one that exists
    @reactive.effect
    def _():
        req(input.run())
        d = dat()
        p = sorted(pd.unique(d.loc[d["run_id"] == input.run(), "pollutant"]))
        req(len(p) > 0)
        update_keep("pollutant", {x: lbl(x, labs()["pollutant"]) for x in p}, prefer=["PM25"])

    # Note under the Pollutant menu: pollutants in these results that weren't
    # analysed for the selected run (no relative risk for that outcome)
    @render.ui
    def pollutant_note():
        req(input.run())
        d = dat()
        missing = sorted(set(d["pollutant"].dropna()) - set(d.loc[d["run_id"] == input.run(), "pollutant"]))
        if not missing:
            return None
        return ui.div(f"{', '.join(lbl(x, labs()['pollutant']) for x in missing)} not available for this "
                      "outcome run", class_="text-muted small", style="margin: -10px 0 12px 2px;")

    @reactive.calc
    def sel():
        req(input.run(), input.pollutant())
        d = dat()
        req(input.run() in set(d["run_id"]))
        d = d[(d["run_id"] == input.run()) & (d["pollutant"] == input.pollutant())]
        req(len(d) > 0)
        return d

    # ---- Analysed residents by age, per mapped unit (cells_long.csv) -----------
    @reactive.calc
    def age_pop():
        f = src_path() / "cells_long.csv"
        if not f.exists():
            return None
        cl = read_result_csv(f)
        idc = next((c for c in ("geoid", "analysis_geoid") if c in cl.columns), None)
        if idc is None or not {"age_grp", "P"} <= set(cl.columns):
            return None
        if "run_id" in cl.columns:
            cl = cl[cl["run_id"] == input.run()]
        if "pollutant" in cl.columns:
            cl = cl[cl["pollutant"] == input.pollutant()]
        w = {"state": 2, "county": 5, "tract": 11, "block_group": 12, "block": 15}[level()]
        g = cl[idc].astype(str)
        if len(cl) == 0 or (g.str.len() < w).any():
            return None
        a = pd.DataFrame({"geoid": g.str[:w], "age_grp": cl["age_grp"], "P": cl["P"]}).dropna(subset=["age_grp"])
        a = a.groupby(["geoid", "age_grp"], as_index=False)["P"].sum()
        order = {x: i for i, x in enumerate(sort_ages(a["age_grp"]))}
        a = a.assign(o=a["age_grp"].map(order)).sort_values(["geoid", "o"])
        out = {}
        for gid, t in a.groupby("geoid", sort=False):
            rows = "".join(f"<tr><td style='padding-right:10px'>{ag}</td>"
                           f"<td style='text-align:right'>{fmt_num(P, 4)}</td></tr>"
                           for ag, P in zip(t["age_grp"], t["P"]))
            out[gid] = f"<table style='font-size:11px;margin-top:2px'>{rows}</table>"
        return out

    @reactive.calc
    def otcm():
        d = sel()
        return d["otcm_nm"].iloc[0] if "otcm_nm" in d.columns else input.run()

    # ---- Metric choices -------------------------------------------------------
    @reactive.effect
    def _():
        d = sel()
        noun = case_noun(otcm())
        if cmp_row()["analysis"] == "burden":
            ch = {"rate_per_100k": f"Attributable {noun} {per_100k(otcm())}",
                  "y_central": f"Attributable {noun}",
                  "pct_of_cases": f"% of all {noun} (attributable fraction)"}
        else:
            ch = {"rate_per_100k": f"Change in attributable {noun} {per_100k(otcm())}",
                  "y_central": f"Change in attributable {noun}",
                  "pct_change_attrib": f"% change in attributable {noun}",
                  "prob_decrease": "Probability of a decrease"}
        ch = {k: v for k, v in ch.items() if k in d.columns}
        with reactive.isolate():
            cur = input.metric()
        ui.update_radio_buttons("metric", choices=ch, selected=cur if cur in ch else next(iter(ch)))

    # ---- Map data -------------------------------------------------------------
    @reactive.calc
    def map_data():
        d = sel()
        lvl = level()
        is_b = cmp_row()["analysis"] == "burden"
        metric = input.metric()
        req(metric in d.columns)
        shp = geo.get(lvl)
        min_pop = input.min_pop() if input.min_pop() is not None else 0
        noun = case_noun(otcm())
        cols = [c for c in dict.fromkeys(["geoid", "P", "y_central_pt", "y_central", "y_lower", "y_upper",
                                          "rate_per_100k", "rate_per_100k_low", "rate_per_100k_high",
                                          "pct_of_cases", "pct_change_attrib", "prob_decrease",
                                          "prob_increase", metric]) if c in d.columns]
        d = d[cols].copy()
        for v in ("P", "y_lower", "y_upper", "rate_per_100k_low", "rate_per_100k_high", "prob_decrease"):
            if v not in d.columns:
                d[v] = np.nan

        # Blocks: only units with analysed residents are drawn (basemap elsewhere)
        m = shp.merge(d, on="geoid", how="inner" if lvl == "block" else "left")
        ap = age_pop()
        m["age_tbl"] = [ap.get(g, "") if ap else "" for g in m["geoid"]]
        fs = fmt_num if is_b else fmt_signed
        val = m[metric].astype(float)
        ok = m["P"].notna() & (m["P"] >= min_pop) & np.isfinite(val)
        m["value"] = val.where(ok, np.nan)
        m["name"] = m["place"].fillna("—")

        def lab(v):
            if pd.isna(v):
                return "No analysed population"
            return f"P(decrease) = {v:.2f}" if metric == "prob_decrease" else fs(v)
        m["label"] = [f"<b>{n}</b> {g}<br>{lab(v)}" for n, g, v in zip(m["name"], m["geoid"], m["value"])]
        what = f"attributable {noun}" if is_b else f"change in {noun}"
        m["popup"] = [
            (f"<b>{r['name']}</b> ({r['geoid']})<br>Analysed residents: <b>{fmt_num(r['P'], 4)}</b>{r['age_tbl']}<br>"
             f"<b>{fs(r['y_central'])} {what}</b> (95% UI {fs(r['y_lower'])} to {fs(r['y_upper'])})<br>"
             f"{fs(r['rate_per_100k'])} {per_100k(otcm())} (95% UI {fs(r['rate_per_100k_low'])} to "
             f"{fs(r['rate_per_100k_high'])})"
             + ("" if is_b else "<br>Probability of a decrease: "
                + ("—" if pd.isna(r["prob_decrease"]) else f"{r['prob_decrease']:.2f}")))
            for r in m.to_dict("records")]
        return {"sf": m, "lvl": lvl, "min_pop": min_pop, "shp": shp}

    @reactive.calc
    def scale():
        md = map_data()
        is_b = cmp_row()["analysis"] == "burden"
        typ = "probability" if input.metric() == "prob_decrease" else ("sequential" if is_b else "diverging")
        return result_scale(md["sf"]["value"], type=typ, trans=input.trans(), cap_q=input.cap_q(),
                            label_fn=fmt_signed if typ == "diverging" else fmt_num)

    @reactive.calc
    def metric_title():
        noun = case_noun(otcm())
        is_b = cmp_row()["analysis"] == "burden"
        unit = "per 100k" if "prevalence" in otcm().lower() else "per 100k<br>person-years"
        pre = "Attributable" if is_b else "Change in<br>attributable"
        return {"rate_per_100k": f"{pre}<br>{noun} {unit}",
                "y_central": f"{pre}<br>{noun}",
                "pct_of_cases": f"% of all<br>{noun}",
                "pct_change_attrib": f"% change in<br>attributable<br>{noun}",
                "prob_decrease": "Probability<br>of a decrease"}.get(input.metric(), input.metric())

    # Title above the map: outcome, pollutant, source, scenario, baseline
    # rates, strata and the measure shown
    @reactive.calc
    def _map_title():
        d = sel()
        cm = cmp_row()
        is_b = cm["analysis"] == "burden"
        noun = case_noun(otcm())
        L = labs()

        def first(col):
            if col not in d.columns or pd.isna(d[col].iloc[0]):
                return None
            return str(d[col].iloc[0])
        pre = "Attributable" if is_b else "Change in attributable"
        metric_txt = {"rate_per_100k": f"{pre} {noun} {per_100k(otcm())}",
                      "y_central": f"{pre} {noun}",
                      "pct_of_cases": f"% of all {noun} attributable",
                      "pct_change_attrib": f"% change in attributable {noun}",
                      "prob_decrease": "Probability of a decrease"}.get(input.metric(), input.metric())
        rate_src, rate_geo, strata = first("rate_source"), first("geolevl"), first("strata_used")
        line3 = []
        if rate_src:
            line3.append(f"Baseline rates: {rate_src}" + (f", {rate_geo}" if rate_geo else ""))
        if strata:
            line3.append(f"Strata: {strata}")
        line3.append(input.run())
        return map_title_html([
            f"{lbl(otcm(), L['outcome'])}: {noun if is_b else 'change in ' + noun} attributable to "
            f"{lbl(input.pollutant(), L['pollutant'])} from {lbl(input.source(), L['source']).lower()}",
            (f"Scenario: {lbl(cm['test'], L['scenario'])} (vs counterfactual)" if is_b else
             f"Scenarios: {lbl(cm['test'], L['scenario'])} vs {lbl(cm['reference'], L['scenario'])} "
             "(test \u2212 reference)"),
            " \u00b7 ".join(line3),
            f"{metric_txt} \u00b7 by {geo_word[level()]}",
        ])

    @render.ui
    def map_title():
        return ui.div(ui.HTML(_map_title()), class_="map-title")

    lmap = LeafletMap()

    @render_widget
    def map():
        return lmap.m

    @reactive.effect
    def _():
        md = map_data()
        sc = scale()
        na_lab = (f"Fewer than {fmt_num(md['min_pop'])} analysed residents" if md["min_pop"] > 0
                  else "No analysed population")
        lmap.draw(md["sf"], sc, metric_title(), level=md["lvl"], shp=md["shp"], na_label=na_lab)

    # ---- Summary: study-area total (exact UIs from totals.csv) ----------------
    @render.ui
    def summary():
        r = runs()
        if len(r) == 0:
            return ui.tags.small(f"No hia_person outputs found in {results_root()}/<project>/"
                                 "hia_<geo>_<timestamp>/. Run scripts/04_hia/hia_person.py first.")
        cm = cmp_row()
        is_b = cm["analysis"] == "burden"
        noun = case_noun(otcm())
        L = labs()
        t = totals()
        if t is not None:
            t = t[(t["run_id"] == input.run()) & (t["pollutant"] == input.pollutant())]
        fs = fmt_num if is_b else fmt_signed
        title = (f"{lbl(otcm(), L['outcome'])}: {'attributable to' if is_b else 'change attributable to'} "
                 f"{lbl(input.pollutant(), L['pollutant'])} from {lbl(input.source(), L['source']).lower()}")
        sub = (f"Scenario: {lbl(cm['test'], L['scenario'])} (vs counterfactual)" if is_b else
               f"{lbl(cm['test'], L['scenario'])} vs {lbl(cm['reference'], L['scenario'])} (test − reference)")
        lines = []
        if t is not None and len(t):
            t = t.iloc[0]
            lines.append(f"{'Total' if is_b else 'Change'}: {fs(t['y_central'])} {noun} "
                         f"(95% UI {fs(t['y_lower'])} to {fs(t['y_upper'])})")
            if not is_b and "pct_change_attrib" in t and np.isfinite(t["pct_change_attrib"]):
                lines.append(f"{fmt_signed(t['pct_change_attrib'])}% of the {lbl(cm['reference'], L['scenario'])} "
                             f"attributable burden (95% UI {fmt_signed(t['pct_change_attrib_lower'])}% to "
                             f"{fmt_signed(t['pct_change_attrib_upper'])}%)")
            if is_b and "pct_of_cases" in t:
                lines.append(f"{fmt_num(t['pct_of_cases'])}% of all {noun}")
        else:
            lines.append("No totals.csv for this selection")
        if not is_b:
            lines.append(f"Blue: fewer {noun} under {lbl(cm['test'], L['scenario'])}; red: more")
        sc = scale()
        if input.metric() != "prob_decrease" and sc["n_capped"] > 0:
            lines.append(f"{sc['n_capped']} unit{'' if sc['n_capped'] == 1 else 's'} beyond the "
                         f"{ordinal(100 * sc['cap_q'])} percentile of |value| ({fs(sc['cap'][1])}) "
                         "drawn at the scale end")
        body = [ui.tags.b(title), ui.br(), sub, ui.br(), ui.br()]
        for x in lines:
            body += [x, ui.br()]
        return ui.tags.small(*body)

    # ---- Table and download ---------------------------------------------------
    @render.data_frame
    def table():
        d = sel()
        keep = [c for c in ("geoid", "P", "y_central_pt", "y_central", "y_lower", "y_upper", "rate_per_100k",
                            "rate_per_100k_low", "rate_per_100k_high", "pct_of_cases", "pct_change_attrib",
                            "prob_decrease") if c in d.columns]
        d = d[keep].copy()
        for c in keep[1:]:
            d[c] = d[c].map(lambda x: float(f"{x:.4g}") if pd.notna(x) else np.nan)
        return render.DataGrid(d.sort_values("geoid"), filters=True, height="70vh")

    @render.download(filename=lambda: re.sub(
        r"[^A-Za-z0-9_-]+", "_", "_".join([cmp_row()["folder"], input.source(), input.run(), input.pollutant(),
                                           level()])) + ".csv")
    def download():
        yield sel().to_csv(index=False, na_rep="NA")
