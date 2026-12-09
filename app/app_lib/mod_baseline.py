"""
app/app_lib/mod_baseline.py — "Health outcomes at baseline" tab
(Python port of app/R/mod_baseline.R)

Maps one stratum (outcome x source/geography/year x age x sex x race) of the
combined baseline outcomes file, with its CI and quality flag in the popup.
"""

import re

import numpy as np
import pandas as pd
from shiny import module, reactive, render, req, ui
from shinywidgets import output_widget, render_widget

import config as C
from app_lib.common import (age_band_hi, fmt_num, geo_word, min_age_for, q_flag_label, sort_ages,
                             unit_scale)
from app_lib.map_helpers import LeafletMap, map_height, make_palette, map_title_html


@module.ui
def baseline_ui(outcomes):
    return ui.layout_sidebar(
        ui.sidebar(
            ui.input_select("outcome", "Health outcome", choices=outcomes),
            ui.input_select("dataset", "Source · geography · year", choices=[]),
            ui.input_select("age", "Age group", choices=[]),
            ui.input_select("sex", "Sex", choices=[]),
            ui.input_select("race", "Race/ethnicity", choices=[]),
            ui.input_radio_buttons("metric", "Show", choices={
                "mx": "Rate", "mx_lower": "Lower 95% CI", "mx_upper": "Upper 95% CI",
                "ci_rel": "Relative CI width"}, selected="mx"),
            ui.input_radio_buttons("scale", "Colour scale starts at", choices={
                "zero": "Zero", "min": "Lowest value"}, selected="zero", inline=True),
            ui.hr(),
            ui.output_ui("summary"),
            ui.download_button("download", "Download selection (CSV)", class_="btn-sm"),
            width=320,
        ),
        ui.navset_card_tab(
            ui.nav_panel("Map",
                         ui.output_ui("map_title"),          # what the map shows, above it
                         output_widget("map", height=map_height)),
            ui.nav_panel("Table", ui.output_data_frame("table")),
        ),
    )


@module.server
def baseline_server(input, output, session, outcomes_df, geo):

    def update_keep(input_id, choices, prefer=None):
        """Keep the current choice when it is still available."""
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

    @reactive.calc
    def by_outcome():
        req(input.outcome())
        return outcomes_df[outcomes_df["otcm_nm"] == input.outcome()]

    @reactive.effect
    def _():
        ds = by_outcome()[["dataset", "geolevl"]].drop_duplicates()
        ds = ds.assign(o=ds["geolevl"].map({"tract": 0, "county": 1, "state": 2})) \
            .sort_values(["o", "dataset"])
        update_keep("dataset", list(ds["dataset"]))

    # Age bands the HIA uses: bands entirely below the outcome's minimum age
    # (config.outcome_min_age) are dropped. A band that straddles it is kept:
    # the HIA applies its rate to ages at or above the minimum only.
    @reactive.calc
    def min_age():
        return min_age_for(input.outcome())

    @reactive.calc
    def by_dataset():
        # The dataset menu may still hold the previous outcome's choice until the
        # browser sends the new one; wait for it (py-shiny has no freezeReactiveValue)
        req(input.dataset(), input.dataset() in set(by_outcome()["dataset"]))
        d = by_outcome()[by_outcome()["dataset"] == input.dataset()]
        hi = d["age_grp"].map(age_band_hi)
        d = d[hi.isna() | (hi >= min_age())]
        req(len(d) > 0)
        return d

    @reactive.effect
    def _():
        d = by_dataset()
        update_keep("age", sort_ages(d["age_grp"]))
        update_keep("sex", [s for s in C.sex_codes if s in set(d["sex_grp"])], prefer=["Both"])
        update_keep("race", [r for r in C.race_grps if r in set(d["race_grp"])], prefer=["Total"])

    @reactive.calc
    def sel():
        req(input.age(), input.sex(), input.race())
        d = by_dataset()
        req(input.age() in set(d["age_grp"]), input.sex() in set(d["sex_grp"]),
            input.race() in set(d["race_grp"]))
        d = d[(d["age_grp"] == input.age()) & (d["sex_grp"] == input.sex()) & (d["race_grp"] == input.race())]
        req(len(d) > 0)
        k = unit_scale(d["mx_name"].iloc[0])
        with np.errstate(divide="ignore", invalid="ignore"):
            return d.assign(mx_disp=d["mx"] * k, lower_disp=d["mx_lower"] * k, upper_disp=d["mx_upper"] * k,
                            ci_rel=(d["mx_upper"] - d["mx_lower"]) / d["mx"])

    # Join to polygons; areas with no row are shown as "No estimate"
    @reactive.calc
    def map_data():
        d = sel()
        lvl = d["geolevl"].iloc[0]
        unit = d["unit"].iloc[0]
        shp = geo.get(lvl)
        metric = input.metric()
        m = shp.merge(d, on="geoid", how="left")
        m["value"] = m[{"mx": "mx_disp", "mx_lower": "lower_disp", "mx_upper": "upper_disp",
                        "ci_rel": "ci_rel"}[metric]].astype(float)
        m["name"] = m["lctn_nm"].fillna(m["place"]).fillna("—")
        what = "Relative CI width" if metric == "ci_rel" else unit
        m["label"] = [f"<b>{n}</b><br>{what}: {fmt_num(v)}" for n, v in zip(m["name"], m["value"])]
        has_imp = "imputed_from" in d.columns

        def popup(r):
            imp = ""
            if has_imp and isinstance(r.get("imputed_from"), str) and r["imputed_from"]:
                imp = f" (from {r['imputed_from']})"
            return (f"<b>{r['name']}</b> ({r['geoid']})<br>{input.outcome()}<br><br>"
                    f"<b>{fmt_num(r['mx_disp'])}</b> {unit}<br>"
                    f"95% CI: {fmt_num(r['lower_disp'])} – {fmt_num(r['upper_disp'])}<br>"
                    f"Quality: {q_flag_label(r['q_flag'])}{imp}<br>"
                    f"Source: {r['source'] if isinstance(r['source'], str) else chr(8212)}, "
                    f"{r['year'] if isinstance(r['year'], str) else chr(8212)}")
        m["popup"] = [popup(r) for r in m.to_dict("records")]
        return {"sf": m, "lvl": lvl, "unit": unit, "shp": shp}

    lmap = LeafletMap()

    @render_widget
    def map():
        return lmap.m

    @reactive.effect
    def _():
        md = map_data()
        pal = make_palette(md["sf"]["value"], from_zero=input.scale() != "min")
        title = ("Relative CI width<br>(upper − lower) / rate" if input.metric() == "ci_rel"
                 else md["unit"].replace(" per ", "<br>per "))
        lmap.draw(md["sf"], pal, title, level=md["lvl"], shp=md["shp"])

    # Title above the map: outcome, data source, strata and the measure shown
    @reactive.calc
    def _map_title():
        d = sel()
        metric = input.metric()
        what = {"mx": "Baseline rate", "mx_lower": "Lower 95% CI of the baseline rate",
                "mx_upper": "Upper 95% CI of the baseline rate",
                "ci_rel": "Relative CI width of the baseline rate"}[metric]
        unit = "(upper \u2212 lower) / rate" if metric == "ci_rel" else d["unit"].iloc[0]
        outcome = getattr(C, "outcome_labels", {}).get(input.outcome(), input.outcome())
        return map_title_html([
            f"{outcome} \u2014 {what.lower()}",
            f"Source: {d['source'].iloc[0]} \u00b7 {geo_word.get(d['geolevl'].iloc[0], d['geolevl'].iloc[0])}"
            f" \u00b7 {d['year'].iloc[0]}",
            f"Age {input.age()} \u00b7 Sex: {input.sex()} \u00b7 Race/ethnicity: {input.race()}",
            f"Unit: {unit}",
        ])

    @render.ui
    def map_title():
        return ui.div(ui.HTML(_map_title()), class_="map-title")

    @render.ui
    def summary():
        d = sel()
        v = d["mx_disp"]
        n_area = len(geo.get(d["geolevl"].iloc[0]))
        lines = [ui.tags.b(d["unit"].iloc[0]), ui.br()]
        if min_age() > 0:
            lines += [f"Ages {int(min_age())}+ only, as in the HIA (outcome_min_age)", ui.br()]
        lines += [f"{int(v.notna().sum())} of {n_area} areas have a rate", ui.br(),
                  f"Median {fmt_num(v.median())} (range {fmt_num(v.min())} – {fmt_num(v.max())})", ui.br(),
                  f"Imputed {int((d['q_flag'] == 1).sum())} · unstable {int((d['q_flag'] == 2).sum())} "
                  f"· no CI {int((d['mx_lower'].isna() | d['mx_upper'].isna()).sum())}"]
        return ui.tags.small(*lines)

    @render.data_frame
    def table():
        d = sel()
        t = pd.DataFrame({
            "geoid": d["geoid"], "location": d["lctn_nm"],
            "rate": d["mx_disp"].map(lambda x: float(f"{x:.4g}") if pd.notna(x) else np.nan),
            "lower": d["lower_disp"].map(lambda x: float(f"{x:.4g}") if pd.notna(x) else np.nan),
            "upper": d["upper_disp"].map(lambda x: float(f"{x:.4g}") if pd.notna(x) else np.nan),
            "unit": d["unit"], "quality": d["q_flag"].map(q_flag_label), "source": d["source"], "year": d["year"],
        }).sort_values("geoid")
        return render.DataGrid(t, filters=True, height="70vh")

    @render.download(filename=lambda: "baseline_" + re.sub(
        r"[^A-Za-z0-9]+", "_", " ".join([input.outcome(), input.dataset(), input.age(), input.sex(),
                                         input.race()])) + ".csv")
    def download():
        yield sel().drop(columns=["dataset", "mx_disp", "lower_disp", "upper_disp"]).to_csv(index=False, na_rep="NA")
