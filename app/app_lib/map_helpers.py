"""
app/app_lib/map_helpers.py — map drawing shared by every map tab
(Python port of app/R/map_helpers.R)

Each tab keeps one LeafletMap (below) per session and calls draw() with a
GeoDataFrame that has these columns:
  geoid  unit ID
  value  numeric, the mapped value (NaN = grey, labelled with na_label)
  label  HTML shown on hover (in the info box, top right)
  popup  HTML shown on click (in the info box)
The colour scale is a dict from make_palette() or result_scale():
  fn(values) -> colours, colors / labels for the legend.
"""

import html

import ipywidgets as W
import numpy as np
from ipyleaflet import GeoJSON, LayersControl, Map, TileLayer, WidgetControl, basemap_to_tiles, basemaps
from shapely.geometry import mapping

from app_lib.common import fmt_num

map_height = "68vh"     # map widget and its frame (output_widget) must match, or the bottom is clipped
na_colour = "#b3b3b3"   # grey70, as in the map scripts
fill_opacity = 0.9

# Unit outlines. Small units are outlined in their own fill colour so no
# hairline of basemap shows between neighbours; counties and the state outline
# get a grey line.
unit_line = {
    "state": {"color": "#4d4d4d", "weight": 1.0, "opacity": 0.8},
    "county": {"color": "#4d4d4d", "weight": 0.8, "opacity": 0.7},
    "tract": {"color": None, "weight": 0.6, "opacity": fill_opacity},
    "block_group": {"color": None, "weight": 0.5, "opacity": fill_opacity},
    "block": {"color": None, "weight": 0.4, "opacity": fill_opacity},
}


# -----------------------------------------------------------------------------
# Colours: interpolation in CIE Lab, as grDevices::colorRamp(space = "Lab")
# -----------------------------------------------------------------------------
def _hex_to_rgb(h):
    h = h.lstrip("#")
    return np.array([int(h[i:i + 2], 16) for i in (0, 2, 4)], float) / 255


def _srgb_to_lab(rgb):
    c = np.where(rgb <= 0.04045, rgb / 12.92, ((rgb + 0.055) / 1.055) ** 2.4)
    M = np.array([[0.4124564, 0.3575761, 0.1804375], [0.2126729, 0.7151522, 0.0721750],
                  [0.0193339, 0.1191920, 0.9503041]])
    xyz = c @ M.T / np.array([0.95047, 1.0, 1.08883])
    f = np.where(xyz > (6 / 29) ** 3, np.cbrt(xyz), xyz / (3 * (6 / 29) ** 2) + 4 / 29)
    return np.stack([116 * f[..., 1] - 16, 500 * (f[..., 0] - f[..., 1]), 200 * (f[..., 1] - f[..., 2])], -1)


def _lab_to_hex(lab):
    fy = (lab[..., 0] + 16) / 116
    fx = fy + lab[..., 1] / 500
    fz = fy - lab[..., 2] / 200
    f = np.stack([fx, fy, fz], -1)
    xyz = np.where(f > 6 / 29, f ** 3, 3 * (6 / 29) ** 2 * (f - 4 / 29)) * np.array([0.95047, 1.0, 1.08883])
    Minv = np.array([[3.2404542, -1.5371385, -0.4985314], [-0.9692660, 1.8760108, 0.0415560],
                     [0.0556434, -0.2040259, 1.0572252]])
    c = xyz @ Minv.T
    rgb = np.where(c <= 0.0031308, 12.92 * c, 1.055 * np.clip(c, 0, None) ** (1 / 2.4) - 0.055)
    rgb = np.clip(np.round(rgb * 255), 0, 255).astype(int)
    return ["#%02x%02x%02x" % tuple(v) for v in rgb.reshape(-1, 3)]


def color_ramp(colours):
    """s in [0, 1] -> hex colours, linear in Lab between the given colours."""
    labs = _srgb_to_lab(np.array([_hex_to_rgb(c) for c in colours]))
    k = len(colours) - 1

    def f(s):
        s = np.clip(np.asarray(s, float), 0, 1) * k
        i = np.minimum(np.floor(s).astype(int), k - 1)
        t = (s - i)[..., None]
        return _lab_to_hex(labs[i] * (1 - t) + labs[i + 1] * t)
    return f


# -----------------------------------------------------------------------------
# Health outcomes at baseline: continuous, light to dark blue, linear.
# from_zero = True starts the scale at 0, so colour intensity is proportional
# to the rate (twice the rate looks about twice as dark); False spreads the
# colours over the data's own range, which stretches small differences.
# -----------------------------------------------------------------------------
baseline_colours = ["#eff3ff", "#08306b"]


def make_palette(values, from_zero=True, colours=baseline_colours, n_lab=5):
    v = np.asarray(values, float)
    v = v[np.isfinite(v)]
    lo = 0.0 if len(v) == 0 else (min(0.0, v.min()) if from_zero else v.min())
    hi = 1.0 if len(v) == 0 else v.max()
    # No range to show (no values, or one value not drawn from 0): one entry
    if len(v) == 0 or hi <= lo:
        col = colours[-1]
        return {"fn": lambda x: [col if np.isfinite(a) else na_colour for a in np.asarray(x, float)],
                "colors": [col] if len(v) else [], "labels": [fmt_num(v[0])] if len(v) else [],
                "n_capped": 0}
    ramp = color_ramp(colours)

    def fn(x):
        x = np.asarray(x, float)
        out = np.array([na_colour] * len(x), dtype=object)
        ok = np.isfinite(x)
        if ok.any():
            out[ok] = ramp((x[ok] - lo) / (hi - lo))
        return list(out)
    brk = np.linspace(hi, lo, n_lab)                 # highest first, as the results legends
    return {"fn": fn, "colors": fn(brk), "labels": [fmt_num(b) for b in brk], "n_capped": 0}


# -----------------------------------------------------------------------------
# Results: colour scales as in map_burden_person.R / map_impact_person.R
#   "sequential":  white -> dark red, from 0 (burden)
#   "diverging":   blue - white - red, symmetric about 0 (change between scenarios)
#   "probability": white -> dark blue, 0 to 1
# trans "sqrt" is the signed square root. cap_q: the scale ends at this
# quantile of |value| over units with a non-zero value.
# -----------------------------------------------------------------------------
col_low, col_mid, col_high = "#08306b", "#ffffff", "#67000d"


def _ssqrt(x):
    return np.sign(x) * np.sqrt(np.abs(x))


def _ssqrt_inv(x):
    return np.sign(x) * x ** 2


def result_scale(values, type="sequential", trans="sqrt", cap_q=0.99, n_lab=6, label_fn=fmt_num):
    v = np.asarray(values, float)
    v = v[np.isfinite(v)]
    if type == "probability":
        lims = [0.0, 1.0]
        trans = "linear"
        ramp = color_ramp([col_mid, col_low])
    elif type == "diverging":
        nz = np.abs(v[v != 0])
        hi = float(np.quantile(nz, cap_q)) if len(nz) else 1.0
        lims = [-hi, hi]
        ramp = color_ramp([col_low, col_mid, col_high])
    else:
        pos = v[v > 0]
        hi = float(np.quantile(pos, cap_q)) if len(pos) else 1.0
        lims = [0.0, hi]
        ramp = color_ramp([col_mid, col_high])
    if not np.isfinite(lims[1]) or lims[1] <= lims[0]:
        lims = [lims[0], lims[0] + 1]

    tf = _ssqrt if trans == "sqrt" else (lambda x: np.asarray(x, float))
    inv = _ssqrt_inv if trans == "sqrt" else (lambda x: np.asarray(x, float))
    tl = tf(np.array(lims))

    def to_col(x):
        x = np.asarray(x, float)
        out = np.array([na_colour] * len(x), dtype=object)
        ok = np.isfinite(x)
        if ok.any():
            s = (tf(np.clip(x[ok], lims[0], lims[1])) - tl[0]) / (tl[1] - tl[0])
            out[ok] = ramp(s)
        return list(out)

    if type == "diverging" and n_lab % 2 == 0:
        n_lab += 1                                   # odd: 0 in the middle
    brk = inv(np.linspace(tl[1], tl[0], n_lab))      # highest first
    if type == "diverging":
        brk[(n_lab - 1) // 2] = 0
    labs = [label_fn(b) for b in brk]
    n_hi, n_lo = int((v > lims[1]).sum()), int((v < lims[0]).sum())
    if n_hi:
        labs[0] = "≥ " + labs[0]
    if n_lo:
        labs[-1] = "≤ " + labs[-1]
    return {"fn": to_col, "colors": to_col(brk), "labels": labs, "cap": lims,
            "n_capped": n_hi + n_lo, "cap_q": cap_q}


# -----------------------------------------------------------------------------
# One leaflet map per tab and session
# -----------------------------------------------------------------------------
_geom_cache = {}


def _geometries(level, shp):
    """GeoJSON geometry dicts for a level's shapes, built once per process."""
    key = (level, id(shp))
    if key not in _geom_cache:
        _geom_cache[key] = dict(zip(shp["geoid"], (mapping(g) for g in shp.geometry.values)))
    return _geom_cache[key]


def map_title_html(lines):
    """Title above a map: first line bold, the rest smaller and grey."""
    lines = [html.escape(str(x)) for x in lines if x is not None and str(x) != "" and str(x) != "nan"]
    if not lines:
        return ""
    sub = ("<br><span class='map-title-sub'>" + "<br>".join(lines[1:]) + "</span>") if len(lines) > 1 else ""
    return f"<b>{lines[0]}</b>{sub}"


def legend_html(title, names, colours):
    """Legend box: title (HTML, may contain <br>), then one swatch per class."""
    rows = "".join(
        f"<div style='display:flex;align-items:center;gap:6px;margin:2px 0'>"
        f"<span style='display:inline-block;width:16px;height:14px;background:{c};"
        f"border:1px solid #9a9a9a;opacity:0.9'></span><span>{n}</span></div>"
        for n, c in zip(names, colours))
    return f"<div style='font-weight:600;margin-bottom:4px'>{title}</div>{rows}"


class LeafletMap:
    def __init__(self, height=map_height):
        grey = basemap_to_tiles(basemaps.Esri.WorldGrayCanvas)
        grey.name, grey.base = "Grey canvas", True
        light = TileLayer(url="https://{s}.basemaps.cartocdn.com/light_all/{z}/{x}/{y}.png",
                          attribution="&copy; OpenStreetMap contributors &copy; CARTO", max_zoom=20,
                          name="Light", base=True, visible=False)
        streets = basemap_to_tiles(basemaps.OpenStreetMap.Mapnik)
        streets.name, streets.base, streets.visible = "Streets", True, False
        self.m = Map(center=(37.75, -122.2), zoom=9, basemap=grey, scroll_wheel_zoom=True,
                     prefer_canvas=True, layout=W.Layout(height=height, width="100%"))
        self.m.add(light)
        self.m.add(streets)
        self.m.add(LayersControl(position="topright", collapsed=True))
        self.layer = GeoJSON(data={"type": "FeatureCollection", "features": []},
                             hover_style={"weight": 2, "color": "#222222", "opacity": 1})
        self.m.add(self.layer)
        self.legend = W.HTML(value="")
        self.m.add(WidgetControl(widget=self.legend, position="bottomleft"))
        self.info = W.HTML(value="<small>Hover over an area; click for details.</small>",
                           layout=W.Layout(max_width="320px"))
        self.m.add(WidgetControl(widget=self.info, position="topright"))
        self.labels, self.popups = {}, {}
        self.pinned = None
        self.layer.on_hover(self._hover)
        self.layer.on_click(self._click)
        self.last_level = None

    def _hover(self, feature=None, properties=None, **kw):
        g = (properties or {}).get("geoid")
        if g in self.labels and self.pinned is None:
            self.info.value = self.labels[g]

    def _click(self, feature=None, properties=None, **kw):
        g = (properties or {}).get("geoid")
        if g in self.popups:
            if self.pinned == g:              # second click unpins
                self.pinned = None
                self.info.value = self.labels[g]
            else:
                self.pinned = g
                self.info.value = self.popups[g] + "<br><small><i>Click the area again to unpin.</i></small>"

    def draw(self, d, scale, legend_title, level, shp, fit=None, na_label="No estimate"):
        """Draw (or redraw) the polygons and legend. fit = None: zoom to the
        data when the geography level changes."""
        fills = scale["fn"](d["value"].to_numpy(float))
        line = unit_line[level]
        geoms = _geometries(level, shp)
        feats = []
        for g, fill in zip(d["geoid"], fills):
            geom = geoms.get(g)
            if geom is None:
                continue
            feats.append({"type": "Feature", "geometry": geom, "properties": {
                "geoid": g,
                "style": {"fillColor": fill, "fillOpacity": fill_opacity,
                          "color": line["color"] or fill, "weight": line["weight"],
                          "opacity": line["opacity"], "stroke": line["weight"] > 0}}})
        self.labels = dict(zip(d["geoid"], d["label"]))
        self.popups = dict(zip(d["geoid"], d["popup"]))
        self.pinned = None
        self.layer.data = {"type": "FeatureCollection", "features": feats}

        any_na = bool(np.isnan(d["value"].to_numpy(float)).any())
        names = list(scale["labels"]) + ([na_label] if any_na else [])
        cols = list(scale["colors"]) + ([na_colour] if any_na else [])
        self.legend.value = legend_html(legend_title, names, cols)

        if fit is None:
            fit = level != self.last_level
        if fit and len(d):
            b = shp[shp["geoid"].isin(d["geoid"])].total_bounds
            if np.all(np.isfinite(b)):
                self.m.fit_bounds([[b[1], b[0]], [b[3], b[2]]])
        self.last_level = level
        self.info.value = "<small>Hover over an area; click for details.</small>"
