"""
breathe_hia/io.py — reading, writing and messages, matching the R pipeline.

CSV conventions (the same as readr's read_csv / write_csv in the R scripts):
  * missing values are written as NA and read from "" or "NA" only;
  * TRUE / FALSE for logical columns;
  * whole-number doubles are written without ".0" (1234, not 1234.0).
So files written by either version can be read by the other.
"""

import re
import sys
import warnings as _warnings

import numpy as np
import pandas as pd

NA_VALUES = ["", "NA"]


# -----------------------------------------------------------------------------
# Messages (R: message(), warning(), stop())
# -----------------------------------------------------------------------------
def msg(*parts):
    print("".join(str(p) for p in parts), file=sys.stderr, flush=True)


def warn(*parts):
    print("Warning: " + "".join(str(p) for p in parts), file=sys.stderr, flush=True)


class PipelineError(Exception):
    pass


def stop(*parts):
    raise PipelineError("".join(str(p) for p in parts))


def fmt_int(x):
    """format(x, big.mark = ",")"""
    return f"{int(round(x)):,}"


def show(df, n=None):
    """print(tibble, n = Inf, width = Inf)"""
    with pd.option_context("display.max_rows", n or 10_000, "display.max_columns", 200,
                           "display.width", 250, "display.max_colwidth", 120):
        print(df.to_string(index=False) if len(df) else f"(0 rows) columns: {', '.join(map(str, df.columns))}",
              flush=True)


# -----------------------------------------------------------------------------
# CSV
# -----------------------------------------------------------------------------
def read_csv(path, dtype=None, all_str=False, **kw):
    """read_csv() with readr's NA handling ("" and "NA" only)."""
    if all_str:
        dtype = str
    return pd.read_csv(path, dtype=dtype, keep_default_na=False, na_values=NA_VALUES, **kw)


def _fmt_float(s):
    out = s.astype(str)
    out = out.str.replace(r"\.0$", "", regex=True)
    out = out.mask(s.isna(), "NA")
    out = out.replace({"inf": "Inf", "-inf": "-Inf"})
    return out


def write_csv(df, path):
    """write_csv(): NA for missing, TRUE/FALSE, no row names."""
    path = _path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    out = df.copy()
    for c in out.columns:
        s = out[c]
        if pd.api.types.is_bool_dtype(s):
            out[c] = np.where(s.isna(), "NA", np.where(s.astype("boolean").fillna(False), "TRUE", "FALSE"))
        elif pd.api.types.is_float_dtype(s):
            out[c] = _fmt_float(s)
        elif s.dtype == object:
            # object columns holding Python bools (e.g. after concat with NA)
            vals = s.dropna()
            if len(vals) and vals.map(lambda v: isinstance(v, (bool, np.bool_))).all():
                out[c] = s.map(lambda v: "NA" if pd.isna(v) else ("TRUE" if v else "FALSE"))
    out.to_csv(path, index=False, na_rep="NA")


def _path(p):
    from pathlib import Path
    return Path(p)


# -----------------------------------------------------------------------------
# Parsing helpers
# -----------------------------------------------------------------------------
_num_re = re.compile(r"[-+]?(?:\d+\.?\d*|\.\d+)(?:[eE][-+]?\d+)?")


def parse_number(s):
    """readr::parse_number(): first number in each string, grouping commas ignored."""
    s = pd.Series(s, dtype="object")

    def one(v):
        if v is None or (isinstance(v, float) and np.isnan(v)):
            return np.nan
        m = _num_re.search(str(v).replace(",", ""))
        return float(m.group(0)) if m else np.nan

    return s.map(one).astype(float)


def as_numeric(s):
    """as.numeric() on text: NA for anything that is not a number."""
    return pd.to_numeric(pd.Series(s, dtype="object"), errors="coerce").astype(float)


def str_pad(s, width, pad="0"):
    """str_pad(side = "left"): NA stays NA."""
    s = pd.Series(s, dtype="object")
    return s.map(lambda v: v if pd.isna(v) else str(v).rjust(width, pad))


def match_rank(values, levels):
    """match(values, levels) as a sort key (unmatched last)."""
    pos = {v: i for i, v in enumerate(levels)}
    return pd.Series(values).map(lambda v: pos.get(v, len(levels)))


def fmt_num(x, spec):
    """sprintf() of one number: NA -> "NA"."""
    if x is None or (isinstance(x, float) and np.isnan(x)) or pd.isna(x):
        return "NA"
    return format(x, spec)


def quiet_nanquantile(a, q, axis=1):
    with _warnings.catch_warnings():
        _warnings.simplefilter("ignore", category=RuntimeWarning)
        return np.nanquantile(a, q, axis=axis)
