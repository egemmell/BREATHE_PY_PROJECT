"""Checks that breathe_hia.rrng reproduces R's set.seed() / rnorm() / qnorm().

Run from the repo root:  python -m pytest tests   (or: python tests/test_rrng.py)
Reference values printed by R 4.3 (sprintf("%.17g", ...)).
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from breathe_hia.rrng import RRandom, qnorm, run_seed  # noqa: E402


def test_rnorm_seed1():
    # set.seed(1); rnorm(5)
    r = RRandom(1).rnorm(5)
    assert list(r) == [-0.62645381074233242, 0.18364332422208224, -0.83562861241004716,
                       1.5952808021377916, 0.32950777181536051]


def test_rnorm_mean_sd():
    # set.seed(33361); x <- rnorm(200000, 0.0059, 0.002); sum(x); x[200000]
    x = RRandom(2024 + 31337).rnorm(200000, 0.0059, 0.002)
    assert x.sum() == 1181.7173783873666
    assert x[-1] == 0.0039903679173831728


def test_runif():
    # set.seed(7); runif(3)
    assert list(RRandom(7).unif_rand(3)) == [0.98890929785557091, 0.39774545328691602,
                                             0.11569777876138687]


def test_qnorm():
    # qnorm(c(1e-15, 0.01, 0.3, 0.5, 0.97, 1 - 1e-12))
    assert list(qnorm([1e-15, 0.01, 0.3, 0.5, 0.97, 1 - 1e-12])) == [
        -7.9413453261709952, -2.3263478740408408, -0.52440051270804067, 0.0,
        1.8807936081512504, 7.0344869100478356]


def test_run_seed():
    # hia_person.R: run_seed("run_01", "TotalPM25") with seed 2024
    codes = [ord(c) for c in "run_01 TotalPM25"]
    assert run_seed(2024, "run_01", "TotalPM25") == 2024 + sum(c * (i + 1) for i, c in enumerate(codes))


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn()
            print("ok", name)
