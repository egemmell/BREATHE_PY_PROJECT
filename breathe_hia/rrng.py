"""
breathe_hia/rrng.py — R's default random number generator, in numpy.

hia_person.R draws its Monte Carlo samples with set.seed() and rnorm(), i.e.
R's defaults: Mersenne-Twister seeded by R's set.seed() scrambling, and
normal deviates by inversion (two uniforms per draw, qnorm() = Wichura's
AS241). This module reproduces that sequence exactly, so the Python HIA uses
the same β and baseline-rate draws as the R HIA for the same seeds, and the
Monte Carlo medians and 95% UIs agree with the R results (to rounding in the
last digits), not just within Monte Carlo error.

    rng = RRandom(2024)
    rng.rnorm(5, mean=0, sd=1)     # == set.seed(2024); rnorm(5) in R

Check against R (tests/test_rrng.py):
    set.seed(1); rnorm(5)
    -0.626453810742332  0.183643324222082 -0.835628612410047  1.595280802137790  0.329507771815361
"""

import numpy as np

_M32 = 0xFFFFFFFF
_I2_32M1 = 2.328306437080797e-10      # 1 / (2^32 - 1)
_BIG = 134217728.0                    # 2^27, R's INVERSION constant


class RRandom:
    """R's RNGkind("Mersenne-Twister", "Inversion") with set.seed()."""

    def __init__(self, seed):
        self.set_seed(seed)

    def set_seed(self, seed):
        # set.seed(): asInteger(seed), then RNG_Init(): 50 rounds of initial
        # scrambling, then one LCG step per seed word (625 words: mti + mt[624])
        s = int(seed) & _M32
        for _ in range(50):
            s = (69069 * s + 1) & _M32
        words = np.empty(625, dtype=np.uint32)
        for j in range(625):
            s = (69069 * s + 1) & _M32
            words[j] = s
        # FixupSeeds(initial = TRUE): mti = 624, i.e. regenerate on first use
        bg = np.random.MT19937()
        bg.state = {"bit_generator": "MT19937", "state": {"key": words[1:], "pos": 624}}
        self._bg = bg

    def unif_rand(self, n):
        """n draws of R's unif_rand(): genrand_int32 * 2.3283064365386963e-10, fixed into (0, 1)."""
        u = self._bg.random_raw(n).astype(np.float64) * 2.3283064365386963e-10
        u = np.where(u <= 0.0, 0.5 * _I2_32M1, u)
        u = np.where(1.0 - u <= 0.0, 1.0 - 0.5 * _I2_32M1, u)
        return u

    def norm_rand(self, n):
        """n draws of R's norm_rand() with INVERSION."""
        if n == 0:
            return np.empty(0)
        u = self.unif_rand(2 * n)
        u1, u2 = u[0::2], u[1::2]
        v = np.floor(_BIG * u1) + u2
        return qnorm(v / _BIG)

    def rnorm(self, n, mean=0.0, sd=1.0):
        """rnorm(n, mean, sd) with scalar mean and sd. As in R, sd = 0 returns
        `mean` without using the generator."""
        if sd == 0 or not np.isfinite(mean):
            return np.full(n, float(mean))
        return mean + sd * self.norm_rand(n)


def qnorm(p):
    """R's qnorm5(p, 0, 1, lower_tail = TRUE, log_p = FALSE): Wichura (1988) AS241,
    vectorised, with R's order of operations (0 < p < 1)."""
    p = np.asarray(p, dtype=np.float64)
    q = p - 0.5
    out = np.empty_like(p)

    central = np.abs(q) <= 0.425
    if central.any():
        qc = q[central]
        r = 0.180625 - qc * qc
        val = qc * (((((((r * 2509.0809287301226727 +
                          33430.575583588128105) * r + 67265.770927008700853) * r +
                        45921.953931549871457) * r + 13731.693765509461125) * r +
                      1971.5909503065514427) * r + 133.14166789178437745) * r +
                    3.387132872796366608) / \
            (((((((r * 5226.495278852545925 +
                   28729.085735721942674) * r + 39307.89580009271061) * r +
                 21213.794301586595867) * r + 5394.1960214247511077) * r +
               687.1870074920579083) * r + 42.313330701600911252) * r + 1.)
        out[central] = val

    tail = ~central
    if tail.any():
        qt = q[tail]
        pt = p[tail]
        # r = min(p, 1 - p) (lower tail, not log)
        r = np.where(qt < 0, pt, 1.0 - pt)
        r = np.sqrt(-np.log(r))
        val = np.empty_like(r)
        near = r <= 5.0
        if near.any():
            rr = r[near] - 1.6
            val[near] = (((((((rr * 7.7454501427834140764e-4 +
                               .0227238449892691845833) * rr + .24178072517745061177) *
                             rr + 1.27045825245236838258) * rr +
                            3.64784832476320460504) * rr + 5.7694972214606914055) *
                          rr + 4.6303378461565452959) * rr +
                         1.42343711074968357734) / \
                (((((((rr *
                       1.05075007164441684324e-9 + 5.475938084995344946e-4) *
                      rr + .0151986665636164571966) * rr +
                     .14810397642748007459) * rr + .68976733498510000455) *
                   rr + 1.6763848301838038494) * rr +
                  2.05319162663775882187) * rr + 1.)
        far = ~near
        if far.any():
            # r > 5 (p < ~1e-11); R >= 4.3 uses a further branch only for r > 27
            rr = r[far] - 5.
            val[far] = (((((((rr * 2.01033439929228813265e-7 +
                              2.71155556874348757815e-5) * rr +
                             .0012426609473880784386) * rr + .026532189526576123093) *
                           rr + .29656057182850489123) * rr +
                          1.7848265399172913358) * rr + 5.4637849111641143699) *
                        rr + 6.6579046435011037772) / \
                (((((((rr *
                       2.04426310338993978564e-15 + 1.4215117583164458887e-7) *
                      rr + 1.8463183175100546818e-5) * rr +
                     7.868691311456132591e-4) * rr + .0148753612908506148525)
                   * rr + .13692988092273580531) * rr +
                  .59983220655588793769) * rr + 1.)
        val = np.where(qt < 0.0, -val, val)
        out[tail] = val
    return out


def run_seed(seed, run_id, rr_key):
    """Seed from run and RR key only (hia_person.R run_seed()):
    seed + sum(codes * seq_along(codes)), codes = utf8ToInt(paste(run_id, rr_key))."""
    codes = [ord(ch) for ch in f"{run_id} {rr_key}"]
    return seed + sum(c * (i + 1) for i, c in enumerate(codes))
