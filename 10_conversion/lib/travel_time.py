"""First-arrival times in the HYPO71 layered model, and predicted arrivals at PVO's stations."""
from __future__ import annotations

from functools import lru_cache
from pathlib import Path
import re

import numpy as np

HYPO71_CARDS = Path(__file__).resolve().parents[1] / 'hypo71_settings_199106.txt'
_STATION = re.compile(r'^  (\w{4})(\d\d)(\d\d\.\d\d) (\d{3})(\d\d\.\d\d)')
_LAYER = re.compile(r'^\s*(\d+\.\d+)\s+(\d+\.\d+)\s*$')


def first_arrival(x_km, z_km, tops, vels):
    """First-arrival time (s) at the surface, epicentral distance x_km, source depth z_km,
    flat layers with tops `tops` (first 0) and velocities `vels` (last is a half-space).
    Direct (up-going) ray or head wave along any deeper, faster interface."""
    tops, vels = np.asarray(tops, float), np.asarray(vels, float)
    z = max(float(z_km), 0.0); x = abs(float(x_km))
    k = int(np.searchsorted(tops, z, side='right') - 1)             # source layer
    bottoms = np.append(tops[1:], np.inf)
    up = np.minimum(bottoms[:k + 1], z) - tops[:k + 1]                # thickness crossed going up
    v_up = vels[:k + 1]
    # Direct wave: find ray parameter p with x(p) = x by bisection.
    if z == 0 and x == 0:
        best = 0.0
    else:
        pmax = 1.0 / v_up.max()
        def xt(p):
            c = np.sqrt(1 - (p * v_up) ** 2)
            return np.sum(up * p * v_up / c), np.sum(up / (v_up * c))
        if x == 0:
            best = xt(0.0)[1]
        else:
            lo, hi = 0.0, pmax * (1 - 1e-12)
            x_hi, t_hi = xt(hi)
            if x_hi < x:                                            # source within metres of an interface: the ray
                best = t_hi + (x - x_hi) * pmax                      # grazes it; finish at the fastest overlying speed
            else:
                for _ in range(200):
                    mid = 0.5 * (lo + hi)
                    lo, hi = (mid, hi) if xt(mid)[0] < x else (lo, mid)
                best = xt(0.5 * (lo + hi))[1]
    # Head waves along the top of each deeper layer m faster than everything above it.
    for m in range(k + 1, len(vels)):
        vm = vels[m]
        if vm <= vels[:m].max():
            continue
        n = np.zeros(m); h = np.zeros(m)
        h[:k + 1] = up; n[:k + 1] = 1                                  # up-going leg above the source
        below = np.append(tops[1:], np.inf)[:m] - np.maximum(tops[:m], z)
        below = np.clip(below, 0, None)
        h2 = np.where(np.arange(m) >= k, below, 0.0)                  # down-and-up legs below the source
        q = np.sqrt(1 / vels[:m] ** 2 - 1 / vm ** 2)
        tan = (vels[:m] / vm) / np.sqrt(1 - (vels[:m] / vm) ** 2)
        xc = np.sum(h * tan) + 2 * np.sum(h2 * tan)
        if x >= xc:
            best = min(best, x / vm + np.sum(h * q) + 2 * np.sum(h2 * q))
    return best


def read_cards(path=HYPO71_CARDS):
    """PVO's HYPO71 control cards -> ({station site: (lat, lon)}, layer tops in km, Vp in km/s).
    Components of one station (CABZ, CABN) are one site."""
    sites, tops, vels = {}, [], []
    for line in Path(path).read_text().splitlines():
        if m := _STATION.match(line):
            sites.setdefault(m[1][:3], (int(m[2]) + float(m[3]) / 60, int(m[4]) + float(m[5]) / 60))
        elif m := _LAYER.match(line):
            vels.append(float(m[1])); tops.append(float(m[2]))
    if not sites or not tops:
        raise ValueError(f'{path}: no station or layer cards')
    return sites, tuple(tops), tuple(vels)


@lru_cache(maxsize=None)
def _travel_time(x_km, z_km, tops, vels):
    return first_arrival(x_km, z_km, tops, vels)


class ArrivalPredictor:
    """P arrival times (s after the origin) at every site of the HYPO71 cards, station elevation 0 as in HYPO71."""

    def __init__(self, path=HYPO71_CARDS):
        self.sites, self.tops, self.vels = read_cards(path)

    def __call__(self, latitude, longitude, depth_km):
        z = round(float(depth_km), 2) if np.isfinite(depth_km) else 5.0
        out = []
        for lat, lon in self.sites.values():
            dx = (longitude - lon) * 111.32 * np.cos(np.radians(lat))
            out.append(_travel_time(round(float(np.hypot((latitude - lat) * 110.65, dx)), 2), z, self.tops, self.vels))
        return np.array(out)
