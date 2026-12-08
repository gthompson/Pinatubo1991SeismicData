"""Step 74: SSAM/RSAM helpers recover known lags in synthetic data."""
import json
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]


def step74():
    ns = dict(np=np, pd=pd)
    for cell in json.loads((ROOT / '74_ssam_rsam_clock.ipynb').read_text())['cells']:
        if cell['cell_type'] == 'code' and 'pipeline_definitions' in cell.get('metadata', {}).get('tags', []):
            exec(compile(''.join(cell['source']), 'step74', 'exec'), ns)
    return SimpleNamespace(**ns)


def bursty_minutes(n, seed=0):
    rng = np.random.default_rng(seed)
    return pd.Series(np.convolve(rng.gamma(0.3, 5, n), np.ones(5) / 5, 'same') + 1, dtype=float)


def test_proxy_rss_and_sum():
    s = step74()
    g = pd.DataFrame({b: [3.0, 0.0] for b in s.BANDS})
    g.iloc[1, :10] = [4, 3] + [0] * 8
    assert np.isclose(s.proxy(g, 'rss').iloc[1], 5.0)
    assert s.proxy(g, [1, 2]).iloc[1] == 7.0
    assert np.isclose(s.proxy(g, 'rss').iloc[0], np.sqrt(90))


def test_ten_minute_is_trailing_mean():
    s = step74()
    x = pd.Series(np.arange(30, dtype=float), index=pd.date_range('1991-07-01', periods=30, freq='1min'))
    assert s.ten_minute(x).iloc[19] == np.mean(np.arange(10, 20))


def test_best_minute_lag_recovers_shift():
    s = step74()
    idx = pd.date_range('1991-07-01', periods=3000, freq='1min')
    x = pd.Series(bursty_minutes(3000).to_numpy(), index=idx)
    for shift in (-3, 0, 4):
        r = x.shift(shift).iloc[600:2400:10]         # RSAM label t sees x at t - shift
        lag, c = s.best_minute_lag(r.dropna(), x, 0, 10, 30)
        assert abs(lag + shift) < 0.6 and c > 0.9, (shift, lag, c)


def test_lag_scan_days_and_peak_z():
    s = step74()
    rng = np.random.default_rng(1)
    b = rng.normal(size=(2, 144 * 6))
    a = np.roll(b, -36, axis=1) + 0.2 * rng.normal(size=b.shape)   # a[i] = b[i + 36]
    lags = np.arange(-72, 73, 6)
    c = s.lag_scan_days(a, b, 144 * 2, 144 * 3, lags, 60)
    assert lags[np.nanargmax(c)] == 36
    assert s.peak_z(c) > 5
