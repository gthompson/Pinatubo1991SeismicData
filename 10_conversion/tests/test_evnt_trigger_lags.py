"""Step 73: the EVNT/trigger lag scan recovers known offsets in synthetic data."""
import json
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]


def step73():
    ns = dict(np=np, pd=pd)
    for cell in json.loads((ROOT / '73_evnt_trigger_lags.ipynb').read_text())['cells']:
        if cell['cell_type'] == 'code' and 'pipeline_definitions' in cell.get('metadata', {}).get('tags', []):
            exec(compile(''.join(cell['source']), 'step73', 'exec'), ns)
    return SimpleNamespace(**ns)


def synthetic(shift_h, days=7, seed=0):
    rng = np.random.default_rng(seed)
    t0 = pd.Timestamp('1991-07-01')
    # Bursty trigger times: swarms of varying rate
    rate = rng.gamma(0.5, 2.0, size=days * 144)
    n = rng.poisson(rate)
    times = np.concatenate([t0 + pd.Timedelta(minutes=10 * i) + pd.to_timedelta(rng.uniform(0, 600, k), 's')
                            for i, k in enumerate(n) if k])
    trig = pd.Series(pd.to_datetime(times))
    # EVNT on a clock shift_h ahead: same counts, plus noise
    counts = pd.Series(n + rng.poisson(0.3, size=n.size),
                       index=pd.date_range(t0 + pd.Timedelta(hours=shift_h), periods=n.size, freq='10min'))
    return t0, trig, counts


def test_lag_scan_recovers_shift():
    s = step73()
    for shift in (-8, 1, 7):
        t0, trig, evnt = synthetic(shift)
        scan = s.lag_scan(s.bin_counts(trig), evnt, t0 + pd.Timedelta('1D'), t0 + pd.Timedelta('6D'), 16, 10, 200)
        best = s.best_lag(scan)
        assert best['best_lag_h'] == shift
        assert best['peak_z'] > 5


def test_unrelated_series_not_constrained():
    s = step73()
    t0, trig, _ = synthetic(0, seed=1)
    _, _, other = synthetic(0, seed=2)
    scan = s.lag_scan(s.bin_counts(trig), other, t0 + pd.Timedelta('1D'), t0 + pd.Timedelta('6D'), 16, 10, 200)
    assert s.best_lag(scan)['peak_z'] < 5


def test_implied_offset_and_rule_change():
    s = step73()
    ev = pd.DataFrame(dict(clock_offset_s=[-28800.0] * 3))            # R = UTC + 8 h
    wav = pd.DataFrame(dict(raw_starttime=['1991-07-01 07:00', '1991-07-01 08:00'],
                            starttime=['1991-07-01 00:00', '1991-07-01 01:00']))  # H = UTC + 7 h
    assert s.implied_offset_h(ev, wav) == (1.0, False)
    ev2 = pd.DataFrame(dict(clock_offset_s=[-28800.0, 0.0, 0.0]))
    assert s.implied_offset_h(ev2, wav)[1] is True


def test_label_side():
    s = step73()
    t0, trig, _ = synthetic(0, seed=3)
    b = s.bin_counts(trig)                       # counts in [t, t + 10 min)
    end_labelled = pd.Series(b.values, index=b.index + pd.Timedelta('10min'))
    side = s.label_side_check(end_labelled, trig)
    assert side['r_window_before_label'] > side['r_window_after_label']
