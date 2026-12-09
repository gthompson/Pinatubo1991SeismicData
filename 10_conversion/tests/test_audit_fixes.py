"""Regressions for the 8 Dec 2026 audit fixes in steps 61-68 (BOB helper), 67 (date typos) and 80 (pick weights)."""
import hashlib
import json
import os
import re
import tempfile
from datetime import datetime, timezone
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]


def definitions(notebook):
    ns = dict(Path=Path, json=json, os=os, re=re, np=np, pd=pd, hashlib=hashlib, datetime=datetime,
              timezone=timezone, plt=plt, display=lambda *args: None)
    for cell in json.loads((ROOT / notebook).read_text())['cells']:
        if cell['cell_type'] == 'code' and 'pipeline_definitions' in cell.get('metadata', {}).get('tags', []):
            exec(compile(''.join(cell['source']), notebook, 'exec'), ns)
    return ns


def counts_fixture(ns, base, text):
    source = base / 'BOB/COUNTS'
    source.mkdir(parents=True)
    (source / 'CAB_CNT.DAT').write_text(text)
    ns.update(BOB_ROOT=base / 'BOB', BOB_OUTPUT=base / 'FAIR/BOB', BOB_CONFIG={}, CONFIG={}, OVERWRITE=False)
    return ns['read_counts'](source)


def test_step67_corrects_listed_date_typos_and_flags_them():
    ns = definitions('67_counts.ipynb')
    with tempfile.TemporaryDirectory() as tmp:
        ds = counts_fixture(ns, Path(tmp), '13 JUL 91 05:30 7\n13 JUL 19 06:30 3\n20 SEO 91 04:30 1\n')
        typos = {('CAB_CNT.DAT', 2): '1991-07-13 06:30', ('CAB_CNT.DAT', 3): '1991-09-20 04:30'}
        ns['correct_date_typos'](ds, typos)
        assert ds.data.recorded_time.tolist() == [pd.Timestamp('1991-07-13 05:30'), pd.Timestamp('1991-07-13 06:30'),
                                                  pd.Timestamp('1991-09-20 04:30')]
        assert ds.data.raw_line.str.contains('JUL 19').any()          # the original text is kept
        assert ds.data.parse_flags.astype(str).str.contains('date_typo_corrected').sum() == 2
        with pytest.raises(ValueError):
            ns['correct_date_typos'](ds, {('CAB_CNT.DAT', 99): '1991-07-13 06:30'})


def test_bob_helper_drops_empty_slots_that_collide_after_the_clock():
    ns = definitions('61_rsam_and_events.ipynb')
    with tempfile.TemporaryDirectory() as tmp:
        ds = counts_fixture(ns, Path(tmp), '14 JUL 91 00:30 5\n14 JUL 91 00:30 1\n14 JUL 91 01:30 2\n'
                                            '14 JUL 91 01:30 2\n14 JUL 91 02:30 3\n')
        # Rows 1 and 3 stand for empty grid slots that a clock rule mapped onto a valued time;
        # row 2 is a valued duplicate, which must be kept and flagged.
        ds.data.loc[[1], 'value_01'] = np.nan
        frame, _ = ns['quality_frame'](ds, 'counts')
        assert frame.attrs['empty_slots_dropped_after_clock'] == 1
        assert len(frame) == 4 and frame.value_01.notna().all()
        assert frame.duplicate_timestamp.tolist() == [False, True, True, False]


def test_bob_helper_keeps_one_row_when_every_colliding_slot_is_empty():
    ns = definitions('61_rsam_and_events.ipynb')
    with tempfile.TemporaryDirectory() as tmp:
        ds = counts_fixture(ns, Path(tmp), '14 JUL 91 00:30 5\n14 JUL 91 00:30 1\n')
        ds.data['value_01'] = np.nan
        frame, _ = ns['quality_frame'](ds, 'counts')
        assert len(frame) == 1 and not frame.duplicate_timestamp.any()


def test_step80_nordic_pick_weights():
    ns = definitions('80_build_seisan_rea_catalog.ipynb')
    weight = ns['nordic_pick_weight']
    assert [weight(v) for v in ('0', '1.0', 2, '3', '4.0', '5', 'x', None, '-1')] == \
        ['0', '1', '2', '3', '4', '4', None, None, None]


def test_step75_partition_comparison_and_record_test():
    ns = definitions('75_grouping_and_linking_checks.ipynb')
    base = pd.Series([1, 1, 1, 2, 2], index=list('abcde'))
    variant = pd.Series([1, 1, 2, 3, 3], index=list('abcde'))      # c split off
    r = ns['compare_partitions'](base, variant)
    assert (r['baseline_groups_split'], r['groups_merging_baseline_groups'], r['baseline_pairs_lost'], r['pairs_added']) == (1, 0, 2, 0)
    merged = ns['compare_partitions'](base, pd.Series(1, index=list('abcde')))
    assert merged['groups_merging_baseline_groups'] == 1 and merged['pairs_added'] == 6
    s, e = np.array([0, 10, 100, 120]), np.array([50, 20, 110, 200])   # [10, 20] nested inside [0, 50]
    t = np.array([-1, 0, 30, 50, 60, 105, 115, 200, 201])
    assert ns['inside_any_record'](t, s, e).tolist() == [False, True, True, True, False, True, False, True, False]


def test_step76_first_arrival_matches_analytic_and_fermat():
    from scipy.optimize import minimize_scalar
    fa = definitions('76_travel_time_residuals.ipynb')['first_arrival']
    assert np.isclose(fa(10, 5, [0], [5.0]), np.hypot(10, 5) / 5)                  # half-space
    for x in (5, 20, 40, 100):                                                      # surface source, crossover
        assert np.isclose(fa(x, 0, [0, 10], [4, 8]), min(x / 4, x / 8 + 20 * np.sqrt(1 / 16 - 1 / 64)))
    for x in (5, 30, 60):                                                           # buried source, head wave
        assert np.isclose(fa(x, 5, [0, 10], [4, 8]), min(np.hypot(x, 5) / 4, x / 8 + 15 * np.sqrt(1 / 16 - 1 / 64)))
    for x in (5, 15, 30):                                                           # direct ray through an interface
        best = minimize_scalar(lambda xi: np.hypot(xi, 10) / 4 + np.hypot(x - xi, 10) / 8, bounds=(0, x), method='bounded').fun
        assert np.isclose(fa(x, 20, [0, 10], [4, 8]), best)
    tops, v = [0, 1, 4, 15, 25], [3.3, 5.0, 5.7, 6.7, 8.0]
    depths = (0, 1e-6, 0.01, 0.999999, 1.0, 1.000001)                               # continuous through interfaces
    times = [fa(10, z, tops, v) for z in depths]
    assert all(np.isfinite(times)) and abs(times[3] - times[5]) < 1e-3


def test_step76_best_picks_pools_components_and_prefers_low_weight():
    ns = definitions('76_travel_time_residuals.ipynb')
    pm = pd.DataFrame(dict(event_id=['e'] * 4, pick_id=list('abcd'),
                           seed_norm=['XB.CAB..EHZ', 'XB.CAB..EHN', 'XB.CAB..EHN', 'XB.PIE..EHZ'], phase=['P', 'P', 'S', 'P'],
                           pick_time=['1991-07-01T00:00:01', '1991-07-01T00:00:00.5', '1991-07-01T00:00:03', '1991-07-01T00:00:02']))
    w = pd.DataFrame(dict(pick_id=list('abcd'), weight=[0.0, 5.0, 1.0, 2.0]))
    b = ns['best_picks'](pm, w).set_index('station')
    assert b.loc['CAB', 'weight_P'] == 0 and str(b.loc['CAB', 't_P'])[17:19] == '01'   # the weight-0 Z pick, not the earlier weight-5 N
    assert b.loc['CAB', 'weight_S'] == 1 and pd.isna(b.loc['PIE', 't_S'])
