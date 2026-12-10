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


def definitions(notebook, **extra):
    ns = dict(**extra, Path=Path, json=json, os=os, re=re, np=np, pd=pd, hashlib=hashlib, datetime=datetime,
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


def distinct_raw_labels(ns):
    """Make each row's raw label unique, as when a clock rule maps two raw labels onto one UTC time."""
    clock = ns['apply_bob_clock']
    def wrapped(*args, **kwargs):
        frame = clock(*args, **kwargs)
        frame['raw_recorded_time'] = [f'raw-{i}' for i in range(len(frame))]
        return frame
    ns['apply_bob_clock'] = wrapped
    return ns


def test_bob_helper_drops_empty_slots_that_collide_after_the_clock():
    ns = distinct_raw_labels(definitions('61_rsam_and_events.ipynb'))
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
    ns = distinct_raw_labels(definitions('61_rsam_and_events.ipynb'))
    with tempfile.TemporaryDirectory() as tmp:
        ds = counts_fixture(ns, Path(tmp), '14 JUL 91 00:30 5\n14 JUL 91 00:30 1\n')
        ds.data['value_01'] = np.nan
        frame, _ = ns['quality_frame'](ds, 'counts')
        assert len(frame) == 1 and not frame.duplicate_timestamp.any()


def test_bob_helper_keeps_rows_that_share_one_raw_label():
    # A radio map: many rows, one date, no values. They were never moved by a clock rule, so none is dropped.
    ns = definitions('68_radio_maps.ipynb')
    with tempfile.TemporaryDirectory() as tmp:
        ds = counts_fixture(ns, Path(tmp), '14 JUL 91 00:30 5\n14 JUL 91 00:30 1\n14 JUL 91 00:30 2\n')
        ds.data['value_01'] = np.nan
        frame, _ = ns['quality_frame'](ds, 'counts')
        assert len(frame) == 3 and 'empty_slots_dropped_after_clock' not in frame.attrs
        frame, _ = ns['quality_frame'](type(ds)(ds.data.drop(columns='duplicate_timestamp', errors='ignore'), ds.metadata, ds.errors), 'counts')
        assert 'duplicate_timestamp' not in frame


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


def test_step77_rails_classification_and_coherence():
    ns = definitions('77_channels_after_failure.ipynb')
    assert ns['bad_samples'](np.array([0, 5, 5, 2047, -2048, 3])).tolist() == [False, False, True, True, True, False]
    c = ns['classify']
    assert c(dict(rail_frac=0.9, repeat_frac=0.9, frac_1_10=0.5, centroid_hz=7)) == 'railed'
    assert c(dict(rail_frac=0.0, repeat_frac=0.01, frac_1_10=0.05, centroid_hz=30)) == 'hf_noise'
    assert c(dict(rail_frac=0.0, repeat_frac=0.01, frac_1_10=0.6, centroid_hz=6)) == 'seismic_band'
    rng = np.random.default_rng(1)
    burst = np.r_[np.zeros(30), np.hanning(20) * 3, np.zeros(30)]
    a, b = burst + rng.normal(0, .05, 80), np.roll(burst, 2) + rng.normal(0, .05, 80)
    assert ns['lagged_corr'](a, b) > 0.9 and ns['lagged_corr'](a, rng.normal(0, 1, 80)) < 0.5
    gaps = a.copy(); gaps[:70] = np.nan                                    # too few usable seconds
    assert np.isnan(ns['lagged_corr'](gaps, b))


def test_step70_dead_epochs_after_failure(tmp_path):
    build = definitions('70_network_history_and_stationxml.ipynb', PIPELINE=str(ROOT))['build_channel_epochs']
    rows = [dict(file_month=m, station=s, channel='EHZ', date=d, first=f'{d}T01:00:00Z', last=f'{d}T01:01:00Z', files=1)
            for m, s, d in [('06', 'BUG', '1991-06-20'), ('07', 'BUG', '1991-07-02'), ('06', 'PIE', '1991-06-20'),
                            ('06', 'CAB', '1991-06-20'), ('07', 'CAB', '1991-07-02')]]
    pd.DataFrame(rows).to_csv(tmp_path / 'waveform_header_presence.csv', index=False)
    e = {(r['station'], r['basis']): r for r in build(header_data_dir=tmp_path) if r['channel'] == 'EHZ'}
    assert (e['BUG', 'label_after_documented_end']['start'], e['BUG', 'label_after_documented_end']['end']) == \
        ('1991-06-15T16:00:00', '1991-06-20T01:01:00')
    assert e['BUG', 'first_header']['start'] == '1991-07-02T01:00:00'
    assert e['CAB', 'first_header']['start'] == '1991-06-15T16:00:00' and ('CAB', 'label_after_documented_end') not in e
    assert 'channel was dead' in e['PIE', 'label_after_documented_end']['note']


def test_portable_paths_round_trip(tmp_path):
    from lib.portable import portable, localize
    P = dict(FAIR_TOP=str(tmp_path / 'out/FAIR'), OUTPUT_ROOT=str(tmp_path / 'out'), LEGACY_TOP=str(tmp_path / 'data/LEGACY'),
             DATA_TOP=str(tmp_path / 'data'))
    record = {'config:' + str(tmp_path / 'data/LEGACY/a.json'): [str(tmp_path / 'out/FAIR/SEISAN/x.mseed'), Path(tmp_path / 'out/log.txt')],
              'root': str(tmp_path / 'out/FAIR'), 'n': 3, 'home': str(Path.home() / 'notes.txt')}
    out = portable(record, P)
    assert out == {'config:$LEGACY/a.json': ['$FAIR/SEISAN/x.mseed', '$OUTPUT_ROOT/log.txt'], 'root': '$FAIR', 'n': 3, 'home': '~/notes.txt'}
    assert localize('$FAIR/SEISAN/x.mseed', P) == str(tmp_path / 'out/FAIR/SEISAN/x.mseed')
    assert localize('$FAIR', P) == str(tmp_path / 'out/FAIR') and localize('plain', P) == 'plain'
    home_root = dict(P, DATA_TOP=str(Path.home() / 'Box/DATA'))
    assert portable({'data_top': '~/Box/DATA', 'x': '~/Box/DATA/LEGACY/y'}, home_root) == {'data_top': '$DATA', 'x': '$DATA/LEGACY/y'}
    frame = portable(pd.DataFrame(dict(path=[str(tmp_path / 'data/LEGACY/b.DMX'), None], n=[1, 2])), P)
    assert frame.path.tolist()[0] == '$LEGACY/b.DMX' and frame.n.tolist() == [1, 2]


def test_step70_source_copy_drops_local_download_paths():
    drop = definitions('70_network_history_and_stationxml.ipynb', PIPELINE=str(ROOT))['_drop_local_paths']
    assert drop([{'url': 'u', 'local': '/Users/x/Downloads/a.pdf', 'files': [{'local': 'p', 'sha256': 'h'}]}]) == \
        [{'url': 'u', 'files': [{'sha256': 'h'}]}]


def test_bob_tables_are_written_in_time_order():
    nb = json.loads((ROOT / '61_rsam_and_events.ipynb').read_text())
    source = ''.join(next(''.join(c['source']) for c in nb['cells'] if 'def export_product' in ''.join(c['source'])))
    assert "sort_values(['series','_t'],kind='stable',na_position='last')" in source
    frame = pd.DataFrame(dict(series=['A', 'A', 'B', 'A'], recorded_time=['1991-11-01', '1991-10-01', '1991-10-05', None]))
    order = pd.to_datetime(frame.recorded_time, errors='coerce')
    out = frame.assign(_t=order).sort_values(['series', '_t'], kind='stable', na_position='last').drop(columns='_t')
    t = out.recorded_time.tolist()
    assert t[:2] == ['1991-10-01', '1991-11-01'] and pd.isna(t[2]) and t[3] == '1991-10-05'


def test_portable_paths_use_config_spelling_and_home_links(tmp_path, monkeypatch):
    """hal: /data is a link to /mnt/..., and ~/Developer is a link to another disk."""
    import json
    import lib.portable as portable_module
    from lib.portable import portable, localize
    real = tmp_path / 'mnt/share/data'
    (real / 'v2/LEGACY').mkdir(parents=True)
    (tmp_path / 'data').symlink_to(tmp_path / 'mnt/share/data')
    config = tmp_path / 'config.json'
    config.write_text(json.dumps({'data_top': str(tmp_path / 'data/v2'), 'output_root': str(tmp_path / 'data/v2/build/utc')}))
    P = dict(DATA_TOP=str(real / 'v2'), OUTPUT_ROOT=str(real / 'v2/build/utc'), FAIR_TOP=str(real / 'v2/build/utc/FAIR'),
             LEGACY_TOP=str(real / 'v2/LEGACY'), CONFIG_FILE=str(config))
    out = portable({'data_top': str(tmp_path / 'data/v2'), 'f': str(tmp_path / 'data/v2/build/utc/FAIR/x')}, P)
    assert out == {'data_top': '$DATA', 'f': '$FAIR/x'}
    assert Path(localize('$LEGACY/a', P)).resolve() == (real / 'v2/LEGACY/a').resolve()
    other = tmp_path / 'disk2/Developer'
    (other / 'flovopy').mkdir(parents=True)
    monkeypatch.setattr(portable_module, '_home_links', lambda: ((str(other), str(Path.home() / 'Developer')),))
    assert portable(str(other / 'flovopy/__init__.py'), P) == '~/Developer/flovopy/__init__.py'


def test_step50_arrivals_link_picks_to_preferred_origin_only():
    from obspy import UTCDateTime
    from obspy.core.event import Event, Origin, Pick, ResourceIdentifier
    ns = definitions('50_build_obspy_catalog.ipynb')
    preferred = Origin(resource_id=ResourceIdentifier('origin/a'), time=UTCDateTime(0))
    other = Origin(resource_id=ResourceIdentifier('origin/b'), time=UTCDateTime(1))
    picks = [Pick(resource_id=ResourceIdentifier(f'pick/{i}'), time=UTCDateTime(2 + i), phase_hint=ph)
             for i, ph in enumerate('PS')]
    event = Event(origins=[preferred, other], picks=picks, preferred_origin_id=preferred.resource_id)
    ns['attach_arrivals'](event)
    ns['attach_arrivals'](event)  # idempotent
    assert [(str(a.pick_id), a.phase) for a in preferred.arrivals] == [('pick/0', 'P'), ('pick/1', 'S')]
    assert not other.arrivals
    assert all(a.time_residual is None and a.time_weight is None and a.distance is None for a in preferred.arrivals)
    ns['attach_arrivals'](Event(picks=picks))  # no origin: nothing to attach, no error
