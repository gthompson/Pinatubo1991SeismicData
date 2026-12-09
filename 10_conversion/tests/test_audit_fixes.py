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
