"""PVO's 1991 picks and locations, and the repairs to the monthly phase files (lib.pvo1991)."""
import sys
from pathlib import Path

import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT.parent / 'scripts')]
from lib import pvo1991                                  # noqa: E402
from lib.clock import regimes                            # noqa: E402

UTC = {'time_basis': 'utc'}
A = 'PIEZIPD0 910530154827.54'
B = 'PPOZEPD0 910530154825.90'
C = 'UBOZEPD2 910530154836.48'


def test_tables_agree_with_each_other():
    files = pvo1991.read_table('pvo_1991_files.csv')
    assert len({r['target'] for r in files}) == len(files)
    later = {Path(r['target']).name for r in files if r['role'] == 'picks_1993_later'}
    revisions = pvo1991.read_table('pick_revisions.csv')
    assert later == {r['file'] for r in revisions} and len({r['monthly_event_id'] for r in revisions}) == len(revisions) == 264
    assert len(pvo1991.read_table('monthly_card_repairs.csv')) == 17


def test_card_repair_and_split_keep_block_numbers(tmp_path):
    path = tmp_path / 'm.pha'
    path.write_bytes(b'\r\n'.join([A.encode(), b'PP\x00Z', b' \x00S 10', C.encode(), b'      10', B.encode(), b'      10', b'']))
    repairs = [dict(file='m.pha', line='2', action='replace', damaged='PP\\x00Z', repaired=B, source='x'),
               dict(file='m.pha', line='3', action='split', damaged=' \\x00S 10', repaired='10', source='x')]
    before, errors = path.read_bytes(), []
    events = pvo1991.parse_monthly(path, errors, repairs)
    assert [(e['block_index'], e['sub_index'], len(e['picks'])) for e in events] == [(0, 0, 2), (0, 1, 1), (1, 0, 1)]
    assert path.read_bytes() == before
    with pytest.raises(ValueError, match='not the damaged card'):
        pvo1991.parse_monthly(path, [], [dict(repairs[0], damaged='other')])


def _picks(event, times, phase='P'):
    return [dict(event_id=event, seed_id=s, phase=phase, pick_time=t) for s, t in times.items()]


def test_classification():
    held = pd.DataFrame(_picks('h1', {'a': '1991-06-01T00:00:01', 'b': '1991-06-01T00:00:02', 'c': '1991-06-01T00:00:03'}))
    new = pd.DataFrame(_picks('same', {'a': '1991-06-01T00:00:01.2', 'b': '1991-06-01T00:00:02.1'})
                       + _picks('one', {'a': '1991-06-01T00:00:01.2', 'b': '1991-06-01T00:00:30'})
                       + _picks('single', {'c': '1991-06-01T00:00:03'})
                       + _picks('later', {'a': '1991-06-01T00:05:00', 'b': '1991-06-01T00:05:01'}))
    r = pvo1991.classify_events(new, held).set_index('event_id')
    assert r.status.to_dict() == {'same': 'held', 'one': 'uncertain', 'single': 'held', 'later': 'new'}
    assert r.held_event_id['same'] == 'h1' and pd.isna(r.held_event_id['later'])


def test_clock_across_the_reset():
    table = regimes()
    for stream, seq, t, hours in [('hypo_pvo1991', 'BEFORE.PUN:000658', '1991-05-26T08:41:43', -8),
                                  ('hypo_pvo1991', 'BEFORE.PUN:000659', '1991-05-26T01:40:38', 0),
                                  ('pick_pvo1991', 'MAY16-31.PHA:002266', '1991-05-26T08:41:45', -8),
                                  ('pick_pvo1991', 'MAY16-31.PHA:002268', '1991-05-26T01:40:41', 0),
                                  ('hypo_pvo1991', 'NOV01-30.PUN:000010', '1991-11-02T00:00:00', 0),
                                  ('pick_pvo1991', 'MAY06-15.PHA:000010', '1991-05-10T00:00:00', -8)]:
        assert table.lookup(stream, t, seq)['offset_s'] == hours * 3600, (stream, seq)


def _summary(minute, sec, lon='120-22.00'):
    return f'910701 15{minute:2d} {sec:5.2f} 15- 9.51 {lon}   0.15   0.52  6 128  2.2 0.11  1.7  2.4 B1'


def test_locations_merge(tmp_path, monkeypatch):
    main, daily = tmp_path / 'Seismo2' / 'AFTER.PUN', tmp_path / 'JimFolder' / 'AFTER.PUN'
    for path, lines in ((main, [_summary(9, 1), _summary(3, 27.17), _summary(5, 1), _summary(3, 28.0), 'HEAD x']),
                        (daily, [_summary(3, 31.0), _summary(20, 1)])):
        path.parent.mkdir()
        path.write_text('\r\n'.join(lines))
    monkeypatch.setattr(pvo1991, 'files', lambda legacy, *roles: [main, daily])
    origins, rejects = pvo1991.read_locations(tmp_path, UTC)
    assert origins.source_line.tolist() == [1, 2, 3, 2]            # the repeat is not next to its first copy
    assert rejects.reason.tolist() == ['repeat', 'not_a_summary_record', 'already_in_earlier_list']
    first = origins.iloc[1]
    assert (round(first.latitude, 4), round(first.longitude, 4), first.magnitude, first.gap) == (15.1585, 120.3667, 0.52, 128)
    assert first.origin_time == '1991-07-01T15:03:27.170000' and pd.isna(first.quality)
    assert first.note == 'HYPO71 quality:B; erh_km:1.7; erz_km:2.4' and origins.note[3].endswith('daily list')


def test_add_listed_files(tmp_path):
    from build_repaired_legacy import add_listed, md5
    table = tmp_path / 't.csv'
    table.write_text(f"target,source,md5\nE/a.PHA,x,{md5(b'data')}\n")
    out = tmp_path / 'out'
    out.mkdir()
    assert add_listed(lambda n: b'bad', table, out)[0] and not (out / 'E').exists()
    assert add_listed(lambda n: b'data', table, out) == ([], 1) and (out / 'E/a.PHA').read_bytes() == b'data'
    assert 'already there' in add_listed(lambda n: b'data', table, out)[0][0]
