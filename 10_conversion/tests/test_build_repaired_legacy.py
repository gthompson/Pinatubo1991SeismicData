"""The repaired LEGACY folder is built without touching LEGACY, and only if every checksum fits."""
import csv, hashlib, os, sys
from pathlib import Path
import pytest
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'scripts'))
from build_repaired_legacy import SUDS, TABLE, build

h = lambda b: hashlib.md5(b).hexdigest()


@pytest.fixture
def case(tmp_path):
    legacy, backup = tmp_path / 'LEGACY', tmp_path / 'BackupData'
    month = legacy / SUDS / '199107'
    month.mkdir(parents=True)
    (month / 'GOOD.DMX').write_bytes(b'good')
    (month / 'BAD.DMX').write_bytes(b'damaged')
    (legacy / 'notes.txt').write_text('x')
    src = backup / 'July91/wv/Stripped'
    src.mkdir(parents=True)
    (src / 'BAD.DMX').write_bytes(b'repaired')
    (src / 'new.dmx').write_bytes(b'added')
    table = tmp_path / 't.csv'
    with open(table, 'w', newline='') as f:
        w = csv.writer(f)
        w.writerow('event month action legacy_md5 new_md5 new_bytes source evidence'.split())
        w.writerow(['BAD', '199107', 'replace', h(b'damaged'), h(b'repaired'), 8, 'July91/wv/Stripped/BAD.DMX', ''])
        w.writerow(['NEW', '199107', 'add', '', h(b'added'), 5, 'July91/wv/Stripped/NEW.DMX', ''])
    return legacy, backup, table, tmp_path / 'out'


def test_builds_without_changing_legacy(case):
    legacy, backup, table, out = case
    assert build(legacy, backup, out, table=table) == {'unchanged': 2, 'replaced': 1, 'added': 1}
    new, old = out / SUDS / '199107', legacy / SUDS / '199107'
    assert (new / 'BAD.DMX').read_bytes() == b'repaired' and (new / 'NEW.DMX').read_bytes() == b'added'
    assert (old / 'BAD.DMX').read_bytes() == b'damaged' and not (old / 'NEW.DMX').exists()
    assert os.path.samefile(new / 'GOOD.DMX', old / 'GOOD.DMX')


@pytest.mark.parametrize('spoil', ['legacy', 'backup'])
def test_wrong_checksum_writes_nothing(case, spoil):
    legacy, backup, table, out = case
    (legacy / SUDS / '199107/BAD.DMX' if spoil == 'legacy' else backup / 'July91/wv/Stripped/BAD.DMX').write_bytes(b'?')
    with pytest.raises(SystemExit, match='Nothing written'):
        build(legacy, backup, out, table=table)
    assert not out.exists()


def test_wva_originals_are_added_and_checked(case, tmp_path):
    legacy, backup, table, out = case
    (backup / 'August91').mkdir()
    (backup / 'August91/91080100.WVA').write_bytes(b'mux')
    wva = tmp_path / 'w.csv'
    wva.write_text(f'event,month,ext,md5,bytes,source\n91080100,199108,WVA,{h(b"mux")},3,August91/91080100.WVA\n')
    assert build(legacy, backup, out, table=table, wva_table=wva)['wva'] == 1
    assert (out / 'WAVEFORM_DATA/WVA/199108/91080100.WVA').read_bytes() == b'mux'
    (backup / 'August91/91080100.WVA').write_bytes(b'bad')
    with pytest.raises(SystemExit, match='Nothing written'):
        build(legacy, backup, tmp_path / 'out2', table=table, wva_table=wva)


def test_refuses_existing_or_overlapping_output(case):
    legacy, backup, table, _ = case
    for out in (legacy, legacy / 'new'):
        with pytest.raises(SystemExit):
            build(legacy, backup, out, table=table)


def test_repair_table():
    rows = list(csv.DictReader(open(TABLE, newline='')))
    assert len({r['event'] for r in rows}) == len(rows) == 499
    assert sum(r['action'] == 'add' for r in rows) == 158
    assert all(len(r['new_md5']) == 32 and (len(r['legacy_md5']) == 32) == (r['action'] == 'replace') for r in rows)
