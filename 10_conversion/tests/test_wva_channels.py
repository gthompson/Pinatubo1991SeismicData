"""Extra channels from WVA files: only listed ones, only where they are live."""
import struct, sys
from pathlib import Path
import numpy as np
import pytest
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
pytest.importorskip('flovopy.legacy.suds.reader')
from lib.wva_channels import WVASource, action, load_rules, wva_localtime


def write_wva(path, names, epoch=682326250, zone=480, dst=1):
    head = bytearray(1024)
    struct.pack_into('<HHHf', head, 0, 255, 512, 16, 100.80645)
    for k in range(16):
        struct.pack_into('<H', head, 10 + 2 * k, k)
        head[138 + 24 * k:138 + 24 * k + 4] = (names[k] if k < len(names) else 'xxxx').encode()
    for off in (522, 532):
        struct.pack_into('<iHhh', head, off, epoch, 0, zone, dst)
    data = np.random.default_rng(0).integers(1900, 2200, (2, 16, 512)).astype('<u2')
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(bytes(head) + data.tobytes())


def test_rules():
    rules = load_rules()
    assert action(rules, 'PI2L', '9108163O') == 'add'
    assert action(rules, 'PI2L', '9110300O') == 'omit' and action(rules, 'PI2L', '9110300X') == 'add'
    assert action(rules, 'QVPZ', '9112011F') == 'add' and action(rules, 'BOTZ', '9105070B') == 'omit'
    with pytest.raises(ValueError):
        action(rules, 'NEWZ', '91080100')


def test_event_without_dmx(tmp_path):
    write_wva(tmp_path / '199108/91081601.WVM', ['CABZ', 'PI2Z', 'PI2L'])
    source = WVASource(tmp_path, [], network='XB')
    assert [p.name for p in source.all_files()] == ['91081601.WVM']
    st = source.read(source.wva_only[0])
    assert sorted(t.stats.station for t in st) == ['CABZ', 'PI2L', 'PI2Z']
    assert all(t.data.min() < 0 for t in st)             # 2048 offset removed
    assert wva_localtime(source.wva_only[0]) == -25200    # the DMX localtime field for that date
    seen = {}
    source.time_correction(lambda p, e, t, header: seen.update(header) or (0, 'x'))(source.wva_only[0], '91081601', None)
    assert seen['localtime'] == -25200


def test_omitted_and_missing(tmp_path):
    write_wva(tmp_path / '91101001.WVA', ['CABZ', 'PI2L'])
    source = WVASource(tmp_path, [], network='XB')
    assert [t.stats.station for t in source.read(source.wva_only[0])] == ['CABZ']
    assert source.log[0]['action'] == 'omit'
    assert WVASource(tmp_path / 'none', [], network='XB').all_files() == []
