"""Step 43: groups only the 1991 lists locate join another group when predicted P arrivals agree."""
import json
from pathlib import Path
import sys

import numpy as np
import pandas as pd

HERE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(HERE))
from lib.travel_time import ArrivalPredictor, read_cards


def _run():
    nb = json.loads((HERE / '43_associate_hypocenters.ipynb').read_text())
    ns = {}
    exec(''.join(nb['cells'][4]['source']), ns)
    return ns['run']


T0 = pd.Timestamp('1991-05-06T12:00:00Z')
NEAR = (15.14, 120.35, 5.0)
FAR = (15.20, 120.10, 15.0)


def _index(path, rows):
    pd.DataFrame([dict(origin_time=(T0 + pd.Timedelta(seconds=t)).isoformat(), latitude=la, longitude=lo, depth_km=z,
                       magnitude=1.0, source_file='f', source_line=i) for i, (t, la, lo, z) in enumerate(rows)],
                 columns=['origin_time', 'latitude', 'longitude', 'depth_km', 'magnitude', 'source_file', 'source_line']).to_csv(path, index=False)
    return path


def _group(tmp_path, brun, pvo, **kw):
    far = [(1e6, 15.1, 120.3, 5.0)]    # keeps every table non-empty
    s = dict(hypo40=_index(tmp_path / 'a.csv', far), hypo41=_index(tmp_path / 'b.csv', far),
             extra_sources={'brun': _index(tmp_path / 'c.csv', brun), 'pvo1991': _index(tmp_path / 'd.csv', pvo)},
             time_tol=5., dist_tol=15., origin_priority=('hypo40', 'pinaall', 'brun', 'pvo1991'), arrival_sources=('pvo1991',),
             out_event_csv=tmp_path / 'e.csv', out_origin_csv=tmp_path / 'o.csv')
    r = _run()(**{**s, **kw})
    assert len(r['df_origins']) == 2 + len(brun) + len(pvo)     # nothing lost or repeated
    assert r['df_origins'].origin_id.is_unique
    return r


def _delay():
    p = ArrivalPredictor()
    return float(np.median(p(*FAR) - p(*NEAR)))


def test_cards():
    sites, tops, vels = read_cards()
    assert len(sites) == 12 and tops == (0.0, 1.0, 4.0, 15.0, 25.0) and vels == (3.3, 5.0, 5.7, 6.7, 8.0)
    assert np.allclose(sites['PIE'], (15 + 10 / 60, 120 + 25.75 / 60))


def test_same_arrivals_join_and_keep_the_other_source_preferred(tmp_path):
    r = _group(tmp_path, [(0.0, *FAR)], [(_delay(), *NEAR)])
    ev = r['df_events']
    assert len(ev) == 2 and ev.sources[0] == 'brun+pvo1991' and ev.preferred_origin_source[0] == 'brun'
    assert r['df_origins'].set_index('origin_id').association.to_dict()['pvo1991_0'] == 'arrival_time'


def test_different_arrivals_stay_apart(tmp_path):
    assert len(_group(tmp_path, [(0.0, *FAR)], [(_delay() + 4, *NEAR)])['df_events']) == 3
    assert len(_group(tmp_path, [(0.0, *FAR)], [(_delay(), *NEAR)], arrival_sources=())['df_events']) == 3


def test_two_groups_of_other_sources_are_never_merged(tmp_path):
    d = _delay()
    r = _group(tmp_path, [(0.0, *FAR), (d, *NEAR)], [(d + 0.1, 15.14, 120.60, 5.0)], arrival_tol=9.)
    assert (r['df_events'].sources.str.count('brun') <= 1).all()


def test_chains_of_1991_groups_lose_nothing(tmp_path):
    rows = [(0.0, 15.14, 120.10, 5.0), (0.3, 15.14, 120.30, 5.0), (0.6, 15.14, 120.50, 5.0), (0.9, 15.14, 120.70, 5.0)]
    r = _group(tmp_path, [], rows + [(50.0, *NEAR)], arrival_tol=50.)
    assert r['df_events'].n_origins.sum() == 7


def test_only_stations_with_picks_are_compared(tmp_path):
    p = ArrivalPredictor()
    k = [list(p.sites).index(s) for s in ('PIE', 'UBO', 'PPO')]
    d = p(*FAR) - p(*NEAR)
    delay = float(np.median(d[k]))
    tol = float(np.median(np.abs(d[k] - delay))) + 0.01
    assert np.median(np.abs(d - delay)) > tol                      # over all stations they disagree
    picks = tmp_path / 'p.csv'
    pd.DataFrame(dict(station=['PIE', 'UBO', 'PPO'], phase='P', pick_time=(T0 + pd.Timedelta(seconds=delay + 3)).isoformat())).to_csv(picks, index=False)
    args = (tmp_path, [(0.0, *FAR)], [(delay, *NEAR)])
    assert len(_group(*args, arrival_tol=tol)['df_events']) == 3
    assert len(_group(*args, arrival_tol=tol, arrival_picks=(picks,))['df_events']) == 2


def test_unlinked_group_is_retried_with_its_other_origin_times():
    from lib.shared import associate_hypocenters
    at = lambda s: (T0 + pd.Timedelta(seconds=s)).isoformat()
    ev = pd.DataFrame(dict(event_id=['a', 'b'], event_class='PICKS_ONLY', starttime=[at(20), at(100)], endtime=[at(30), at(110)]))
    picks = pd.DataFrame(dict(event_id=['a', 'b'], phase='P', pick_time=[at(20), at(100)]))
    hyp = pd.DataFrame(dict(event_id=['1', '2'], preferred_origin_time=[at(5), at(98)], other_origin_times=[at(18), at(18.3)]))
    m, _ = associate_hypocenters(ev, picks, hyp)
    m = m.set_index('event_id_h')
    assert m.event_id_w.to_dict() == {'2': 'b', '1': 'a'}           # the linked one keeps its link
    assert m.first_arrival_minus_origin_s['1'] == 15 and m.method['1'] == 'picks'
    m, _ = associate_hypocenters(ev, picks, hyp.drop(columns='other_origin_times'))
    assert m.event_id_h.tolist() == ['2']
