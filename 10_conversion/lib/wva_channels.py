"""Waveforms that only the multiplexed WVA files hold (step 10).

MDETECT wrote WVA files; the DMX files of the archive were made from them with a list of
stations to keep. Where a WVA file survives, step 10 adds the live channels that the list
left out, and converts events that have a WVA file but no DMX. ``wva_channels.csv`` says
which channels, over which files. The DMX remains the source of every other trace.
"""
from pathlib import Path

import pandas as pd
from obspy import Stream

RULES = Path(__file__).resolve().parents[1] / "wva_channels.csv"
KEPT_IN_DMX = frozenset("IRIG PIEZ UBOZ GRNZ PPOZ PPOE PPON BURZ BUGZ CABZ CABN CRWZ DONZ FNGZ PI2Z QADZ ST2Z".split())


def load_rules(path=RULES):
    rules = pd.read_csv(path, comment="#", dtype=str)
    if not rules.action.isin(["add", "omit"]).all():
        raise ValueError(f"{path}: action must be add or omit")
    return rules


def action(rules, name, event_id):
    """'add' or 'omit' for an extra channel in a file; an unlisted channel is an error, not a guess."""
    hit = rules[(rules.legacy_name == name) & (rules.first_event <= event_id) & (event_id <= rules.last_event)]
    if len(hit) != 1:
        raise ValueError(f"{name} in {event_id}: {len(hit)} rules in wva_channels.csv")
    return hit.action.iloc[0]


def wva_files(folder):
    """{event ID: path} of the WVA files (a few carry the extension WVM but have the same format)."""
    found = {}
    for path in sorted(Path(folder).rglob("*")) if Path(folder).is_dir() else []:
        if path.suffix.upper() in (".WVA", ".WVM"):
            if path.stem.upper() in found:
                raise ValueError(f"Two WVA files for {path.stem}: {found[path.stem.upper()]}, {path}")
            found[path.stem.upper()] = path
    return found


class WVASource:
    """Reader, extra files and clock marker for ``convert_dmx_to_seisan``."""

    def __init__(self, wva_top, dmx_files, *, network, recover_partial=False, rules=None):
        self.files = wva_files(wva_top)
        self.dmx = sorted(Path(p) for p in dmx_files)
        self.rules = load_rules() if rules is None else rules
        self.network, self.recover_partial = network, recover_partial
        self.log = []                      # one row per extra channel seen
        have = {p.stem.upper() for p in self.dmx}
        self.wva_only = [p for e, p in self.files.items() if e not in have]

    def all_files(self):
        return self.dmx + self.wva_only

    @staticmethod
    def event_id(path):
        from flovopy.legacy.suds.vdap import extract_event_id
        return extract_event_id(path, extensions=("DMX", "WVA", "WVM"))

    def _read_wva(self, path):
        from flovopy.legacy.suds.reader import read_suds_file
        return read_suds_file(path, defaultnet=self.network)

    def _extras(self, stream, event_id, path):
        out = Stream()
        for tr in stream:
            name = tr.stats.station.upper()
            if name in KEPT_IN_DMX:
                continue
            what = action(self.rules, name, event_id)
            self.log.append(dict(event_id=event_id, legacy_name=name, action=what, npts=int(tr.stats.npts),
                                 range_counts=int(tr.data.max()) - int(tr.data.min()) if tr.stats.npts else 0,
                                 wva_file=str(path)))
            if what == "add":
                out.append(tr)
        return out

    def read(self, path):
        from flovopy.legacy.suds.vdap import read_dmx_file
        path, event = Path(path), self.event_id(path)
        if path.suffix.upper() != ".DMX":
            st = self._read_wva(path)
            return Stream([t for t in st if t.stats.station.upper() in KEPT_IN_DMX]) + self._extras(st, event, path)
        st = read_dmx_file(path, defaultnet=self.network, recover_partial=self.recover_partial)
        wva = self.files.get(event)
        if not st or wva is None:
            return st
        extras = self._extras(self._read_wva(wva), event, wva)
        for tr in extras:
            a, b = tr.stats, st[0].stats
            if abs(a.starttime - b.starttime) > 1e-6 or a.sampling_rate != b.sampling_rate or a.npts != b.npts:
                raise ValueError(f"{event}: WVA and DMX differ in start time, rate or length")
        return st + extras

    def time_correction(self, correct):
        """Wrap the clock rule: a WVA-only event has no DMX header, so its marker comes from the WVA header."""
        if correct is None:
            return None

        def wrapped(path, event_id, starttime, header=None):
            if Path(path).suffix.upper() != ".DMX":
                header = {"localtime": wva_localtime(path), "timecorrect": None}
            return correct(path, event_id, starttime, header)
        return wrapped


def wva_localtime(path):
    """Seconds to add to the header time for the PC wall clock: the DMX ``localtime`` field."""
    from flovopy.legacy.suds.wva import read_wva
    st, _ = read_wva(path, mode="prefix")
    return float(st[0].stats.wva.pc_clock_start - st[0].stats.starttime)
