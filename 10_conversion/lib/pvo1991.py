"""PVO's original 1991 picks and locations, and repairs to the monthly phase files.

The files come from T. Murray's backup of the PVO seismic PC and are listed in pvo_1991_files.csv
(role, LEGACY path, source, MD5). Nothing in LEGACY is modified; every change is made on reading.

* Card repairs (monthly_card_repairs.csv): 17 cards of the monthly files damaged by stray bytes, each
  with the intact copy found in another file. ``split`` marks a damaged separator: the block is split
  at that line, so the numbering of later blocks (and their event IDs) does not change.
* Later 1993 picks (pick_revisions.csv): 264 events were picked again in June-August 1993, after the
  version in pinmay91.pha and pinjun91.pha. The later picks replace the block's picks and keep its ID.
* 1991 picks: daily and weekly HYPO71 inputs, on the PC wall clock (stream pick_pvo1991); the files in
  August91 hold one waveform file each and are on its header clock (stream pick_individual).
* 1991 locations: the merged HYPO71PC list, then daily lists for the events it leaves out.
"""
from __future__ import annotations

import csv
from bisect import bisect_left, insort
import re
import tempfile
from pathlib import Path

import numpy as np
import pandas as pd

from flovopy.legacy.hypo71.summary import parse_hypo71_line
from lib.clock import _regimes, apply_pick_clock, utc_enabled
from lib.pha_parser import filter_pick_group, parse_pha_file

TABLES = Path(__file__).resolve().parents[1]
PICK_COLUMNS = ["station", "channel", "seed_id", "phase", "onset", "first_motion", "weight"]


def read_table(name):
    with open(TABLES / name, newline="") as handle:
        return list(csv.DictReader(handle))


def files(legacy, *roles):
    """LEGACY paths of the listed files with these roles, in table order; an absent file is an error."""
    paths = [Path(legacy) / r["target"] for r in read_table("pvo_1991_files.csv") if r["role"] in roles]
    missing = [str(p) for p in paths if not p.is_file()]
    if missing:
        raise FileNotFoundError(f"{len(missing)} files of pvo_1991_files.csv are not in LEGACY, e.g. {missing[0]}")
    return paths


# --- monthly phase files -------------------------------------------------------------------------
def _split_events(events, line, errors, name):
    """Split the event that spans a damaged separator line."""
    out = []
    for ev in events:
        parts = [[p for p in ev["picks"] if p["raw_lineno"] < line], [p for p in ev["picks"] if p["raw_lineno"] > line]]
        if not all(parts):
            out.append(ev)
            continue
        for i, picks in enumerate(parts):
            out.append({**ev, "picks": picks, "sub_index": ev["sub_index"] + i,
                        "origin_time": min(p["time"] for p in picks)})
        errors.append(f"{name}:{line}: info: damaged separator repaired; block {ev['block_index']} split")
    return out


def parse_monthly(path, errors, repairs=None):
    """parse_pha_file with the card repairs applied to a temporary copy."""
    path = Path(path)
    repairs = [r for r in (read_table("monthly_card_repairs.csv") if repairs is None else repairs) if r["file"] == path.name]
    lines = path.read_bytes().split(b"\n")
    for r in repairs:
        n = int(r["line"]) - 1
        found = lines[n].rstrip(b"\r").decode("latin-1").encode("unicode_escape").decode().rstrip()
        if found != r["damaged"].rstrip():
            raise ValueError(f"{path.name}:{r['line']}: card is {found!r}, not the damaged card in the repair table")
        lines[n] = b"" if r["action"] == "split" else r["repaired"].encode("latin-1") + b"\r"
        errors.append(f"{path.name}:{r['line']}: info: damaged card repaired from {r['source']}")
    with tempfile.TemporaryDirectory() as folder:
        copy = Path(folder) / path.name
        copy.write_bytes(b"\n".join(lines))
        events = parse_pha_file(copy, errors)
    for r in repairs:
        if r["action"] == "split":
            events = _split_events(events, int(r["line"]), errors, path.name)
    return events


def pick_numbers(paths, *, max_pick_span=30.0):
    """{(event_id, line, phase): number} of the picks read without repairs or later picks.

    Pick IDs end in this running number, so the picks release 1.0 already had keep their IDs.
    """
    numbers = {}
    for path in paths:
        for ev in parse_pha_file(path):
            event_id = f"{Path(path).stem}_block{ev['block_index']:04d}" + (f"_{ev['sub_index'] + 1}" if ev["sub_index"] else "")
            for p in filter_pick_group(ev["picks"], max_span_seconds=max_pick_span):
                numbers[event_id, p["raw_lineno"], p["phase"]] = len(numbers) + 1
    return numbers


def later_picks(legacy):
    """{monthly event_id: (file name, picks)} for the events picked again in 1993."""
    paths = {p.name: p for p in files(legacy, "picks_1993_later")}
    out = {}
    for r in read_table("pick_revisions.csv"):
        events = parse_pha_file(paths[r["file"]])
        if len(events) != 1:
            raise ValueError(f"{r['file']}: expected one event, found {len(events)}")
        out[r["monthly_event_id"]] = (r["file"], events[0]["picks"])
    return out


# --- 1991 picks ----------------------------------------------------------------------------------
def _without_header(path):
    """Text of a HYPO71 input with its header cards blanked, so that line numbers do not change."""
    lines = path.read_bytes().replace(b"\r\n", b"\n").decode("latin-1").split("\n")
    if re.match(r"\s*HEAD", lines[0]):
        control = next(i for i, l in enumerate(lines) if re.match(r"\s+\d+\.\s+\d+\.\s+\d+\.\s+\d\.\d\d", l))
        lines[:control + 1] = [""] * (control + 1)
    return "\n".join(lines)


def _drop_copies(df):
    """Keep one copy of each event: the files overlap. Two shared picks (or all of a smaller event) make a copy."""
    keys = df["seed_id"] + df["phase"] + pd.to_datetime(df["pick_time"], format="ISO8601").dt.round("10ms").astype(str)
    sets = {k: set(v) for k, v in keys.groupby(df["event_id"])}
    owner, keep = {}, []
    for event in sorted(sets, key=lambda k: (-len(sets[k]), k)):
        shared = pd.Series([owner[k] for k in sets[event] if k in owner]).value_counts()
        if len(shared) and shared.iloc[0] >= min(2, len(sets[event])):
            continue
        for k in sets[event]:
            owner.setdefault(k, event)
        keep.append(event)
    return df[df["event_id"].isin(keep)].reset_index(drop=True)


def read_picks(legacy, config, errors, *, max_pick_span=30.0):
    """All 1991 picks in the columns of the monthly pick index, one copy per event, in UTC."""
    rows = []
    for path in files(legacy, "picks_1991"):
        single = path.parent.name == "August91"
        with tempfile.TemporaryDirectory() as folder:
            copy = Path(folder) / path.name
            copy.write_text(_without_header(path), encoding="latin-1")
            events = parse_pha_file(copy, errors)
        for ev in events:
            event_id = path.stem if single else f"pvo1991_{path.stem}_block{ev['block_index']:04d}"
            if not single and ev["sub_index"]:
                event_id += f"_{ev['sub_index'] + 1}"
            for p in filter_pick_group(ev["picks"], max_span_seconds=max_pick_span):
                rows.append({"raw_line": p["raw_line"], "raw_lineno": p["raw_lineno"], "event_id": event_id,
                             "event_id_source": "pvo1991_phase_block", "pha_file": path.name,
                             **{c: p.get(c) for c in PICK_COLUMNS}, "pick_time": str(p["time"]), "_single": single})
    df = pd.DataFrame(rows)
    parts = [apply_pick_clock(g.drop(columns="_single"), config, "pick_individual" if s else "pick_pvo1991")
             for s, g in df.groupby("_single")]
    df = _drop_copies(pd.concat(parts, ignore_index=True))
    df.loc[df["event_id"].str.match(r"\d"), "event_id"] = "pvo1991_" + df["event_id"]
    df = df.sort_values(["event_id", "station", "pick_time"], kind="stable").reset_index(drop=True)
    df.insert(3, "pick_id", [f"pvo1991_{e}_{i + 1}" for i, e in enumerate(df["event_id"].str.removeprefix("pvo1991_"))])
    return df


def classify_events(picks, held, *, search_s=4.0, agree_s=1.0):
    """Compare 1991 events with the picks already held (all UTC). Returns one row per 1991 event.

    ``status``: ``held`` (two or more stations' P times agree with one held event, or the only one does),
    ``uncertain`` (one of several stations agrees) or ``new``. S times are used for events without P.
    """
    t = lambda s: pd.to_datetime(s, format="mixed", utc=True).astype("datetime64[ns, UTC]").astype("int64").to_numpy() / 1e9
    held = held[["event_id", "seed_id", "phase", "pick_time"]].assign(t=t(held["pick_time"]))
    index = {k: g.sort_values("t") for k, g in held.groupby(["seed_id", "phase"])}
    rows = []
    for event, g in picks.assign(t=t(picks["pick_time"])).groupby("event_id", sort=True):
        use = g[g.phase == "P"] if (g.phase == "P").any() else g
        use = use.drop_duplicates(["seed_id", "phase"])
        diffs = {}
        for p in use.itertuples():
            h = index.get((p.seed_id, p.phase))
            if h is None:
                continue
            lo, hi = np.searchsorted(h.t.values, [p.t - search_s - agree_s, p.t + search_s + agree_s])
            for e, x in zip(h.event_id.values[lo:hi], h.t.values[lo:hi]):
                diffs.setdefault(e, []).append(x - p.t)
        best = (0, 0.0, None)
        for e, d in diffs.items():
            m = float(np.median(d))
            n = sum(abs(x - m) < agree_s for x in d)
            if abs(m) <= search_s and (n, -abs(m)) > (best[0], -abs(best[1])):
                best = (n, m, e)
        status = "held" if best[0] >= min(2, len(use)) else "uncertain" if best[0] else "new"
        rows.append(dict(event_id=event, status=status, held_event_id=best[2], n_agree=best[0],
                         median_difference_s=round(best[1], 3) if best[2] else None, n_picks=len(g)))
    return pd.DataFrame(rows)


# --- 1991 locations ------------------------------------------------------------------------------
def _nearest(times, t):
    """Distance from t to the nearest value of a sorted list."""
    i = bisect_left(times, t)
    return min((abs(x - t) for x in times[max(0, i - 1):i + 1]), default=float("inf"))


_RECORD = re.compile(r"9[1-3][ \d]{4} [ \d]{4} ?[ \d.]{5}")


def read_locations(legacy, config, *, repeat_s=2.0, daily_gap_s=5.0):
    """(origins, rejects) of the 1991 HYPO71PC lists, in the columns of the other step-40 indexes.

    The six files of the merged list come first; a row within ``repeat_s`` of an earlier row is a repeat.
    A daily list adds only origins more than ``daily_gap_s`` from every one already taken, so another
    solution of the same earthquake is not indexed twice. Every line is indexed or rejected with a reason.
    ``quality`` is left empty because it holds HYPOELLIPSE letters; HYPO71's own letters are in ``note``.
    """
    rows, rejects, taken = [], [], []
    for path in files(legacy, "locations_1991", "locations_1991_daily"):
        daily = path.name not in MERGED_LIST or path.parent.name != "Seismo2"
        accepted = list(taken)
        for n, raw in enumerate(path.read_bytes().replace(b"\r\n", b"\n").decode("latin-1").split("\n"), 1):
            line = raw.rstrip("\r\x1a ")
            reject = lambda reason: rejects.append(dict(source_file=path.name, source_line=n, reason=reason, raw_text=line))
            if not line:
                continue
            parsed = None
            if len(line) >= 44 and _RECORD.match(line):  # this list writes "-" for north and east
                parsed = parse_hypo71_line(line[:20] + "N" + line[21:30] + "E" + line[31:], require_magnitude=False, extended=True)
            if parsed is None:
                reject("not_a_summary_record")
                continue
            t = float(parsed["origin_time"].timestamp)
            # The lists are not in strict time order, so compare with every origin taken so far. Within one daily
            # list, only a repeat is dropped: its events may be close together.
            if daily and _nearest(accepted, t) <= daily_gap_s:
                reject("already_in_earlier_list")
                continue
            if _nearest(taken, t) <= repeat_s:
                reject("repeat")
                continue
            insort(taken, t)
            letter = (parsed["quality"] or "")[:1]
            rows.append(dict(origin_time=parsed["origin_time"].datetime.isoformat(), latitude=round(parsed["latitude"], 6),
                             longitude=round(parsed["longitude"], 6), depth_km=parsed["depth_km"],
                             magnitude=parsed["magnitude"], reported_magnitude=parsed["magnitude"], rms=parsed["rms"],
                             nass=parsed["n_ass"], gap=parsed["gap"], max_error_km=None, quality=None,
                             source_file=path.name, source_line=n, processing_date="1991",
                             note="; ".join(filter(None, [f"HYPO71 quality:{letter}" if letter else "",
                                                          f"erh_km:{parsed['erh_km']:g}" if parsed["erh_km"] is not None else "",
                                                          f"erz_km:{parsed['erz_km']:g}" if parsed["erz_km"] is not None else "",
                                                          "daily list" if daily else ""])), raw_text=line))
    origins = pd.DataFrame(rows)
    if utc_enabled(config):
        origins["_seq"] = origins.source_file + ":" + origins.source_line.map("{:06d}".format)
        origins = _regimes(config).apply(origins, "hypo_pvo1991", "origin_time", seq_column="_seq").drop(columns="_seq")
    return origins, pd.DataFrame(rejects, columns=["source_file", "source_line", "reason", "raw_text"])


MERGED_LIST = ("BEFORE.PUN", "AFTER.PUN", "AUG01-31.PUN", "SEP01-30.PUN", "OCT01-31.PUN", "NOV01-30.PUN")
