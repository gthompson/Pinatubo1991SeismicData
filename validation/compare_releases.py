#!/usr/bin/env python3
"""What a new build adds to, or changes in, the released archive: every waveform trace and every index.

    python validation/compare_releases.py --old release_1.0.0/FAIR --new build/utc \
        --repairs 10_conversion/waveform_repairs.csv --out build/changes_since_1.0

Waveforms are matched by event ID and compared trace by trace: identifier, start time and samples.
Writes waveform_changes.csv (one row per event that differs), channel_totals.csv, index_counts.csv
and summary.json.
"""
import argparse
import csv
import hashlib
import json
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import pandas as pd


def index(root):
    folder = root / 'indexes' if (root / 'indexes').is_dir() else root / 'pipeline_tmp'
    wav_root = root / 'SEISAN/WAV' if (root / 'SEISAN').is_dir() else root / 'FAIR/SEISAN/WAV'
    table = pd.read_csv(folder / '10_waveform_index.csv', low_memory=False)
    files = {}
    for event, path in zip(table.event_id.astype(str), table.wav_file.astype(str)):
        if event in files:
            raise ValueError(f'{event} appears twice in {folder}')
        files[event] = str(wav_root / path.split('/WAV/')[-1])
    return folder, files


def traces(path):
    from obspy import read
    return {t.id: (str(t.stats.starttime), int(t.stats.npts), hashlib.md5(t.data.astype('<i4').tobytes()).hexdigest())
            for t in read(path)} if path else {}


def compare(job):
    event, old, new = job
    a, b = traces(old), traces(new)
    both = a.keys() & b.keys()
    return dict(event=event, old_file=Path(old).name if old else '', new_file=Path(new).name if new else '',
                old_traces=len(a), new_traces=len(b), added=' '.join(sorted(b.keys() - a.keys())),
                removed=' '.join(sorted(a.keys() - b.keys())),
                samples_changed=' '.join(sorted(i for i in both if a[i][1:] != b[i][1:])),
                time_changed=' '.join(sorted(i for i in both if a[i][0] != b[i][0])),
                old_samples=sum(v[1] for v in a.values()), new_samples=sum(v[1] for v in b.values()),
                old_ids=' '.join(sorted(a)), new_ids=' '.join(sorted(b)))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    for name in ('old', 'new', 'repairs', 'out'):
        ap.add_argument('--' + name, type=Path, required=True)
    ap.add_argument('--workers', type=int, default=6)
    args = ap.parse_args()
    (old_dir, old), (new_dir, new) = index(args.old), index(args.new)
    repairs = {r['event']: r['action'] for r in csv.DictReader(open(args.repairs, newline=''))}
    jobs = [(e, old.get(e), new.get(e)) for e in sorted(old.keys() | new.keys())]
    with ProcessPoolExecutor(args.workers) as pool:
        d = pd.DataFrame(pool.map(compare, jobs, chunksize=100))

    def reason(r):
        if r.event in repairs:
            return {'replace': 'damaged DMX replaced', 'add': 'DMX missing from release 1.0'}[repairs[r.event]]
        if not r.old_file:
            return 'WVA-format file with no DMX'
        extra = set(r.added.split())
        if extra and extra <= {'XB.PI2..ELZ', 'XB.QVP..EHZ'} and not (r.removed or r.samples_changed or r.time_changed):
            return 'channel only in the WVA file'
        return 'UNEXPLAINED'

    changed = d[(d.added + d.removed + d.samples_changed + d.time_changed) != ''].copy()
    changed['reason'] = [reason(r) for r in changed.itertuples()]
    args.out.mkdir(parents=True, exist_ok=True)
    changed.drop(columns=['old_ids', 'new_ids']).to_csv(args.out / 'waveform_changes.csv', index=False)
    a, b = (Counter(i for ids in d[c] for i in ids.split()) for c in ('old_ids', 'new_ids'))
    pd.DataFrame([dict(seed_id=i, release_1_0=a[i], new=b[i], difference=b[i] - a[i]) for i in sorted(a | b)]).to_csv(
        args.out / 'channel_totals.csv', index=False)
    rows = []
    for path in sorted(old_dir.glob('*.csv')):
        other = new_dir / path.name
        n = [sum(1 for _ in csv.reader(open(p, newline=''))) - 1 if p.is_file() else None for p in (path, other)]
        rows.append(dict(index=path.name, release_1_0=n[0], new=n[1], difference=None if None in n else n[1] - n[0]))
    pd.DataFrame(rows).to_csv(args.out / 'index_counts.csv', index=False)
    n = lambda c, rows=changed: int(sum(len(x.split()) for x in rows[c]))
    summary = dict(files_old=len(old), files_new=len(new), traces_old=int(d.old_traces.sum()), traces_new=int(d.new_traces.sum()),
                   samples_old=int(d.old_samples.sum()), samples_new=int(d.new_samples.sum()),
                   new_files=int((d.old_file == '').sum()), lost_files=int((d.new_file == '').sum()),
                   files_changed=len(changed), files_unchanged=len(d) - len(changed),
                   traces_added=n('added'), traces_removed=n('removed'), traces_with_new_samples=n('samples_changed'),
                   traces_with_new_time=n('time_changed'),
                   by_reason={k: dict(files=len(g), traces_added=n('added', g), traces_removed=n('removed', g),
                                      traces_with_new_samples=n('samples_changed', g)) for k, g in changed.groupby('reason')})
    (args.out / 'summary.json').write_text(json.dumps(summary, indent=2) + '\n')
    print(json.dumps(summary, indent=2))
    print(pd.read_csv(args.out / 'channel_totals.csv').to_string(index=False))
    print(pd.read_csv(args.out / 'index_counts.csv').to_string(index=False))


if __name__ == '__main__':
    main()
