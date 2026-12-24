#!/usr/bin/env python3
"""Build a repaired copy of LEGACY; the original LEGACY is only read.

    python scripts/build_repaired_legacy.py --legacy /path/LEGACY --backup BackupData.zip --out /path/LEGACY_repaired

10_conversion/waveform_repairs.csv lists the DMX files that are damaged in or missing from
LEGACY, with the MD5 of the LEGACY copy and of the good copy in T. Murray's BackupData.
Every checksum is tested before anything is written. The new folder hard-links the files
that do not change (--copy copies them instead) and holds its own copy of the repaired ones,
so no file in LEGACY is modified. The multiplexed WVA originals listed in 10_conversion/wva_files.csv
are added in WAVEFORM_DATA/WVA (--no-wva leaves them out). Point `legacy_root` in conversion_config.json at the result.

The 1991 phase and location files and the later 1993 phase files listed in 10_conversion/pvo_1991_files.csv
go into EVENT_METADATA (--no-pvo1991 leaves them out). --add-pvo1991-to FOLDER adds only these files to a
folder built earlier; nothing already there is touched. The hourly SSAM files listed in
10_conversion/ssam_fft_files.csv go into WAVEFORM_DATA/SSAM_FFT in the same way (--no-ssam-fft,
--add-ssam-fft-to FOLDER).

--changes-only writes just the repaired and added files and needs no --legacy.
"""
import argparse
import csv
import hashlib
import os
import shutil
import sys
import zipfile
from pathlib import Path

SUDS = Path('WAVEFORM_DATA/SUDS')
WVA = Path('WAVEFORM_DATA/WVA')
TABLE = Path(__file__).resolve().parents[1] / '10_conversion' / 'waveform_repairs.csv'
WVA_TABLE = TABLE.with_name('wva_files.csv')
PVO_TABLE = TABLE.with_name('pvo_1991_files.csv')
SSAM_TABLE = TABLE.with_name('ssam_fft_files.csv')


def md5(data):
    return hashlib.md5(data).hexdigest()


def open_backup(path):
    """Return a function giving the bytes of BackupData/<name>, from the zip or the unzipped folder.

    Names are matched without regard to case, because a few files have lower-case names.
    """
    path = Path(path)
    if path.is_dir():
        root = path / 'BackupData' if (path / 'BackupData').is_dir() else path
        folders = {}

        def read(name):
            folder = root / Path(name).parent
            if folder not in folders:
                folders[folder] = {p.name.upper(): p for p in folder.iterdir()}
            return folders[folder][Path(name).name.upper()].read_bytes()
        return read
    archive = zipfile.ZipFile(path)
    names = {n.upper(): n for n in archive.namelist()}
    return lambda name: archive.read(names[('BackupData/' + name).upper()])


def add_listed(read, table, out, *, check_only=False):
    """Add the files of a target/source/md5 table to ``out``. Returns the problems found; writes only if there are none."""
    with open(table, newline='') as handle:
        rows = list(csv.DictReader(handle))
    problems, data = [], {}
    for row in rows:
        try:
            data[row['target']] = read(row['source'])
        except (KeyError, OSError) as exc:
            problems.append(f"{row['source']}: not in backup ({exc})")
            continue
        if md5(data[row['target']]) != row['md5']:
            problems.append(f"{row['source']}: backup copy has a different MD5")
        if (Path(out) / row['target']).exists():
            problems.append(f"{row['target']}: already there")
    if not problems and not check_only:
        for name, content in data.items():
            path = Path(out) / name
            path.parent.mkdir(parents=True, exist_ok=True)
            with open(path, 'xb') as handle:
                handle.write(content)
            if path.read_bytes() != content:
                problems.append(f'{name}: read back wrongly')
        shutil.copy2(table, Path(out) / Path(table).name)
    return problems, len(rows)


def build(legacy, backup, out, *, table=TABLE, wva_table=None, pvo_table=None, ssam_table=None, changes_only=False, copy=False):
    out = Path(out).resolve()
    if out.exists():
        raise SystemExit(f'{out} exists; choose a new folder')
    with open(table, newline='') as handle:
        rows = list(csv.DictReader(handle))
    legacy = None if changes_only else Path(legacy).resolve()
    if legacy and (out == legacy or legacy in out.parents or out in legacy.parents):
        raise SystemExit('--out must not overlap --legacy')

    read, problems, new = open_backup(backup), [], {}
    for row in rows:
        target = SUDS / row['month'] / f"{row['event']}.DMX"
        try:
            data = read(row['source'])
        except (KeyError, OSError) as exc:
            problems.append(f"{row['event']}: not in backup ({exc})")
            continue
        if md5(data) != row['new_md5']:
            problems.append(f"{row['event']}: backup copy has a different MD5")
        if legacy:
            old = legacy / target
            if row['action'] == 'add' and old.exists():
                problems.append(f"{row['event']}: listed as missing but is in LEGACY")
            elif row['action'] == 'replace' and (not old.exists() or md5(old.read_bytes()) != row['legacy_md5']):
                problems.append(f"{row['event']}: LEGACY copy is absent or has a different MD5")
        new[target] = data
    originals = []
    if wva_table:
        with open(wva_table, newline='') as handle:
            originals = list(csv.DictReader(handle))
        for row in originals:
            try:
                if md5(read(row['source'])) != row['md5']:
                    problems.append(f"{row['event']}: WVA copy in backup has a different MD5")
            except (KeyError, OSError) as exc:
                problems.append(f"{row['event']}: WVA not in backup ({exc})")
        if legacy and (legacy / WVA).exists():
            problems.append(f'{WVA} is already in LEGACY')
    listed = {'pvo_1991': pvo_table, 'ssam_fft': ssam_table}
    for listed_table in filter(None, listed.values()):
        problems += add_listed(read, listed_table, legacy or out, check_only=True)[0]
    if problems:
        raise SystemExit('Nothing written:\n  ' + '\n  '.join(problems[:20]) + f'\n({len(problems)} problems)')

    out.mkdir(parents=True)
    kept = 0
    if legacy:
        for source in sorted(legacy.rglob('*')):
            name = source.relative_to(legacy)
            if source.is_dir():
                (out / name).mkdir(parents=True, exist_ok=True)
            elif name not in new:
                (shutil.copy2 if copy else os.link)(source, out / name)
                kept += 1
    for name, data in new.items():
        (out / name).parent.mkdir(parents=True, exist_ok=True)
        with open(out / name, 'xb') as handle:      # 'x': never write through a hard link
            handle.write(data)
    bad = [str(n) for n, data in new.items() if (out / n).read_bytes() != data]
    for row in originals:
        name = WVA / row['month'] / f"{row['event']}.{row['ext']}"
        (out / name).parent.mkdir(parents=True, exist_ok=True)
        with open(out / name, 'xb') as handle:
            handle.write(read(row['source']))
        if md5((out / name).read_bytes()) != row['md5']:
            bad.append(str(name))
    if bad:
        raise SystemExit(f'{len(bad)} files read back wrongly: {bad[:5]}')
    shutil.copy2(table, out / 'waveform_repairs.csv')
    counts = {'unchanged': kept, 'replaced': sum(r['action'] == 'replace' for r in rows),
              'added': sum(r['action'] == 'add' for r in rows)}
    if wva_table:
        shutil.copy2(wva_table, out / 'wva_files.csv')
        counts['wva'] = len(originals)
    for name, listed_table in listed.items():
        if listed_table:
            bad, counts[name] = add_listed(read, listed_table, out)
            if bad:
                raise SystemExit(f'{len(bad)} problems: {bad[:5]}')
    print(out, counts)
    return counts


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--legacy')
    parser.add_argument('--backup', required=True, help='BackupData.zip or the unzipped folder')
    parser.add_argument('--out')
    parser.add_argument('--no-pvo1991', action='store_true')
    parser.add_argument('--add-pvo1991-to', metavar='FOLDER')
    parser.add_argument('--no-ssam-fft', action='store_true')
    parser.add_argument('--add-ssam-fft-to', metavar='FOLDER')
    parser.add_argument('--changes-only', action='store_true')
    parser.add_argument('--copy', action='store_true', help='copy unchanged files instead of hard-linking them')
    parser.add_argument('--no-wva', action='store_true')
    args = parser.parse_args()
    later = [(args.add_pvo1991_to, PVO_TABLE, 'pvo_1991'), (args.add_ssam_fft_to, SSAM_TABLE, 'ssam_fft')]
    for folder, listed_table, label in later:
        if not folder:
            continue
        if not Path(folder).is_dir():
            parser.error(f'{folder} is not an existing folder')
        found, number = add_listed(open_backup(args.backup), listed_table, folder)
        if found:
            raise SystemExit('\n  '.join([f'{len(found)} problems:'] + found[:20]))
        print(folder, {label: number})
    if args.add_pvo1991_to or args.add_ssam_fft_to:
        sys.exit(0)
    if not args.out:
        parser.error('--out is needed')
    if not args.legacy and not args.changes_only:
        parser.error('--legacy is needed unless --changes-only is given')
    sys.exit(0 if build(args.legacy, args.backup, args.out, wva_table=None if args.no_wva else WVA_TABLE,
                        pvo_table=None if args.no_pvo1991 else PVO_TABLE,
                        ssam_table=None if args.no_ssam_fft else SSAM_TABLE,
                        changes_only=args.changes_only, copy=args.copy) else 1)
