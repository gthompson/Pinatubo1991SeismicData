#!/usr/bin/env python
"""Assemble the FAIR and LEGACY packages of the Pinatubo 1991 archive for EarthScope.

The FAIR package follows the layout in papers/ESSD_archive/DATASET_README.md (section 4):

    README.md               papers/ESSD_archive/DATASET_README.md
    clock_regimes.csv       10_conversion/clock_regimes.csv
    SEISAN/                 <build>/utc/FAIR/SEISAN
    metadata/               <build>/utc/FAIR/metadata (no pickles, no LaTeX tables)
    indexes/                selected <build>/utc/pipeline_tmp indexes (INDEXES below)
    BOB/                    <build>/utc/FAIR/BOB
    clock_anchor_check/     <build>/utc/clock_anchor_check

The LEGACY package is the LEGACY folder the build read, without the BOB ZIPs that step 60
unpacked (bob_zipfiles_obsolete/) and without leftovers (.TMP files, NEWFILE.EXE, .norm files).
Hidden files (names starting with '.') are left out of both packages.

Files are hard-linked into the staging folder, so it takes no extra space; never edit a staged
file in place. Each package gets a MANIFEST.sha256 (sha256sum format, paths relative to the
package folder), and --tar writes <out>/FAIR.tar.gz and <out>/LEGACY.tar.gz plus
<out>/manifest.txt with their checksums.

    python scripts/stage_release.py --build /data/Pinatubo/PINATUBO1991_v2/build_release_2026-12-13 \
        --legacy /data/Pinatubo/PINATUBO1991_v2/LEGACY --out /data/Pinatubo/PINATUBO1991_v2/release_1.0.0 --tar
"""
from __future__ import annotations

import argparse
import fnmatch
import hashlib
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
README = REPO / "papers" / "ESSD_archive" / "DATASET_README.md"
CLOCK_RULES = REPO / "10_conversion" / "clock_regimes.csv"

# indexes/ (README section 7, "Indexes"): file names or glob patterns in <build>/utc/pipeline_tmp
INDEXES = [
    "10_waveform_index.csv", "10_file_log.csv", "10_wva_channels.csv",
    "21_superseded_monthly_picks.csv", "22_merged_pick_index.csv", "22_suppressed_picks.csv",
    "32_waveform_pick_event_index.csv", "32_waveform_pick_event_map.csv",
    "32_waveform_pick_event_map_suppressed_duplicates.csv",
    "40_*_index.csv", "40_*_index_clock_unresolved.csv", "41_summary_file_index.csv",
    "40_*_rejected_lines.csv", "4[01]_summary_file_unparsed_lines.txt",
    "43_hypo71_origin_index.csv", "43_hypo71_event_index.csv",
    "51_daily_event_counts.csv",
]

FAIR_EXCLUDE = ["*.pkl", "*.tex"]
LEGACY_EXCLUDE_DIRS = {"bob_zipfiles_obsolete"}
LEGACY_EXCLUDE = ["*.TMP", "*.tmp", "NEWFILE.EXE", "*.norm"]


def hidden(name: str) -> bool:
    return name.startswith(".")


def excluded(name: str, patterns) -> bool:
    return any(fnmatch.fnmatchcase(name, p) for p in patterns)


def link(src: Path, dst: Path) -> None:
    dst.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.link(src, dst)
    except OSError:
        shutil.copy2(src, dst)


def stage_tree(src: Path, dst: Path, patterns, skip_dirs=frozenset()) -> int:
    n = 0
    for root, dirs, files in os.walk(src):
        dirs[:] = sorted(d for d in dirs if not hidden(d) and d not in skip_dirs)
        for f in sorted(files):
            if hidden(f) or excluded(f, patterns):
                continue
            p = Path(root) / f
            link(p, dst / p.relative_to(src))
            n += 1
    return n


def stage_fair(build: Path, out: Path, readme: Path, clock_rules: Path) -> None:
    utc = build / "utc"
    out.mkdir(parents=True)
    shutil.copy2(readme, out / "README.md")
    shutil.copy2(clock_rules, out / "clock_regimes.csv")
    for name, src in [("SEISAN", utc / "FAIR" / "SEISAN"), ("metadata", utc / "FAIR" / "metadata"),
                      ("BOB", utc / "FAIR" / "BOB"), ("clock_anchor_check", utc / "clock_anchor_check")]:
        print(f"  FAIR/{name}: {stage_tree(src, out / name, FAIR_EXCLUDE)} files")
    tmp = utc / "pipeline_tmp"
    picked = sorted({p for pat in INDEXES for p in tmp.glob(pat) if p.is_file()})
    for pat in INDEXES:
        if not any(fnmatch.fnmatchcase(p.name, pat) for p in picked):
            sys.exit(f"no index file matches {pat!r} in {tmp}")
    for p in picked:
        link(p, out / "indexes" / p.name)
    print(f"  FAIR/indexes: {len(picked)} files")


def check_readme_paths(fair: Path, readme: Path) -> None:
    """Every top-level folder and every file path the README names must exist in the package."""
    text = readme.read_text()
    missing = []
    for top in ["SEISAN", "metadata", "indexes", "BOB", "clock_anchor_check"]:
        if not (fair / top).is_dir():
            missing.append(top + "/")
    for ref in re.findall(r"`((?:SEISAN|metadata|indexes|BOB)/[^`*{} ]+)`", text):
        pattern = ref.rstrip("/").replace("/MM", "/[01][0-9]")      # MM stands for the month
        if not any(fair.glob(pattern)):
            missing.append(ref)
    for ref in re.findall(r"\|\s*`([0-9]{2}_[A-Za-z0-9_]+\.csv)`", text):   # rows of the Indexes table
        if not (fair / "indexes" / ref).exists():
            missing.append("indexes/" + ref)
    if missing:
        sys.exit("README names paths missing from the FAIR package: " + ", ".join(sorted(set(missing))))
    print("  README paths: all present")


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def write_manifest(pkg: Path) -> tuple[int, int]:
    files = sorted(p for p in pkg.rglob("*") if p.is_file() and p.name != "MANIFEST.sha256")
    bad = [p for p in files if any(hidden(part) for part in p.relative_to(pkg).parts)]
    if bad:
        sys.exit(f"hidden files staged: {bad[:5]}")
    nbytes = 0
    with open(pkg / "MANIFEST.sha256", "w") as fh:
        for p in files:
            fh.write(f"{sha256(p)}  {p.relative_to(pkg).as_posix()}\n")
            nbytes += p.stat().st_size
    return len(files), nbytes


def make_tar(out: Path, name: str) -> Path:
    tgz = out / f"{name}.tar.gz"
    subprocess.run(["tar", "--sort=name", "--owner=0", "--group=0", "--numeric-owner",
                    "--hard-dereference", "-czf", str(tgz), "-C", str(out), name], check=True)
    return tgz


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--build", type=Path, required=True, help="release build folder (holds utc/)")
    ap.add_argument("--legacy", type=Path, required=True, help="LEGACY folder the build read")
    ap.add_argument("--out", type=Path, required=True, help="new staging folder (must not exist)")
    ap.add_argument("--readme", type=Path, default=README, help="dataset README (default: the repository copy)")
    ap.add_argument("--clock-rules", type=Path, default=CLOCK_RULES, help="clock_regimes.csv (default: the repository copy)")
    ap.add_argument("--tar", action="store_true", help="also write FAIR.tar.gz, LEGACY.tar.gz, manifest.txt")
    a = ap.parse_args(argv)
    if a.out.exists():
        sys.exit(f"{a.out} exists; choose a new folder")
    print("staging FAIR")
    stage_fair(a.build, a.out / "FAIR", a.readme, a.clock_rules)
    check_readme_paths(a.out / "FAIR", a.readme)
    print("staging LEGACY")
    n = stage_tree(a.legacy, a.out / "LEGACY", LEGACY_EXCLUDE, LEGACY_EXCLUDE_DIRS)
    print(f"  LEGACY: {n} files")
    for name in ("FAIR", "LEGACY"):
        nf, nb = write_manifest(a.out / name)
        print(f"{name}: {nf} files, {nb / 1e9:.2f} GB, MANIFEST.sha256 written")
    if a.tar:
        lines = []
        for name in ("FAIR", "LEGACY"):
            tgz = make_tar(a.out, name)
            lines.append(f"{sha256(tgz)}  {tgz.name}  {tgz.stat().st_size} bytes")
            print(f"  {lines[-1]}")
        (a.out / "manifest.txt").write_text("\n".join(lines) + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
