# LEGACY on Box against the 2025 release on hal (9 December 2026)

This note compares the two copies of LEGACY, the original input data. The pipeline has been reading the Box copy; hal holds the copy in the 2025 release. Every file was compared by SHA-256. Neither copy was changed.

- **Box:** `~/Library/CloudStorage/Box-Box/thompsong/DATA/pinatubo1991/LEGACY`. 23,170 files, not counting `.DS_Store`.
- **hal:** `/data/Pinatubo/ASSEMBLED-25-028-THOMPSON-PINATUBO1991/LEGACY`. 22,679 files.

## Result
- **Identical:** 22,573 files with the same path and content. These include every file in `WAVEFORM_DATA` and `HELICORDERS`.
- **Line endings only:** 49 text files. Box has the DOS CRLF originals; hal has them converted to LF. They are 47 BOB text files (`BOB_*.TXT`, `MAP.TXT`, `STATIONS.TXT`), `STATION_METADATA/PIN_STA_ALL.txt`, and `moritimes.txt`, which hal holds as `times_only/moritimes.txt`.
- **BOB ZIPs:** step 60 unpacked them on Box (424 SSAM, 55 MUDFLOW and 11 TILT files, among others) and moved the ZIPs to `LEGACY/bob_zipfiles_obsolete/`. On hal they are still packed.
- **EVENT_METADATA reorganised on hal:** the same contents, moved into `obsolete/`, `thurber/` and `times_only/`, with the monthly phase files renamed `pin199105.PHA` … `pin199108.PHA`. Box keeps the original flat names (`pinmay91.pha` …), which are the ones the pipeline reads.
- **One file differs in content:** `pinjun91.pha` on Box has 38 more lines than hal's `pin199106.PHA`. They are a second HYPO71 control block (`HEAD … RESET TEST(..)`), inserted after line 5,631. On hal it has been removed.
- **On hal only:**
  - `MUDFLOW/MARL/06AUG91.TMP`, `MARL/07AUG91.TMP`, `USAC/08AUG91.TMP`;
  - `RSAM/RSAM/NEWFILE.EXE`;
  - `obsolete/MORIPRE.norm`, `Pinatubo_all.norm`, `MORIPRE_not_in_Pinatubo.txt`.
- **On Box only:** `STATION_METADATA/NETWORK_HISTORY/`, 8 files. These are step 70's inputs: source lists, extracted text, evidence JSON and a relief grid.

## Consequence
The new FAIR products are built from the Box copy. That copy is therefore the LEGACY to publish with them, and the one to move to hal. Decide whether to keep the hal-only files: the `.TMP` files, `NEWFILE.EXE` and the `.norm` files. The 2025 release on hal should stay unchanged until its replacement is accepted.

Lists: `DIFF.txt`, `ONLY_BOX.txt` and `ONLY_HAL.txt`, written next to the checksum files during the comparison. Those are in a temporary folder; rerun the comparison to regenerate them.

## LEGACY v2 on hal
The Box copy was moved to hal as `/data/Pinatubo/PINATUBO1991_v2/LEGACY` on 9 December 2026.

- **Hard links:** 22,646 files, including 74 that hal holds under a new name, are hard links to the identical files in the 2025 release, so they take no extra disk space.
- **Copied from Box:** 523 files, about 60 MB. They are the unpacked BOB files and moved ZIPs, the 49 CRLF originals, Box's `pinjun91.pha` and `NETWORK_HISTORY`.
- **Checked:** all 23,169 files match the Box SHA-256 list, and the 2025 release still matches its own list.
- **Left out:** the macOS file `WAVEFORM_DATA/SUDS/._.DS_Store`, and the hal-only files listed above.
- **Caution:** do not edit a v2 file in place. Its hard-linked twin in the 2025 release would change too. Replacing a file (writing a new one and renaming it over the old) is safe.
