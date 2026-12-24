# What T. Murray's files add to release 1.0

Ledger for release 1.1, begun 23 December 2026. Source: the backup of the PVO seismic PC's files kept by T. Murray ("BackupData", received 23 December 2026). It covers only additions and repairs from that source. Release 1.1 also changes the instrument responses, the station coordinates (CAB, BUR, WGS84) and the software version; those are recorded elsewhere.

Status: **included** = in the 1.1 build of 23 December 2026; **pending** = found and checked, not yet in the build; **excluded** = looked at and left out.

## Totals (conversion steps, 1.0 against the new build)

| | 1.0 | New build | Difference |
|---|---|---|---|
| Waveform files converted | 21,458 | 21,633 | +175 |
| Traces | 152,899 | 160,129 | +7,247, -17 |
| Samples | 1,010,185,728 | 1,058,844,160 | +48,658,432 |
| Existing traces with corrected samples | | 288 | |
| Existing traces with a changed time | | 0 | |
| Waveform files with picks | 7,715 | 8,089 | +374 |
| Waveform files with a hypocentre | 6,763 | 13,068 | +6,305 |
| Waveform files with neither | 13,412 | 8,182 | -5,230 |
| Pick groups with no waveform | 232 | 181 | -51 |
| Picks in the merged index | 58,068 | 61,154 | +3,086 |
| Hypocentre origins | 15,692 | 28,671 | +12,979 |
| Hypocentre groups | 7,167 | 13,701 | +6,534 |
| Groups with a preferred magnitude | 3,416 | 10,360 | +6,944 |
| Events in the catalogue | 21,922 | 22,272 | +350 |

The +175 files are 158 missing DMX files, 7 WVA-format triggers, and 10 files that 1.0 could not convert. No file was lost. The +3,086 picks are 2,379 from 1991 events, 687 more from the later 1993 picks (1,834 in place of 1,147) and 20 from repaired cards and duplicate checks.

## Included

| Item | Effect | Record |
|---|---|---|
| Damaged DMX files replaced | 341 files: 212 traces added, 17 dead traces removed, 288 corrected | `10_conversion/waveform_repairs.csv` |
| Missing DMX files added, 31 July-1 August (`9107310C`-`9107314W`) | 158 files, 1,108 traces | same |
| Triggers of 16 August with no DMX (`91081601`-`07`) | 7 files, 59 traces | `10_conversion/wva_files.csv` |
| PI2 low-gain vertical (`PI2L`, `XB.PI2..ELZ`), from the WVA files | 5,767 traces | `10_conversion/wva_channels.csv` |
| `QVPZ` (`XB.QVP..EHZ`), 27 November-5 December; station location unknown | 136 traces | same |
| 1991 phase picks: events not held before | 343 events, 2,379 picks, as secondary picks | `10_conversion/pvo_1991_files.csv`; `22_picks_1991.csv` |
| 1991 phase picks: full set | 7,640 events, 57,497 picks, as a separate table with the matching event. The 1993 picks stay in use for the 7,294 events already held; 3 matches are uncertain | same |
| Later 1993 picks | 264 events: 1,834 picks replace 1,147. Event IDs are unchanged | `10_conversion/pick_revisions.csv` |
| Damaged phase cards | 17 repaired | `10_conversion/monthly_card_repairs.csv` |
| 1991 HYPO71PC catalogue, source `pvo1991`, 6 May-17 November | 12,979 origins: 12,440 from the merged list, 539 only in daily files. Preferred only where no other source locates the event (6,530 groups) | `10_conversion/pvo_1991_files.csv` |
| Duplicate locations merged | 315 groups found only in the 1991 lists were second locations of an earthquake already in the list, too far away for the 5 s and 15 km rule. They are matched on predicted P arrivals (within 1 s) and marked `arrival_time` in the origin table | step 43 |
| Hourly SSAM files (`.FFT`), product `ssam_fft` | 690 files: 303,070 records of 16 bands from 16 channels (`DONZ` is all zeros); 235,496 records are not all zero. 5-31 May and 12-14 June (UTC), with a few hours in July and August; 1.0 had no SSAM before 1 June. 7,118 records are also in the text files, with identical values. The files keep the seconds, show that records are about 61 s apart, and hold the band limits. One IceWeb-style spectrogram page per UTC day | `10_conversion/ssam_fft_files.csv`; `BOB/ssam_fft` |
| Clock of the hourly SSAM files | Waveform header clock: UTC = stored time - 15 h before the reset of 26 May, - 7 h after. RSAM and triggers both confirm it. The stored time marks the end of each record. 90 records (10 times) made during the reset are placed by file order, low confidence | `10_conversion/clock_regimes.csv`, stream `ssam_fft`; step 74 |
| Original WVA-format files | 12,284 files, 2.59 GB, added to LEGACY | `10_conversion/wva_files.csv` |

Checks: all 163 replacement files that have a WVA original match it sample for sample. The other replacements are nearly all from July, which has no WVA files; they read cleanly where the old copies did not. Apart from the replaced picks and one time corrected by a repaired card (0.04 s), every monthly pick of 1.0 is unchanged and keeps its ID. No hypocentre group of 1.0 changes its preferred origin; 7,163 of 7,167 keep exactly the same members, and 4 are split. Every waveform difference from 1.0 is explained by one of these items. File-by-file and channel tables: `validation/changes_since_1.0/`.

## Pending

| Item | What it would add |
|---|---|
| 1993 HYPO71PC solutions | 1,948 origins, 66 not in 1.0; mainly useful for their per-reading residuals and errors |

## Excluded

| Item | Reason |
|---|---|
| `BOTZ`, `BORZ` | Hum, steps or no ground signal |
| `PI2L`, 1 October to `9110300W` | Dead channel |
| Recordings `91052000`, `91052001`, `91052100` (`L22`, `JBM` channels) | From another system; origin unknown |
| SUDS files made in 1993 for 21-27 May | Same samples as the DMX files |
| SSAM channels `IRIG`, `BOTZ`, `BORZ` | Time code; no ground signal (10,321 records). They remain in the source files |
| Repeated copies, plot inputs, programs | Nothing new |

## Known problems that remain

- Up to about 15 of the 315 merges may be wrong: with the times shifted by 17-43 minutes, 9-16 groups match by chance.
- 14 groups found only in the 1991 lists still lie within 5 s of another group; their predicted arrivals differ.
- About 25 pairs of groups that were already in 1.0 also look like one earthquake located twice. They are left as published.
- 199 of the new groups fall outside every waveform record.
- Quality varies: about a third of the 1991 origins are well constrained, and a quarter have depths at or near zero.
- No 1991 magnitude exceeds 2.4 before September; after that they reach 4.5. Not explained.
- September has no second copy. 46 files hold an impossible sample value; about 73 are probably damaged.
- Two September files (`91090706`, `91092113`) still cannot be converted.
