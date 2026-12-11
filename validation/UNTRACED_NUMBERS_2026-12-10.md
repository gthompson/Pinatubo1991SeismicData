# Numbers in the paper and README with no output behind them (31)

From `AUDIT_2026-12-08_numbers.csv`, rows with status `not traceable`. Line numbers are as of 8 December 2026; search for the claim text, since lines have moved.

Decisions made on 11 December 2026 against the release build on hal. Checks that no pipeline output reports are in `untraced_checks/` (set `PINATUBO_V2`). Items 4 and 5 were traced to Lockhart 1996, Mori 1996a and Harlow 1996 in the local references/ folder; none is open.

For each, decide one of:

- **output**: add a step that computes it, so it goes into the generated number file;
- **cite**: it is a historical or instrument fact; give the source (for example Lockhart 1996, McChesney 1999, the BOB manual);
- **soften**: reword without the number;
- **fix**: the closest output disagrees; change the text.

| # | Location | Claim | Value in paper | Closest output found by the audit | Decision |
|---|---|---|---|---|---|
| 1 | `pinatubo_archive.tex:54` | EarthScope Assembled Dataset 25-028 | 25-028 | - || **cite**: dataset identifier, cited as XB_1991. |
| 2 | `pinatubo_archive.tex:60` | stations 1 to 19 km from the summit | 1-19 km | 1.7-18.0 km (pre-eruption, summit 15.13N 120.35E as in make_figures); LIL 20.6 km || **fix**: pre-eruption stations 1.7-18.0 km from the summit (StationXML, summit 15.13N 120.35E); LIL 20.6 km. Now "2 to 18 km". |
| 3 | `pinatubo_archive.tex:70` | 100 mV p-p; 340 Hz spacing 680-3060 Hz; +/-125 Hz | various | - || **cite**: Lockhart 1996 and McChesney 1999, cited in the sentences. |
| 4 | `pinatubo_archive.tex:72` | 406-418 MHz; RF maps 14 May, 27 Jun, 8 Jul; 40 dB vs 72 dB | various | 72 dB = 12-bit (72.2 dB); RF maps in BOB/radio || **output + cite**: 406.28-417.68 MHz and the map dates 14 May, 27 Jun, 8 Jul are in step 68 radio_records.csv; 72 dB = 20 log10(4096). 40 dB: Lockhart 1996 ("from around 40 dB to as much as 70 dB", against the 72 dB of the ADC); citation added. |
| 5 | `pinatubo_archive.tex:81` | CAB stopped ~07:00 UTC 15 June | 07:00 UTC 15 Jun | last pre-eruption waveform 14 Jun 04:05 UTC || **cite**: Mori 1996a ("abandoned the Pinatubo Volcano Observatory (PVO) at around 1500", local) and Harlow 1996 ("We retreated again at about 1500"); citations added. |
| 6 | `pinatubo_archive.tex:85` | 9-dB Yagi antennas | 9 dB | - || **cite**: Lockhart 1996, cited. |
| 7 | `pinatubo_archive.tex:95` | events up to about 120 s | ~120 s | record lengths median 71 s, IQR 51-76 s, max 244 s || **fix**: record lengths median 71 s, 25-75% 51-76 s, 99% 76 s, max 244 s; 10 records exceed 120 s. Now "typically 50-76 s and at most 244 s". |
| 8 | `pinatubo_archive.tex:97` | Tandy 8 bits, ~50 sps, 10-min, three EVNT channels | various | - || **cite**: Murray 1989, cited at the start of the item. |
| 9 | `pinatubo_archive.tex:98` | SLEEPY every 10 minutes | 10 min | - || **output**: tilt_records.csv median spacing 600 s. |
| 10 | `pinatubo_archive.tex:101` | 2 Mb/s network; SQUAB 5-12 June, <12 hr behind | various | - || **cite**: Murray 1996, cited. |
| 11 | `pinatubo_archive.tex:105` | good to about 2 s per day | 2 s/day | - || **cite**: Lee 1988, quoted. |
| 12 | `pinatubo_archive.tex:130` | passband 1-10 Hz | 1-10 Hz | - || **keep**: statement of the response model's intended band, a modelling choice, not a measurement. |
| 13 | `pinatubo_archive.tex:151` | 143 scanned drum records | 143 | - || **cite**: Power 2025 (bib entry still marked VERIFY). |
| 14 | `pinatubo_archive.tex:160` | MORIPRE.SUM = first 1,111 records of Pinatubo_all.sum | 1,111 | - || **checked**: the 1,111 non-blank records of MORIPRE.SUM equal the first 1,111 of Pinatubo_all.sum (untraced_checks; files differ only in blank lines and line endings). |
| 15 | `pinatubo_archive.tex:163` | 143 images of PIE, UBO, CAB, 30 April-17 June | 143 | - || **cite**: Power 2025. |
| 16 | `pinatubo_archive.tex:198` | SSAM 8 hr behind RSAM until 13 Sep, r = 0.72-0.99 | 0.72-0.99 | - || **cite**: clock_regimes.csv evidence column (released with the data); not recomputed by a notebook. |
| 17 | `pinatubo_archive.tex:199` | mudflow matches RSAM at -8 hr until 12 Sep, 0 hr from 15 Sep; files from 15 Nov new format | dates | rules L_PHT to 13 Sep 09:00, L_GMT to 15 Nov || **cite**: clock_regimes.csv evidence (ricky_lahar rows); not recomputed by a notebook. |
| 18 | `pinatubo_archive.tex:200` | hourly CAB counts -8 hr until 13 Sep | 13 Sep | C_PHT to 13 Sep 09:00 || **cite**: clock_regimes.csv evidence (cab_hourly_counts rows); not recomputed by a notebook. |
| 19 | `pinatubo_archive.tex:201` | tilt: charging starts 07:00 label, peaks 11:00-14:00 | 07:00; 11-14 | stated in tilt_metadata.json notes; no computed output || **cite**: clock_regimes.csv evidence (sleepy_tilt row) and tilt_metadata.json; not recomputed by a notebook. |
| 20 | `pinatubo_archive.tex:306` | 2,048-count digitizer offset | 2,048 | - || **code**: offset of 12-bit offset-binary samples (2^11), in the DMX reader. |
| 21 | `pinatubo_archive.tex:317` | minute-60 / seconds>=60 cards rolled over (114 lines) | 114 | not reported by any output; crude fixed-column recount ~115 || **fix**: 115 monthly-card lines with minute 60 or P seconds >= 60 (cards.py on the release pick indexes). Now 115. |
| 22 | `pinatubo_archive.tex:317` | analysts wrote later S as seconds >= 60 (506 cards) | 506 | not reported; crude recount ~518 lines with S seconds >= 60 || **fix**: 518 cards with S seconds >= 60 (516 monthly, 2 single-event; cards.py). Now 518. |
| 23 | `pinatubo_archive.tex:391` | three faults repaired in ObsPy Nordic writer | 3 | - || **code**: the three repairs are in the SEISAN export code. |
| 24 | `pinatubo_archive.tex:427` | lag grows ~1 minute a day | ~1 min/day | - || **fix**: daily median lag rises 1 min on rising days but averages about 0.4 min/day between restarts (ssam_rsam_lag_by_day.csv). Now "up to a minute a day". |
| 25 | `pinatubo_archive.tex:432` | caption: lags beyond +/-10 min not shown | 10 min | - || **code + fix**: ylim(-10,10) in step 69; no reliable station-day lies beyond 10 min (0 of 431). Caption now says the hidden lags are all r < 0.5. |
| 26 | `pinatubo_archive.tex:472` | FloVoPy more than 250 tests | >250 | 308 test functions defined (not run) || **fixed earlier**: now "more than 300 tests" (318 passed). |
| 27 | `pinatubo_archive.tex:478` | steps on 7 and 8-9 June | dates | - || **checked**: PIE daily median frequency index 0.41 (6 Jun), -0.25 (7 Jun), 0.25 (8 Jun, 32 windows), -1.00 (9 Jun), same filter as make_figures. Text stands. |
| 28 | `pinatubo_archive.tex:490` | more than 400 DLP events, only 18 digital | 400; 18 | - || **cite**: White 1996, cited. |
| 29 | `pinatubo_archive.tex:493` | b-run 107 origins and GOLD 10 at 49-694 km | 107; 10; 49-694 | 107; 10; 49.0-698.6 km (summit 15.13N 120.35E) || **fix**: b-run 107 and GOLD 10 origins beyond 49 km (the farthest HYPO71 location, as in step 72); b-run reaches 696 km, and the maximum depends on the summit coordinate. Now "more than 49 km (up to about 700 km)", paper and README. |
| 30 | `DATASET_README.md:183` | >400 DLP, 18 digital | 400/18 | - || **cite**: added "(White et al., 1996)". |
| 31 | `DATASET_README.md:278` | 83 conversion tests and 262 FloVoPy tests passed | 83; 262 | not in outputs (28 test functions in 10_conversion/tests; 308 in flovopy; step 71 ran 6 tests) || **fixed earlier**: 200 tests (6 skip without LEGACY) and FloVoPy 318. |
