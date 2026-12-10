# Numbers in the paper and README with no output behind them (31)

From `AUDIT_2026-12-08_numbers.csv`, rows with status `not traceable`. Line numbers are as of 8 December 2026; search for the claim text, since lines have moved.

For each, decide one of:

- **output**: add a step that computes it, so it goes into the generated number file;
- **cite**: it is a historical or instrument fact; give the source (for example Lockhart 1996, McChesney 1999, the BOB manual);
- **soften**: reword without the number;
- **fix**: the closest output disagrees; change the text.

| # | Location | Claim | Value in paper | Closest output found by the audit | Decision |
|---|---|---|---|---|---|
| 1 | `pinatubo_archive.tex:54` | EarthScope Assembled Dataset 25-028 | 25-028 | - |  |
| 2 | `pinatubo_archive.tex:60` | stations 1 to 19 km from the summit | 1-19 km | 1.7-18.0 km (pre-eruption, summit 15.13N 120.35E as in make_figures); LIL 20.6 km |  |
| 3 | `pinatubo_archive.tex:70` | 100 mV p-p; 340 Hz spacing 680-3060 Hz; +/-125 Hz | various | - |  |
| 4 | `pinatubo_archive.tex:72` | 406-418 MHz; RF maps 14 May, 27 Jun, 8 Jul; 40 dB vs 72 dB | various | 72 dB = 12-bit (72.2 dB); RF maps in BOB/radio |  |
| 5 | `pinatubo_archive.tex:81` | CAB stopped ~07:00 UTC 15 June | 07:00 UTC 15 Jun | last pre-eruption waveform 14 Jun 04:05 UTC |  |
| 6 | `pinatubo_archive.tex:85` | 9-dB Yagi antennas | 9 dB | - |  |
| 7 | `pinatubo_archive.tex:95` | events up to about 120 s | ~120 s | record lengths median 71 s, IQR 51-76 s, max 244 s |  |
| 8 | `pinatubo_archive.tex:97` | Tandy 8 bits, ~50 sps, 10-min, three EVNT channels | various | - |  |
| 9 | `pinatubo_archive.tex:98` | SLEEPY every 10 minutes | 10 min | - |  |
| 10 | `pinatubo_archive.tex:101` | 2 Mb/s network; SQUAB 5-12 June, <12 hr behind | various | - |  |
| 11 | `pinatubo_archive.tex:105` | good to about 2 s per day | 2 s/day | - |  |
| 12 | `pinatubo_archive.tex:130` | passband 1-10 Hz | 1-10 Hz | - |  |
| 13 | `pinatubo_archive.tex:151` | 143 scanned drum records | 143 | - |  |
| 14 | `pinatubo_archive.tex:160` | MORIPRE.SUM = first 1,111 records of Pinatubo_all.sum | 1,111 | - |  |
| 15 | `pinatubo_archive.tex:163` | 143 images of PIE, UBO, CAB, 30 April-17 June | 143 | - |  |
| 16 | `pinatubo_archive.tex:198` | SSAM 8 hr behind RSAM until 13 Sep, r = 0.72-0.99 | 0.72-0.99 | - |  |
| 17 | `pinatubo_archive.tex:199` | mudflow matches RSAM at -8 hr until 12 Sep, 0 hr from 15 Sep; files from 15 Nov new format | dates | rules L_PHT to 13 Sep 09:00, L_GMT to 15 Nov |  |
| 18 | `pinatubo_archive.tex:200` | hourly CAB counts -8 hr until 13 Sep | 13 Sep | C_PHT to 13 Sep 09:00 |  |
| 19 | `pinatubo_archive.tex:201` | tilt: charging starts 07:00 label, peaks 11:00-14:00 | 07:00; 11-14 | stated in tilt_metadata.json notes; no computed output |  |
| 20 | `pinatubo_archive.tex:306` | 2,048-count digitizer offset | 2,048 | - |  |
| 21 | `pinatubo_archive.tex:317` | minute-60 / seconds>=60 cards rolled over (114 lines) | 114 | not reported by any output; crude fixed-column recount ~115 |  |
| 22 | `pinatubo_archive.tex:317` | analysts wrote later S as seconds >= 60 (506 cards) | 506 | not reported; crude recount ~518 lines with S seconds >= 60 |  |
| 23 | `pinatubo_archive.tex:391` | three faults repaired in ObsPy Nordic writer | 3 | - |  |
| 24 | `pinatubo_archive.tex:427` | lag grows ~1 minute a day | ~1 min/day | - |  |
| 25 | `pinatubo_archive.tex:432` | caption: lags beyond +/-10 min not shown | 10 min | - |  |
| 26 | `pinatubo_archive.tex:472` | FloVoPy more than 250 tests | >250 | 308 test functions defined (not run) |  |
| 27 | `pinatubo_archive.tex:478` | steps on 7 and 8-9 June | dates | - |  |
| 28 | `pinatubo_archive.tex:490` | more than 400 DLP events, only 18 digital | 400; 18 | - |  |
| 29 | `pinatubo_archive.tex:493` | b-run 107 origins and GOLD 10 at 49-694 km | 107; 10; 49-694 | 107; 10; 49.0-698.6 km (summit 15.13N 120.35E) |  |
| 30 | `DATASET_README.md:183` | >400 DLP, 18 digital | 400/18 | - |  |
| 31 | `DATASET_README.md:278` | 83 conversion tests and 262 FloVoPy tests passed | 83; 262 | not in outputs (28 test functions in 10_conversion/tests; 308 in flovopy; step 71 ran 6 tests) |  |
