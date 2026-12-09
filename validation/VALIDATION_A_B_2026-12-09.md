# Validation analyses A and B — 9 December 2026

These are reviewer analyses A (grouping sensitivity) and B (association negative control), listed in `AUDIT_2026-12-08.md` §2.

- **Code:** `10_conversion/75_grouping_and_linking_checks.ipynb`. Its helpers are tested in `10_conversion/tests/test_audit_fixes.py`.
- **Outputs:** `$OUTPUT_ROOT/grouping_linking_checks/`. These are `75_summary.json`, the tables `75A_*.csv` and `75B_*.csv`, and `75_grouping_linking_checks.png`.
- **Inputs:** the run of steps 10–82 on 9 December 2026, which includes the audit fixes in `32084ae`.

Every number below is copied from those outputs. None is estimated. If the inputs change, rerun step 75 and update these numbers from `75_summary.json`.

## A. Sensitivity of origin grouping (step 43)

Step 43's own `run()` was repeated for time tolerances of 3, 5 and 10 s and distance tolerances of 5, 10, 15, 20 and 30 km. Each result is compared with the production grouping (5 s, 15 km: 7,167 groups, 13,554 grouped origin pairs). The comparison is by origin ID.

| | 5 km | 10 km | 15 km | 20 km | 30 km |
|---|---|---|---|---|---|
| **3 s**: groups | 7,340 | 7,198 | 7,170 | 7,162 | 7,162 |
| pairs lost / added (%) | 2.25 / 0.01 | 0.43 / 0.01 | 0.10 / 0 | 0.12 / 0.11 | 0.12 / 0.11 |
| **5 s**: groups | 7,338 | 7,196 | **7,167** | 7,153 | 7,144 |
| pairs lost / added (%) | 2.15 / 0.01 | 0.33 / 0.01 | 0 / 0 | 0.01 / 0.18 | 0 / 0.29 |
| **10 s**: groups | 7,331 | 7,188 | 7,158 | 7,144 | 7,134 |
| pairs lost / added (%) | 2.15 / 0.17 | 0.33 / 0.24 | 0 / 0.23 | 0.02 / 0.42 | 0.01 / 0.53 |

**What the grid shows:**
- **Overall range:** the number of groups ranges from 7,134 to 7,340, which is −0.5 % to +2.4 %.
- **Distance tolerances of 10–30 km:** at most 0.57 % of grouped pairs change, in either direction.
- **The time tolerance hardly matters:** origins of the same earthquake from different sources agree to well under 3 s.
- **Tightening to 5 km:** this splits about 170 groups and loses 2.2 % of pairs. These are mostly one earthquake that different sources located a few km apart. That matches the source comparison, where median epicentre differences are 0.5–0.8 km but the tails are long.
- **Allowing only one origin per source** (5 s / 15 km): this splits 199 groups, giving 7,374 groups and losing 4.2 % of pairs, because repeated solutions within a file are separated.

**Possible text for the paper:**
> Repeating the grouping with tolerances of 3–10 s and 5–30 km gives 7,134–7,340 groups. Between 10 and 30 km at most 0.6 % of grouped origin pairs change; at 5 km, 2.2 % of pairs separate, mostly solutions of one earthquake located a few kilometres apart by different sources.

### Repeated origins from one source within a group

| Source | Pairs | Identical | Groups | Median Δt, Δepicentre, Δdepth of the others |
|---|---|---|---|---|
| `b-run.sum` | 212 | 165 | 193 | 0.13 s, 1.6 km, 1.3 km |
| `Pinatubo_all.sum` | 27 | 4 | 27 | 0.26 s, 0.9 km, 1.3 km |
| `PINAALL.DAT` | 16 | 3 | 16 | 0.25 s, 0.6 km, 1.4 km |
| `GOLD.SUM` | 1 | 0 | 1 | 3.7 s, 0.9 km, 0.1 km |

**`b-run.sum`:**
- **47 non-identical pairs.** The handover counted 36 before the UTC rerun; this list supersedes it.
- **Where they sit:** half are on adjacent or nearby lines (median line gap 4), as re-solutions of one earthquake would be.
- **Largest differences:**
  - 2.5 s, 14.6 km and 11.4 km in depth (group 4758);
  - 2.0 s, 10.7 km and 10.6 km in depth (group 5486);
  - 1.6 s, 4.1 km and 12.65 km in depth (group 6225).

  These may be two earthquakes close in time, or poorly constrained re-solutions. The summary files can't tell the two apart. All pairs are in `75A_same_source_pairs.csv` for review.

## B. Chance rate of the time-based links

**The method:**
- **The control:** every origin, or every pick group, is shifted by ±17, ±30 or ±43 min, and the production linking code is run again.
- **Why these shifts:** no clock rule produces them, and they keep the true rate of events and records.
- **What it measures:** links made after a shift are chance links.

**Hypocentre to event (step 50; 7,167 hypocentre groups):**

| Shift | Linked | Through picks | By window |
|---|---|---|---|
| none | 6,935 (96.8 %) | 6,544 | 391 |
| ±17–43 min | 1,003–1,121 (14.0–15.6 %) | 91–135 | 909–1,030 |

- **Pick stage:**
  - Chance yields 91–135 links, at most about 2 % of the 6,544 real ones.
  - This is an upper estimate: in the real run, the true hypocentres take most candidate events first.
  - The real first-P delays (median 1.9 s, interquartile range 1.2–2.7 s) cluster where a local network puts them. Chance delays would spread evenly over 0–10 s.
- **Window stage, tested conditionally:**
  - **The test:** shift only the 623 hypocentres the pick stage leaves, and offer them only the records it leaves.
  - **The result:** 56–80 still link by chance, against 391 at the true times.
  - **So:** about 15–20 % of window links could be chance. They are the weaker class, and the catalogue labels each one (`hypocenter_link:window`).
- **Competing candidates:**
  - Only 4 pick-stage links and 9 window links were chosen from more than one candidate.
  - 6,571 hypocentres have exactly one pick-stage candidate, 592 have none and 4 have two.

**Pick groups to waveform records (steps 30–32):**
- At the true times, 97.2 % of the 8,174 pick groups have their median pick inside a waveform record.
- After a shift, only 12.2–13.3 % do.

**Possible text for the paper:**
> Shifting every origin by 17–43 min, amounts no clock rule produces, and relinking links 14–16 % of hypocentres instead of 96.8 %: 91–135 through picks (against 6,544) and, for the 623 hypocentres the pick stage leaves, 56–80 by window (against 391). Links through picks are therefore at most about 2 % chance; window links, flagged as such, may be 15–20 % chance. Pick groups fall inside a waveform record 97.2 % of the time, against 12–13 % after the same shifts.

## Not yet done
- **C:** done in step 76 (`VALIDATION_C_2026-12-09.md`). It confirms the window-link estimate: 8 of the 60 window-linked events with picks are off by more than 3 s.
- **D:** the quality of channels after their documented end.
- **Optional:** reviewing the large `b-run.sum` repeats by hand (`75A_same_source_pairs.csv`, sorted by `dx_km`).
