# Validation analysis C: travel-time residuals (9 December 2026)

This is reviewer analysis C, listed in `AUDIT_2026-12-08.md` §2.

- **Code:** `10_conversion/76_travel_time_residuals.ipynb`. The travel-time function and pick selection are tested in `10_conversion/tests/test_audit_fixes.py`.
- **Outputs:** `$OUTPUT_ROOT/travel_time_residuals/`. These are `76_summary.json`, the tables `76_*.csv` and `76_travel_time_residuals.png`.
- **Inputs:** the 9 December run of steps 10–82.

All numbers below are copied from those outputs.

## Method

**Model:** PVO's HYPO71 model, from `hypo71_settings_199106.txt`.
- P velocities are 3.3, 5.0, 5.7, 6.7 and 8.0 km/s, with layer tops at 0, 1, 4, 15 and 25 km.
- Vp/Vs is 1.78.
- Every station is at 0 m, as in the original solutions.

**Travel times:** first arrival, direct or head wave, in flat layers. These were tested against analytic cases and against Fermat's principle.

**Observations:** for each event, station and phase, the best-weighted pick, with components pooled.

**Links:** the step-50 links, recomputed with the same code.

**Residuals:**
- P: observed minus (origin time + travel time).
- S−P: observed minus predicted. The origin time cancels.

**Origins used:**
- the preferred origin of each linked group;
- separately, every origin of every source in the group.

## Results

**Linked picks fit their hypocentres:**
- **P residuals:** 32,649 readings with weights 0–3. Median −0.11 s, median absolute deviation 0.12 s; 98.2 % are within 1 s and 231 (0.7 %) are beyond 2 s.
- **S−P residuals:** 9,763. Median −0.07 s; 93.4 % are within 1 s.
- **By event:**
  - Of the 6,540 pick-linked events, 6,497 have a median |P residual| within 1 s, and 20 beyond 3 s.
  - Picks are almost never attached to the wrong hypocentre or the wrong station.

**Vp/Vs:** the median of (S−P)/(P − origin) gives Vp/Vs = 1.77 from 9,222 pairs, against the 1.78 the model assumes. This is independent of the model.

**Station terms follow elevation:**
- Station medians run from −0.29 s (DON, 100 m) to +0.03 s (GRN, 1,560 m).
- The correlation with elevation is r = 0.93, at 0.22 s per km.
- This is the signature of stations above the model's datum, and confirms the station identities and coordinates.

**Sources differ only in their origin-time convention:**
- Residuals for each source's own origins have medians of:
  - `PINAALL.DAT`: −0.10 s
  - `b-run.sum`: −0.15 s
  - `GOLD.SUM`: −0.07 s
  - `Pinatubo_all.sum`: +0.35 s
  - Jones et al. (2001): +0.55 s
- All have a similar spread, with 97–99 % within 1 s.
- The offsets match step 47's origin-time differences: `PINAALL.DAT` is 0.39 s later than `Pinatubo_all.sum`, and `b-run.sum` 0.35 s later.
- The second peak in the P histogram at +0.4–0.6 s comes from groups whose preferred origin is from one of those two sources.

**Window links confirm step 75's estimate:**
- 60 window-linked events also have picks.
- 47 of them fit their hypocentre within 1 s, 5 are off by 1–3 s and 8 by more than 3 s.
- So 13–22 % don't fit, which matches step 75's estimate that 15–20 % of window links are chance.

**Pick weights:**
- Weights 0–3 behave alike (94–99 % within 1 s).
- Weight 4 is looser: 635 readings, 66 % within 1 s.
- The 143 weight-5 "P" readings are not first arrivals: their median residual is +13 s. HYPO71 gave them no weight, and the S-files carry them as weight 4.

**No timing problem shows up by week:** the weekly median P residual varies only with the mix of sources (`76_weekly_P.csv`).

## Not shown by this analysis

- **That the locations are right.** It shows only that each solution fits its own data in its model. The sources share picks, and HYPO71 fitted these same arrivals.
- **The absolute time.** P residuals are relative to origin times that come from the same clock.

## Correction to an earlier draft

A prototype gave an infinite travel time for sources within metres of a layer boundary. That produced 328 false outliers, including an apparent cluster at PIE on 6–13 May. The notebook fixes this case, and a test covers it.
