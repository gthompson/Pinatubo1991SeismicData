# Validation analysis D: channels around and after the documented failures (9 December 2026)

This is reviewer analysis D, listed in `AUDIT_2026-12-08.md` §2. It also settles audit blocker 1.4, the paper's claim that "No waveforms, picks or hypocentres survive from 11 to 29 June".

- **Code:** `10_conversion/77_channels_after_failure.ipynb`. Its helpers are tested in `10_conversion/tests/test_audit_fixes.py`.
- **Outputs:** `$OUTPUT_ROOT/channels_after_failure/`. These are `77_summary.json`, `77_trace_metrics.csv`, `77_channel_period_summary.csv`, `77_daily_states.csv`, `77_files_10_to_12_june.csv`, `77_cab_sta_lta.csv` and `77_channel_states.png`.
- **Inputs:** the 9 December run of steps 10–82. The waveform data are the MiniSEED files themselves, not the analysis-stage metrics, which predate that run.

## Method

Every trace in the 1,864 waveform files from 1 to 25 June was measured: 12,245 traces in all.

**Metrics:**
- **Railed:** the fraction of samples at the 12-bit digitizer limits (|count| ≥ 2040) or repeating the previous sample.
- **Spectrum:** the fraction of power at 1–10 Hz, and the spectral centroid.
- **Coherence:** the 1–10 Hz envelope in 1-s windows, correlated with the median envelope of the other stations in the same file, using only seconds where neither is railed.

**State of each trace:**
- `railed`: more than half its samples are railed or repeated;
- `hf_noise`: under 20 % of its power is at 1–10 Hz and its centroid is above 20 Hz;
- `seismic_band`: anything else.

**A trap avoided:** a first version correlated raw envelopes. The flat stretches of railed traces then made every channel look coherent. Railed seconds are now excluded.

## What the channels record

| Channel | 1 Jun – 11 Jun 14:00 | 11 Jun 14:00 – 14 Jun | 18–25 Jun |
|---|---|---|---|
| BUG, GRN, PIE | 97–100 % seismic, envelopes follow the network (≥ 91 %) | 100 % seismic, ≥ 98 % coherent | 86–100 % railed |
| BUR | 91 % seismic | railed (9 of 9) | railed (3 of 3) |
| PPO E, N, Z | 96–98 % seismic | 95–100 % railed | railed (all 66) |
| UBO | 99 % seismic | 71 % high-frequency noise (centroid 25 Hz), 29 % railed | 7 of 8 railed |
| CAB | noise or railed (centroid 34 Hz) | 99.6 % seismic, 95 % coherent | seismic band (32 of 32), no working channel to compare with |

**Traces after their station's documented end:** UBO after 14:00 UTC on 11 June, BUR and PPO after 16:00 UTC (the end of that local day), and BUG, GRN and PIE after 16:00 UTC on 15 June. These are the ends of the documentary epochs. There are 367:
- 321 are railed;
- 37 are high-frequency noise (UBO, 11–14 June);
- 8 are 31–49 % railed;
- only 1 is clean: GRN on 25 June, in a file that also holds the newly installed FNG.

**So these labels carry no seismic signal after the failures.** The discriminators had no carrier. The traces should not be used, although they correctly show that the channels were dead.

## The change on 11 June

- **Until 03:34 UTC on 11 June:** every file holds the eight pre-eruption channels, all live.
- **Then no files for 11.1 h.**
- **From 14:39 UTC:** the files hold BUG, CAB, GRN and PIE, all live.
- **Later:** BUR, PPO and UBO appear only in occasional files, railed. The acquisition was reconfigured during the gap.
- **This matches the station chronology (`network_history/chronology.md`, after Lockhart et al.):**
  - CAB had a battery outage in late May and early June, and was "back online" on 11 June. The data show CAB railed or noisy until it turns live at 14:39 UTC on 11 June.
  - UBO was lost at 22:00 local (14:00 UTC), and the Bunker Hill link the same day. The data have no live trace of BUR, PPO or UBO after 03:34 UTC.

  The agreement also supports the clock rule for these days.

## 14 to 25 June, and the corrected record

- **The last pre-gap file** is at 04:06 UTC on 14 June. BUG, CAB, GRN and PIE are all live in it.
- **No files on 15–17 June.**
- **32 files on 18–25 June,** under the pre-eruption station table:
  - every channel is railed except CAB;
  - CAB holds transients like those it recorded when working: median peak STA/LTA 6.7 against 7.0 on 12–14 June, both with 90 % of traces above 4, against 1.2 during its noisy spell;
  - with one live channel, the source and location of these events can't be checked.
- **The new network** appears from 25 June (FNG) and in full from 27 June.
- **Picks** end at 17:11 UTC on 11 June and resume on 27 June.
- **Hypocentres** continue to 01:09 UTC on 14 June and resume on 29 June.

## Consequences

1. **Paper:** the sentence about 11–29 June is replaced, and a validation subsection added (Sect. 8.4).
2. **StationXML and epochs (step 70, changed the same day):**
   - every `label_after_documented_end` epoch now says the channel was dead and its traces should not be used, instead of "signal source unverified";
   - BUG Z gets the same dead epoch from 15 June 16:00 UTC to its last June trace. Its `first_header` epoch now starts with the July data (2 July) instead of at the climax. CAB Z still continues across the climax, because it stays live;
   - the CAB epoch note records the battery outage: noise or railed until 14:39 UTC on 11 June;
   - test: `test_step70_dead_epochs_after_failure`.
3. **A possible per-trace flag in the waveform index:** `railed` or `hf_noise`. `77_trace_metrics.csv` already holds it for 1–25 June.
