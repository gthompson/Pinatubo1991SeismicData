# Mount Pinatubo 1991 seismic and volcano-monitoring archive: recovered, time-corrected waveforms, picks, hypocentres, station metadata and observatory products

- **Version:** 2.0, 15 December 2026, built with the Pinatubo1991SeismicData notebooks version 1.0.0 (https://doi.org/10.5281/zenodo.25245542) and FloVoPy v0.2.0 (https://doi.org/10.5281/zenodo.25073720).
- **DOI:** 10.7914/seq1-hh72 (FDSN network XB, 1991).
- **Supersedes:** EarthScope Assembled Dataset 25-028, PIN 1991 FAIR (network XB), which this release replaces.
- **Described in:** Thompson et al., *A recovered and time-corrected seismic and volcano-monitoring archive of the 1991 eruption of Mount Pinatubo, Philippines* (Earth System Science Data, in preparation). The 1991 monitoring system and its clocks are described in Thompson et al., *The 1991 Mount Pinatubo Seismic Monitoring System: Instruments, Clocks, and the Timing of Its Records* (Seismological Research Letters, in preparation).
- **Contact:** Glenn Thompson, School of Geosciences, University of South Florida.

---

## 1. What this is

From April to December 1991 a PHIVOLCS–USGS team ran a telemetered seismic network on Mount Pinatubo, Philippines, through the eruption of 15 June. Its records survived as:

- triggered PC-SUDS (DMX) waveform files;
- analysts' phase cards;
- five sets of hypocentres;
- the amplitude, tilt, rain and lahar products of the observatory's BOB data system.

Each acquisition computer kept its own clock, sometimes on Philippine time and sometimes on GMT. As recovered, the products disagreed by up to 15 hours.

This release converts all of them to standard formats on a single UTC time base, links waveforms, picks and hypocentres into one catalogue, and adds station metadata. It does **not** relocate earthquakes, recompute magnitudes, or digitize the helicorder records.

## 2. Contents at a glance

| Product | Format | Count | Time span (UTC) |
|---|---|---|---|
| Waveforms | MiniSEED, int32 counts, STEIM2, 4096-byte records, in a SEISAN WAV tree | 21,458 files, 152,899 traces, 1.2 GB | 30 Apr – 5 Dec 1991 |
| Phase picks | CSV index; arrivals in QuakeML, SEISAN and CSS3.0 | 58,068 merged picks, of which 56,655 are in the catalogue (section 7) | 30 Apr – 21 Aug 1991 |
| Hypocentres | CSV indexes; origins in QuakeML, SEISAN and CSS3.0 | 15,692 origins from five sources, grouped into 7,167 hypocentre groups | 1 May – 19 Aug 1991 |
| Linked catalogue | QuakeML, SEISAN REA (Nordic), CSS3.0 | 21,922 events | 30 Apr – 5 Dec 1991 |
| Station metadata | StationXML (three versions) and CSV | 13 stations, 34 channel epochs | April – December 1991 |
| BOB products | CSV with JSON metadata | RSAM, EVNT, SSAM, tilt, rain, mudflow, COSPEC, counts, radio maps | 29 Apr 1991 – 21 Mar 1992 |
| Clock rules | CSV | 29 rules | — |

## 3. Quick start

Python with ObsPy and pandas; paths are relative to the top of the release.

```python
import pandas as pd
from obspy import read, read_events, read_inventory

# One waveform file (int32 counts, UTC)
st = read("SEISAN/WAV/PNTBO/1991/06/1991-06-01-0013-35M.PNTBO_008")

# Station metadata: the recommended default (section 8)
inv = read_inventory("metadata/network_history/pinatubo_nominal_count_models_selection_safe.xml")
st.remove_response(inventory=inv, output="VEL")   # epochs before about 16 June only

# Located earthquakes: hypocentre groups and their preferred origins
groups = pd.read_csv("indexes/43_hypo71_event_index.csv", parse_dates=["preferred_origin_time"])
june = groups[groups.preferred_origin_time.between("1991-06-01", "1991-06-15")]

# The full catalogue (QuakeML, 21,922 events; slow to read)
cat = read_events("metadata/50_pin_catalog.xml")

# RSAM, 10-minute values on UTC; keep usable values whose time correction is resolved
rsam = pd.read_csv("BOB/rsam/rsam_records.csv", parse_dates=["recorded_time"], low_memory=False)
pie = rsam[(rsam.series == "PIEZ") & (rsam.clock_status == "resolved") & rsam.qc_use_for_coverage]
```

## 4. Directory layout

```
README.md                      this file
MANIFEST.sha256                SHA-256 checksum of every other file
clock_regimes.csv              the clock rules (section 5)
SEISAN/
  WAV/PNTBO/1991/MM/           waveform files, one per trigger
  WAV/PNTBO/PNTBO.*            CSS3.0 waveform index: wfdisc, site, sitechan,
                               instrument, sensor, snetsta, schanloc;
                               PNTBO is its Datascope descriptor
  REA/PNTBO/1991/MM/           Nordic S-files, one per catalogue event
  REA/PNTBO/PNTBO.*            CSS3.0 catalogue: event, origin, arrival,
                               assoc, netmag, remark; PNTBO is its
                               Datascope descriptor
  REA/PNTBO/PNTBO_README.txt   notes on the CSS3.0 catalogue
  REA/PNTBO/PNTBO_membership.json event membership of unlocated events
metadata/
  50_pin_catalog.xml           QuakeML, all 21,922 events
  50_pin_catalog_waveform.xml  QuakeML, the 21,458 events with a waveform
  50_pin_catalog_exports/      event manifest (CSV, JSON)
  10_trace_id_mapping.csv      legacy channel name -> SEED identifier
  10_trace_id_provenance.csv   how each mapping was decided
  network_history/             StationXML, station and epoch tables,
                               evidence and validation (section 8)
indexes/                       CSV indexes of files, picks, events, hypocentres
BOB/                           observatory monitoring products (section 9)
clock_anchor_check/            distant earthquakes used to check absolute time
```

Python pickles (`*.pkl`) produced by the pipeline are working copies of the QuakeML catalogues and are not part of the release.

## 5. Time

**Times in this release are UTC, with one exception:** BOB rows whose clock could not be established keep their recorded label, marked `clock_status = unverified` (1,395 rain and 2,274 mudflow records after 15 November). Every table that holds a time also holds:

- the raw time as recorded;
- the name of the clock rule applied;
- the offset in seconds;
- the rule's nominal absolute uncertainty and a confidence level (`high`, `medium` or `low`);
- `clock_status`: `resolved` if a rule was applied, `unverified` if the label was kept.

Filter on these columns to separate well-supported corrections from inferred or unverified ones.

The rules are in `clock_regimes.csv`. Raw time plus `utc_offset_h` gives UTC. Its columns are:

| Column | Meaning |
|---|---|
| `stream` | the product the rule applies to (waveform, picks, a hypocentre source, a BOB stream) |
| `regime` | rule name, as written in every index |
| `clock` | the clock that stamped the stream (below) |
| `start`, `end` | the rule's interval on that stream's own raw clock |
| `seq_min`, `seq_max` | sequence bounds used where raw times repeat after a clock was set back |
| `marker` | for waveforms, the MDETECT `localtime` header value the rule requires |
| `utc_offset_h` | hours to add to raw time |
| `uncertainty_s` | nominal absolute-time uncertainty |
| `confidence`, `evidence` | how well the rule is supported, and the evidence |

The comment lines at the top of the file explain each clock: H (DMX header), W (the seismic PC), R (RSAM/EVNT labels), L (lahar), C (hourly counts) and T (tilt).

**Uncertainty.** Offsets of whole hours are corrected; clock drift is not. The uncertainties below are empirical estimates from the available evidence, not guaranteed bounds.

- Waveforms and picks after WILLIE's clock was reset on 26 May: about 25 s. This rests on MDETECT's timekeeping ("good to about 2 seconds per day") and on arrivals of distant earthquakes, which show offsets of +4.5 to +12 s at four anchors and −22 s at a fifth whose identification is doubtful; that evidence, with the recheck, is in `clock_anchor_check/`.
- Before 26 May: about 60 s.
- RSAM labels: 300 s, because the samples are 10-minute averages.
- RSAM from 2 to 9 May: 3 h, because that rule is unexplained.
- Rain and mudflow after 15 November: unverified.

Relative timing within a waveform file is unaffected. The 16 channels were sampled in sequence, about 0.62 ms apart (at most 9.3 ms, less than one sample), and this offset is not corrected.

## 6. Waveforms

- **Files.** `SEISAN/WAV/PNTBO/1991/MM/`, one MiniSEED file per triggered DMX file, named in SEISAN style by its UTC start time (for example `1991-06-01-0013-35M.PNTBO_008`).
- **Identifiers.** SEED codes in network `XB`, for example `XB.PPO..EHZ`. Low-gain channels use band/instrument code `EL`, for example `XB.PI2..ELZ`. `metadata/10_trace_id_mapping.csv` maps every legacy name to its SEED code.
- **Samples.** 32-bit integer digitizer counts. The 2,048-count digitizer offset has been subtracted; nothing else has been done to the samples. The IRIG time-code trace is removed.
- **Sample rate.** The header rate, 3125/31 Hz (100.80645 Hz), is kept. Do not round it to 100 Hz: that stretches every record by 0.8%.
- **Damaged files.** Thirty-four damaged DMX files keep their complete traces up to the first defect; `partial_recovery` and `recovery_details` in the waveform index say what was kept.
- **Dropped traces.** 16,585 flat, 514 IRIG and 25 empty traces are not written. Those of converted files (17,087) are listed in the waveform index (`dropped_trace_ids`); the 37 in the 5 empty files are counted in the file log.
- **Accounting.** Of 21,475 DMX files, 21,458 were converted, 12 failed and 5 were empty (`indexes/10_file_log.csv`).

**Reading them.** Any MiniSEED reader works, for example `obspy.read(path)`. SEISAN reads the tree directly. The CSS3.0 `wfdisc` in `SEISAN/WAV/PNTBO/` indexes every trace with byte offsets, for Antelope or any CSS3.0 reader.

## 7. Picks, hypocentres and the catalogue

### Hypocentre sources

| Source file | Program | Origins | Notes |
|---|---|---|---|
| `Pinatubo_all.sum` | HYPO71 | 4,632 | operational solutions from the crisis |
| `PINAALL.DAT` | HYPO71 | 3,601 | overlaps `Pinatubo_all.sum` with slightly different solutions |
| `GOLD.SUM` | HYPOELLIPSE | 1,301 | 18 May – 14 June; processed July 1992 – April 1993; authors and velocity model unknown |
| `b-run.sum` | HYPOELLIPSE | 6,005 | includes 107 origins more than 49 km (up to about 700 km) from the volcano (see section 11) |
| `PinatuboRelocs.rtf` | Jones et al. (2001) | 153 | relocations provided by C. Thurber |

None of these is the set of repicked, relocated hypocentres published in *Fire and Mud* (Harlow et al., 1996; Mori et al., 1996). Whether `GOLD.SUM` or `b-run.sum` corresponds to them is unknown.

### Grouping and preferred origins

- **Groups.** Origins within 5 s and 15 km are grouped into 7,167 hypocentre groups. A group is meant to be one earthquake, but that is not independently established: two nearby earthquakes can share a group, and one earthquake's origins can fall into two.
- **Preferred origin.** Each group has one, chosen by a stated curation policy. HYPOELLIPSE grades each of its solutions A to D by the size of its error ellipsoid; 1,851 of the 6,005 solutions in `b-run.sum` are graded D. The policy ranks Jones et al. (2001) first, then `b-run.sum` and `GOLD.SUM` solutions graded A or B, then `Pinatubo_all.sum` and `PINAALL.DAT`, then `b-run.sum` and `GOLD.SUM` solutions graded C or D. The result: `b-run.sum` 4,547 groups, `GOLD.SUM` 672, Jones et al. (2001) 153, HYPO71 summaries 1,795. In `43_hypo71_origin_index.csv` each HYPOELLIPSE origin keeps its grade (`quality`), number of readings (`nass`), azimuthal gap (`gap`), RMS (`rms`) and largest error semi-axis (`max_error_km`); `43_hypo71_event_index.csv` records each group's `preferred_origin_quality`. Every origin is kept, so a user can choose another.
- **Missing magnitudes.** A magnitude of 0.00 in the sources means none was computed. It is stored as missing, and the reported value is kept in `reported_magnitude`.

### Linked catalogue

Waveforms (W), picks (P) and hypocentres (H) are linked into 21,922 events. `event_class` records which survive, for example `W_P_H`, `W_ONLY` or `H_ONLY`.

Each event carries all of the following:

- every origin and magnitude from every source;
- all of its picks and, when it has a hypocentre, an arrival for each pick on the preferred origin (event membership, not use in that location; see below);
- origin-time errors from the clock rules;
- comments giving the rule, raw time and source line.

The catalogue is provided in three forms:

| Form | Location | Notes |
|---|---|---|
| QuakeML | `metadata/50_pin_catalog.xml` | the authoritative form; `50_pin_catalog_waveform.xml` is the subset of 21,458 events with a waveform |
| SEISAN | `SEISAN/REA/PNTBO/` | one Nordic S-file per event |
| CSS3.0 | `SEISAN/REA/PNTBO/PNTBO.*` | see `PNTBO_README.txt`. Unlocated events have `prefor = -1`; no origins are invented for them. `assoc` rows mark candidate membership (`timedef = n`), not location use |

**Picks.** The phase files give 58,068 merged picks after 593 duplicates are removed (247 monthly picks that repeat a single-event pick, and 346 repeated within one source) (`22_suppressed_picks.csv`). Linking them to events removes a further 1,413 picks that repeat a station and phase already in the same event (`32_waveform_pick_event_map_suppressed_duplicates.csv`), leaving 56,655 picks in the catalogue (`32_waveform_pick_event_map.csv`).

**Arrivals.** In the QuakeML each pick of an event that has a hypocentre is linked to its preferred origin by an arrival, 49,398 in all; the CSS3.0 `assoc` table holds the same links. Picks were promoted to arrivals by linking to the event, not by a location. PVO located the events with HYPO71PC from the same analysts' phase cards, so most arrivals are probably the picks behind the preferred origin, but this cannot be shown pick by pick: the preferred origin may come from another source, and residuals, weights, distances and azimuths did not survive. They are left empty. Step 76 compares the pick times with travel times predicted from each linked hypocentre.

**Counting units differ.** Waveform files, pick groups, hypocentre groups and catalogue events are different units, and none is a count of earthquakes. Triggered recording missed much of the seismicity: of more than 400 deep long-period earthquakes seen on the analog records, 18 were recorded digitally (White et al., 1996).

### Indexes (`indexes/`)

Every index row carries source and line provenance, the raw time, the clock rule and the uncertainty.

| File | Rows | Content |
|---|---|---|
| `10_waveform_index.csv` | 21,458 | one row per waveform file: UTC and raw start, rule, stations, traces, dropped traces, recovery |
| `10_file_log.csv` | 21,475 | every DMX file and what happened to it |
| `22_merged_pick_index.csv` | 58,068 | merged picks from single-event and monthly phase files |
| `22_suppressed_picks.csv` | 593 | duplicate picks removed, with the reason |
| `32_waveform_pick_event_index.csv` | 21,690 | events linking waveforms and picks |
| `32_waveform_pick_event_map.csv` | 56,655 | each pick and the event it belongs to |
| `32_waveform_pick_event_map_suppressed_duplicates.csv` | 1,413 | picks repeating a station and phase within an event |
| `40_*_index.csv`, `41_summary_file_index.csv` | — | each hypocentre source, as parsed |
| `40_*_rejected_lines.csv`, `*_unparsed_lines.txt` | — | every line not indexed, with the reason |
| `40_*_index_clock_unresolved.csv` | 3 | origins in the repeated hours of 26 May that match two clock rules, left without a UTC time |
| `43_hypo71_origin_index.csv` | 15,692 | all origins, with group membership |
| `43_hypo71_event_index.csv` | 7,167 | hypocentre groups and their preferred origins (all five sources, despite the name) |
| `51_daily_event_counts.csv` | 89 | daily counts by event class |

## 8. Station metadata (`metadata/network_history/`)

The metadata covers 13 stations, BUG, BUR, CAB, CRW, DON, FNG, GRN, LIL, PI2, PIE, PPO, QAD and UBO, in 34 channel epochs. Each epoch is reconstructed from field notes, manuals, *Fire and Mud*, and which stations appear in the waveform headers.

**Dead channels:** BUR, PPO and UBO continue in the waveform headers after 11 June 1991, and BUG, GRN and PIE after 15 June, until 21–25 June. Their epochs have basis `label_after_documented_end` and a note that the channel was dead. Almost all of these traces sit at the 12-bit digitizer limits or are high-frequency noise, so do not use them as seismic data. CAB's traces from 3 June to 14:39 UTC on 11 June are noise from a battery outage.

**Coordinates:** station positions are on WGS84. They were read from 1:50,000 maps on the Luzon 1911 datum, to about 25 m, and converted with EPSG:1161 (accuracy 17 m), which moves every station about 230 m to the southeast. `pinatubo_stations.csv` keeps the original values as `map_latitude` and `map_longitude`. **The hypocentres are still on the Luzon datum**, because the 1991 locations were computed from map coordinates. To compute distances between hypocentres and stations, use the map coordinates, or shift the hypocentres to WGS84 first. Elevations are heights read from the maps.

**CAB:** its position is the one in the field notes, confirmed by A. Lockhart, who installed the station. The 1991 HYPO71 station cards and Jones et al. (2001) place it 1.25 km away. `source_metadata/stations.json` is an input kept as it was, with that earlier position.

**BUR:** Lockhart's notes place it about 280 m east of the position used here, which is the one on the 1991 HYPO71 station cards. Which is right is not known. Its elevation is 235 m, from `PIN_STA_ALL.txt`; the 380 m printed by Jones et al. (2001) is 145 m above modern terrain at that point and is kept as an alternative. The elevations of BUG (600 m) and FNG (860 m) are also above modern terrain, by 56 and 105 m, on steep ground, and are left as recorded; Ramos et al. (1999) give 580 m for BUG and also 860 m for FNG.

There are three StationXML versions.

**Recommended default:** `pinatubo_nominal_count_models_selection_safe.xml`. It has the nominal response for the pre-eruption epochs, and the same coordinates and epochs as the others for the rest of the year. Use `pinatubo_provisional_selection_safe.xml` if you need only coordinates and channel epochs.

Each version also comes in a `_selection_safe` copy, whose epoch boundaries are encoded so that tools selecting by time never match two epochs at once (see `epoch_boundary_encoding.json`).

| File | Response |
|---|---|
| `pinatubo_provisional.xml` | none: coordinates, channels and epochs only |
| `pinatubo_nominal_voltage_models.xml` | sensor and attenuator only, to volts |
| `pinatubo_nominal_count_models.xml` | **nominal** full response to counts, for the pre-eruption epochs (to about 16 June) |

The nominal response to counts is A. Lockhart's model of the standard 1991 system, built from standard component values, not from measurements of the units deployed (the stations were not calibrated individually):

- sensor: L-4 with 100 V/(m/s) and damping 0.80 at the VCO input after the matching resistors; L-22D at PPO with 50 V/(m/s) and damping 0.8;
- VCO amplifier, 300 x 162 (93.7 dB) less the field attenuator setting, with 2 high-pass poles at 0.1 Hz and 2 low-pass poles at 44 Hz;
- VCO (115 Hz per 4.05 V) and discriminator (2.0 V per 125 Hz, 4 low-pass poles at 20 Hz);
- DT2821 digitizer at 819.2 counts/V.

The filters are Butterworth, which Lockhart now believes they were. His original calculation used simple RC sections; in that form the model reproduces his tabulated response to within 5% from 0.1 to 20 Hz. Butterworth filters pass 14% more signal at 5 Hz and 1.6 times more at 10 Hz. The model's electronic gain is 16–18% above the one measured with his calibration signal at PIE on 3 June 1991 (`response_pie_injection_check.json`). The relative P amplitudes of three distant earthquakes in May agree between stations to within about a factor of two. `10_conversion/response_model.json` in the code repository and `response_completeness.json` list every value and its source.

In the CSS3.0 waveform index the calibration is held in the `instrument` and `sensor` relations, and the `wfdisc` `calib` values are copies. Better metadata can therefore replace the calibration without re-indexing the waveforms.

Other files in this folder:

| File or folder | Content |
|---|---|
| `pinatubo_stations.csv`, `pinatubo_channel_epochs.csv`, `pinatubo_deployment_history.csv` | the same metadata as tables |
| `alternative_coordinates.csv` | other published coordinates for each station, on the Luzon 1911 map datum |
| `sensor_conflict_register.csv` | conflicting sensor reports |
| `telemetry_edges.csv`, `pvo_operations_edges.csv` | radio links and observatory data flow, with diagrams |
| `chronology.md`, `timing_issues.md`, `timing_evidence.csv` | the dated evidence behind the epochs and clocks |
| `source_metadata/` | the evidence files used to build the metadata |
| `validation/`, `stationxml_audit.json`, `validation_summary.json` | checks: schema validity, no overlapping epochs, every trace inside an epoch |

## 9. BOB products (`BOB/`)

The observatory's low-rate products, converted from the BOB archive recovered by T. Murray:

| Folder | Content |
|---|---|
| `rsam/` | Real-time Seismic Amplitude Measurement |
| `rsam_events/` | EVNT event counts |
| `ssam/`, `ssam_data/` | Seismic Spectral Amplitude Measurement |
| `tilt/` | tilt |
| `rain/` | rain gauges |
| `mudflow/` | lahar (mudflow) sensors |
| `cospec/` | COSPEC SO₂ |
| `counts/` | hourly counts |
| `radio/` | radio-frequency maps |
| `overview/` | coverage summary and the RSAM–SSAM lag check |
| `archive_preparation/` | the inventory of source files |

Each stream folder contains:

| File | Content |
|---|---|
| `*_records.csv` | the data, on UTC, with raw label time, clock rule and quality flags |
| `*_metadata.json` | units, sources and clock rules |
| `coverage.csv`, `daily_coverage.csv` | what is present |
| `duplicate_records.csv`, `date_review.csv`, `field_quality.csv`, `*_errors.csv` | what was removed or flagged, and why |
| `*.png` | availability and per-series plots |

Values are as recorded by the BOB system. Amplitudes are in the system's units, not ground motion.

**Use `qc_use_for_coverage` to select usable rows.** It excludes missing values, auxiliary test channels, dates outside the expected period and, for RSAM and EVNT, values recorded before the station existed. The RSAM and EVNT files hold values from 19 April 1991, before most stations were installed, and some of these channels are identical to one another. A value is flagged `qc_before_installation` when its 10-minute window ends before the station's installation by more than the clock uncertainty. The installation is the documented date, or the station's first waveform if that is earlier. This flags 4,917 RSAM and 2,612 EVNT values, all before 14 May; they stay in the records. Stations installed after the eruption (CRW, DON, FNG, PI2, QAD) have no documented installation date and are not checked.

## 10. Validation

- **Time.** 97.3% of the 8,233 HYPO71 origins fall inside a waveform record on the corrected times, against 12.9% on the recorded clocks, and above 89% in every week. The lag of best correlation between RSAM event counts (EVNT) and the waveform trigger rate is zero in all 18 of the 32 weekly windows where the correlation constrains it; in the other 14, including one in October and most after 7 November, the correlation is too weak to constrain the lag. There the RSAM rule rests mainly on the RSAM–SSAM comparison, which agrees within −1 to +4 minutes on the 36 reliable station-days from 14 November. RSAM at PIEZ rises in the 10-minute sample containing 00:51 UTC on 12 June, the first large explosive eruption.
- **Completeness.** Every DMX file, dropped trace, pick and hypocentre line is accounted for. Every `wfdisc` row was verified by reading back the bytes it points to. The integer waveforms were checked sample by sample against the floating-point files they replaced.
- **StationXML.** Schema-valid, with no overlapping epochs, and every archived trace inside an epoch of its channel. An epoch records when a channel is known or inferred to have existed; it does not establish that the channel worked throughout.
- **Tests.** On 15 December 2026, at release 1.0.0 on the machine that built the archive, the conversion code passed 121 tests (including those that rebuild the network history from LEGACY), the analysis code 52, and the 9 configuration checks all passed. FloVoPy v0.2.0 passed 318, with 2 skipped for want of the EarthScope SDK and a sample MVO S-file.

## 11. Known limitations

- **Sampling.** Triggered recording does not sample all seismicity; do not use counts from this archive as occurrence rates.
- **Absolute time.** See section 5. Compare with external catalogues only within the stated uncertainty.
- **Amplitudes.** Waveforms are in counts. The nominal response covers only the pre-eruption epochs and is nominal (section 8).
- **Magnitudes.** Magnitudes from different sources are on different scales. Relative to `b-run.sum`, magnitudes are a median 0.79 lower in the HYPO71 summaries (2,044 origin pairs), 0.60 lower in `GOLD.SUM` (810) and 0.90 lower in Jones et al. (2001) (75). These statistics are over origin pairs, not earthquakes, so groups with repeated origins weigh more. The offsets have small scatter (standard deviations 0.10–0.23), but whether they vary with magnitude has not been tested, so check any correction over the magnitude range you use before mixing sources.
- **Distant origins.** `b-run.sum` places 107 origins, and `GOLD.SUM` 10, more than 49 km (up to about 700 km) from the volcano. None matches a global-catalogue event; they may be regional earthquakes, mislocated local events, or artefacts. Select by distance for volcano studies.
- **Locations.** No hypocentres are recomputed, and they are on the Luzon 1911 datum, about 230 m from WGS84 (section 8). The preferred origin is a curation choice.
- **Helicorders.** The scanned helicorder records are a separate USGS data release (Power, 2025, doi:10.5066/P13DUU3H) and keep their own clock.

## 12. Changes from EarthScope 25-028

Assembled Dataset 25-028 holds the records much as they were recovered, on the clocks that stamped them. This release adds:

- all products on UTC, using reconstructed clock rules;
- waveforms as int32 STEIM2 counts at the true sample rate, with SEED identifiers;
- phase picks re-parsed with fixed-column decoding, correcting several silent errors in earlier parsers;
- all five hypocentre sources indexed, grouped, and given preferred origins;
- a linked catalogue in QuakeML, SEISAN and CSS3.0;
- StationXML with reconstructed epochs and a nominal response, and a CSS3.0 waveform index with calibration;
- BOB products as UTC tables.

## 13. Code and provenance

- **Code.** The conversion notebooks are at https://github.com/gthompson/Pinatubo1991SeismicData and the FloVoPy library at https://github.com/gthompson/flovopy. FloVoPy v0.2.0, the version used for this release, is archived at https://doi.org/10.5281/zenodo.25073720. The notebooks, version 1.0.0, are archived at https://doi.org/10.5281/zenodo.25245542.
- **Provenance.** Each product records its inputs, configuration and code hashes, for example `step70_provenance.json` and the `export_status.json` files.

## 14. Citation and licence

Please cite this dataset (doi:10.7914/seq1-hh72) and the data paper.

The original data were collected under the authority of PHIVOLCS, whose ownership and contribution to the monitoring effort are gratefully acknowledged.

Licence: Creative Commons Attribution 4.0 International (CC BY 4.0), https://creativecommons.org/licenses/by/4.0/. The code is under the MIT licence.

## 15. Acknowledgements

PHIVOLCS and USGS VDAP staff installed, operated and interpreted the 1991 network. T. Murray recovered the BOB archive. C. Thurber provided the Jones et al. (2001) relocations, computed by J. Jones.
