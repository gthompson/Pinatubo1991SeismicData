# Mount Pinatubo 1991 seismic archive: recovered, time-corrected waveforms, picks, hypocentres and station metadata

**Version:** 2.0 (draft README, 8 December 2026)
**DOI:** TODO, the updated release of EarthScope Assembled Dataset 25-028 (or a USGS data release)
**Supersedes:** EarthScope Assembled Dataset 25-028, PIN 1991 FAIR (network XB)
**Described in:** Thompson et al., *A recovered, time-corrected seismic archive of the 1991 eruption of Mount Pinatubo, Philippines* (Earth System Science Data, in preparation). The 1991 monitoring system and its clocks are described in Thompson et al., *The 1991 Mount Pinatubo Seismic Monitoring System: Instruments, Clocks, and the Timing of Its Records* (Seismological Research Letters, in preparation).
**Contact:** Glenn Thompson, School of Geosciences, University of South Florida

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
| Waveforms | MiniSEED, int32 counts, STEIM2, 4096-byte records, in a SEISAN WAV tree | 21,459 files, 152,933 traces, 1.2 GB | 30 Apr – 5 Dec 1991 |
| Phase picks | CSV index; arrivals in QuakeML, SEISAN and CSS3.0 | 58,068 merged picks (593 suppressed duplicates listed separately) | 30 Apr – 21 Aug 1991 |
| Hypocentres | CSV indexes; origins in QuakeML, SEISAN and CSS3.0 | 15,692 origins from five sources, grouped into 7,167 earthquakes | 1 May – 19 Aug 1991 |
| Linked catalogue | QuakeML, SEISAN REA (Nordic), CSS3.0 | 21,923 events | 30 Apr – 5 Dec 1991 |
| Station metadata | StationXML (three versions) and CSV | 13 stations, 33 channel epochs | April – December 1991 |
| BOB products | CSV with JSON metadata | RSAM, EVNT, SSAM, tilt, rain, mudflow, COSPEC, counts, radio maps | May – December 1991 |
| Clock rules | CSV | 27 rules | — |

## 3. Directory layout

```
README.md                      this file
clock_regimes.csv              the clock rules (section 4)
SEISAN/
  WAV/PNTBO/1991/MM/           waveform files, one per trigger
  WAV/PNTBO/PNTBO.*            CSS3.0 waveform index: wfdisc, site, sitechan,
                               instrument, sensor, snetsta, schanloc
  REA/PNTBO/1991/MM/           Nordic S-files, one per catalogue event
  REA/PNTBO.*                  CSS3.0 catalogue: event, origin, arrival,
                               assoc, netmag, remark
  REA/PNTBO_README.txt         notes on the CSS3.0 catalogue
  REA/PNTBO_membership.json    event membership of unlocated events
metadata/
  50_pin_catalog.xml           QuakeML, all 21,923 events
  50_pin_catalog_waveform.xml  QuakeML, the 21,459 events with a waveform
  50_pin_catalog_exports/      event manifest (CSV, JSON)
  10_trace_id_mapping.csv      legacy channel name -> SEED identifier
  10_trace_id_provenance.csv   how each mapping was decided
  network_history/             StationXML, station and epoch tables,
                               evidence and validation (section 7)
indexes/                       CSV indexes of files, picks, events, hypocentres
BOB/                           observatory monitoring products (section 8)
```

Python pickles (`*.pkl`) produced by the pipeline are working copies of the QuakeML catalogues and are not part of the release.

## 4. Time

**All times in this release are UTC.** Every table that holds a corrected time also holds:

- the raw time as recorded;
- the name of the clock rule applied;
- the offset in seconds;
- the rule's nominal absolute uncertainty and a confidence level.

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

**Uncertainty.** Offsets of whole hours are corrected; clock drift is not.

- Waveforms and picks after WILLIE's clock was reset on 26 May: about 25 s. Arrivals of distant earthquakes show offsets of −23 to +12 s on different days.
- Before 26 May: about 60 s.
- RSAM labels: 300 s, because the samples are 10-minute averages.
- RSAM from 2 to 9 May: 3 h, because that rule is unexplained.
- Rain and mudflow after 15 November: unverified.

Relative timing within a waveform file is unaffected. The 16 channels were sampled in sequence, about 0.62 ms apart, and this offset is not corrected.

## 5. Waveforms

- **Files.** `SEISAN/WAV/PNTBO/1991/MM/`, one MiniSEED file per triggered DMX file, named in SEISAN style by its UTC start time (for example `1991-06-01-0013-35M.PNTBO_008`).
- **Identifiers.** SEED codes in network `XB`, for example `XB.PPO..EHZ`. Low-gain channels use band/instrument code `EL`, for example `XB.PI2..ELZ`. `metadata/10_trace_id_mapping.csv` maps every legacy name to its SEED code.
- **Samples.** 32-bit integer digitizer counts. The 2,048-count digitizer offset has been subtracted; nothing else has been done to the samples. The IRIG time-code trace is removed.
- **Sample rate.** The header rate, 3125/31 Hz (100.80645 Hz), is kept. Do not round it to 100 Hz: that stretches every record by 0.8%.
- **Damaged files.** Ten damaged DMX files keep their complete traces up to the first defect; `partial_recovery` and `recovery_details` in the waveform index say what was kept.
- **Dropped traces.** 16,586 flat, 514 IRIG and 25 empty traces are not written. Each is listed in the waveform index (`dropped_trace_ids`).
- **Accounting.** Of 21,475 DMX files, 21,459 were converted, 11 failed and 5 were empty (`indexes/10_file_log.csv`).

**Reading them.** Any MiniSEED reader works, for example `obspy.read(path)`. SEISAN reads the tree directly. The CSS3.0 `wfdisc` in `SEISAN/WAV/PNTBO/` indexes every trace with byte offsets, for Antelope or any CSS3.0 reader.

## 6. Picks, hypocentres and the catalogue

### Hypocentre sources

| Source file | Program | Origins | Notes |
|---|---|---|---|
| `Pinatubo_all.sum` | HYPO71 | 4,632 | operational solutions from the crisis |
| `PINAALL.DAT` | HYPO71 | 3,601 | overlaps `Pinatubo_all.sum` with slightly different solutions |
| `GOLD.SUM` | HYPOELLIPSE | 1,301 | 18 May – 14 June; processed July 1992 – April 1993; authors and velocity model unknown |
| `b-run.sum` | HYPOELLIPSE | 6,005 | includes 107 origins 49–694 km from the volcano (see section 10) |
| `PinatuboRelocs.rtf` | Jones et al. (2001) | 153 | relocations provided by C. Thurber |

None of these is the set of repicked, relocated hypocentres published in *Fire and Mud* (Harlow et al., 1996; Mori et al., 1996). Whether `GOLD.SUM` or `b-run.sum` corresponds to them is unknown.

### Grouping and preferred origins

- **Groups.** Origins within 5 s and 15 km are grouped into 7,167 earthquakes.
- **Preferred origin.** Each group has one, chosen by a stated curation policy: Jones et al. (2001), then `b-run.sum`, `GOLD.SUM`, `Pinatubo_all.sum` and `PINAALL.DAT`, later processing first. The policy is not a quality ranking. Every origin is kept, so a user can choose another.
- **Missing magnitudes.** A magnitude of 0.00 in the sources means none was computed. It is stored as missing, and the reported value is kept in `reported_magnitude`.

### Linked catalogue

Waveforms (W), picks (P) and hypocentres (H) are linked into 21,923 events. `event_class` records which survive, for example `W_P_H`, `W_ONLY` or `H_ONLY`.

Each event carries all of the following:

- every origin and magnitude from every source;
- all arrivals;
- origin-time errors from the clock rules;
- comments giving the rule, raw time and source line.

The catalogue is provided in three forms:

| Form | Location | Notes |
|---|---|---|
| QuakeML | `metadata/50_pin_catalog.xml` | the authoritative form; `50_pin_catalog_waveform.xml` is the subset of 21,459 events with a waveform |
| SEISAN | `SEISAN/REA/PNTBO/` | one Nordic S-file per event |
| CSS3.0 | `SEISAN/REA/PNTBO.*` | see `PNTBO_README.txt`. Unlocated events have `prefor = -1`; no origins are invented for them. `assoc` rows mark candidate membership (`timedef = n`), not location use |

**Counting units differ.** Waveform files, pick groups, hypocentre groups and catalogue events are different units, and none is a count of earthquakes. Triggered recording missed much of the seismicity: of more than 400 deep long-period earthquakes seen on the analog records, 18 were recorded digitally.

### Indexes (`indexes/`)

Every index row carries source and line provenance, the raw time, the clock rule and the uncertainty.

| File | Rows | Content |
|---|---|---|
| `10_waveform_index.csv` | 21,459 | one row per waveform file: UTC and raw start, rule, stations, traces, dropped traces, recovery |
| `10_file_log.csv` | 21,475 | every DMX file and what happened to it |
| `22_merged_pick_index.csv` | 58,068 | merged picks from single-event and monthly phase files |
| `22_suppressed_picks.csv` | 593 | duplicate picks removed, with the reason |
| `32_waveform_pick_event_index.csv` | 21,691 | events linking waveforms and picks |
| `40_*_index.csv`, `41_summary_file_index.csv` | — | each hypocentre source, as parsed |
| `40_*_rejected_lines.csv`, `*_unparsed_lines.txt` | — | every line not indexed, with the reason |
| `43_hypo71_origin_index.csv` | 15,692 | all origins, with group membership |
| `43_hypo71_event_index.csv` | 7,167 | hypocentre groups and their preferred origins |
| `51_daily_event_counts.csv` | 89 | daily counts by event class |

## 7. Station metadata (`metadata/network_history/`)

The metadata covers 13 stations, BUG, BUR, CAB, CRW, DON, FNG, GRN, LIL, PI2, PIE, PPO, QAD and UBO, in 33 channel epochs. Each epoch is reconstructed from field notes, manuals, *Fire and Mud*, and which stations appear in the waveform headers.

There are three StationXML versions. Each also comes in a `_selection_safe` copy, whose epoch boundaries are encoded so that tools selecting by time never match two epochs at once (see `epoch_boundary_encoding.json`).

| File | Response |
|---|---|
| `pinatubo_provisional.xml` | none: coordinates, channels and epochs only |
| `pinatubo_nominal_voltage_models.xml` | sensor and attenuator only, to volts |
| `pinatubo_nominal_count_models.xml` | **nominal** full response to counts, for the pre-eruption epochs (to about 16 June) |

The nominal response to counts is built from values documented for each equipment type, not from measurements of the 1991 units:

- sensor (L4-C or L-22D);
- J502 amplifier, 90 dB less the field attenuator setting (±6 dB);
- VCO and discriminator;
- DT2821 digitizer at 819.2 counts/V.

It agrees with the recorded background noise to within about a factor of two (`response_noise_check.csv`). Use it for relative amplitudes and order-of-magnitude ground motion, not for calibrated magnitudes. `source_metadata/response_assumptions.json` and `response_completeness.json` list every assumed value and its source.

In the CSS3.0 waveform index the calibration is held in the `instrument` and `sensor` relations, and the `wfdisc` `calib` values are copies. Better metadata can therefore replace the calibration without re-indexing the waveforms.

Other files in this folder:

| File or folder | Content |
|---|---|
| `pinatubo_stations.csv`, `pinatubo_channel_epochs.csv`, `pinatubo_deployment_history.csv` | the same metadata as tables |
| `alternative_coordinates.csv` | other published coordinates for each station |
| `sensor_conflict_register.csv` | conflicting sensor reports |
| `telemetry_edges.csv`, `pvo_operations_edges.csv` | radio links and observatory data flow, with diagrams |
| `chronology.md`, `timing_issues.md`, `timing_evidence.csv` | the dated evidence behind the epochs and clocks |
| `source_metadata/` | the evidence files used to build the metadata |
| `validation/`, `stationxml_audit.json`, `validation_summary.json` | checks: schema validity, no overlapping epochs, every trace inside an epoch |

## 8. BOB products (`BOB/`)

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

## 9. Validation

- **Time.** 97.3% of the 8,233 HYPO71 origins fall inside a waveform record on the corrected times, against 12.9% on the recorded clocks, and above 89% in every week. RSAM event counts match the waveform trigger rate at zero lag in every window from May to December. RSAM at PIEZ rises in the 10-minute sample containing 00:51 UTC on 12 June, the first large explosive eruption.
- **Completeness.** Every DMX file, dropped trace, pick and hypocentre line is accounted for. Every `wfdisc` row was verified by reading back the bytes it points to. The integer waveforms were checked sample by sample against the floating-point files they replaced.
- **StationXML.** Schema-valid, with no overlapping epochs, and every trace inside an epoch.
- **Tests.** The conversion code has 83 tests, and FloVoPy more than 250.

## 10. Known limitations

- **Sampling.** Triggered recording does not sample all seismicity; do not use counts from this archive as occurrence rates.
- **Absolute time.** See section 4. Compare with external catalogues only within the stated uncertainty.
- **Amplitudes.** Waveforms are in counts. The nominal response covers only the pre-eruption epochs and is nominal (section 7).
- **Magnitudes.** Magnitudes from different sources are on different scales. HYPO71 magnitudes are a median 0.79 lower than `b-run.sum`, 0.60 lower than `GOLD.SUM` and 0.90 lower than Jones et al. (2001). The offsets are systematic, so correct for them before mixing sources.
- **Distant origins.** `b-run.sum` places 107 origins, and `GOLD.SUM` 10, at 49–694 km from the volcano. None matches a global-catalogue event; they may be regional earthquakes, mislocated local events, or artefacts. Select by distance for volcano studies.
- **Locations.** No hypocentres are recomputed. The preferred origin is a curation choice.
- **Helicorders.** The scanned helicorder records are a separate USGS data release (Power, 2025, doi:10.5066/P13DUU3H) and keep their own clock.

## 11. Changes from EarthScope 25-028

Assembled Dataset 25-028 holds the records much as they were recovered, on the clocks that stamped them. This release adds:

- all products on UTC, using reconstructed clock rules;
- waveforms as int32 STEIM2 counts at the true sample rate, with SEED identifiers;
- phase picks re-parsed with fixed-column decoding, correcting several silent errors in earlier parsers;
- all five hypocentre sources indexed, grouped, and given preferred origins;
- a linked catalogue in QuakeML, SEISAN and CSS3.0;
- StationXML with reconstructed epochs and a nominal response, and a CSS3.0 waveform index with calibration;
- BOB products as UTC tables.

## 12. Code and provenance

- **Code.** The conversion notebooks are at https://github.com/gthompson/Pinatubo1991SeismicData and the FloVoPy library at https://github.com/gthompson/flovopy. The archived versions used for this release are TODO (Zenodo DOIs).
- **Provenance.** Each product records its inputs, configuration and code hashes, for example `step70_provenance.json` and the `export_status.json` files.

## 13. Citation and licence

Please cite this dataset (TODO DOI), the data paper, and, for the clock reconstruction, the companion paper.

The original data were collected under the authority of PHIVOLCS, whose ownership and contribution to the monitoring effort are gratefully acknowledged.

Licence: TODO, to be agreed with PHIVOLCS and USGS (CC BY 4.0 proposed).

## 14. Acknowledgements

PHIVOLCS and USGS VDAP staff installed, operated and interpreted the 1991 network. T. Murray recovered the BOB archive. C. Thurber provided the Jones et al. (2001) relocations, computed by J. Jones.
