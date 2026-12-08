# Outline: a Historical Seismologist paper on the VDAP Mobile Monitoring System

Draft outline, 8 December 2026. For SRL's Historical Seismologist column, which is exempt from page charges. Limits: about 6,000 words, 10 figures and 3 tables.

**Working title:** *Monitoring volcanoes from a suitcase: the USGS–VDAP Mobile Monitoring System from Pinatubo (1991) to Montserrat (1995)*

**Alternative title:** *The PC-based volcano-seismic observatory, 1985–1995: RSAM, SSAM, MDETECT and the VDAP Mobile Monitoring System*

## Framing (answers John Ebel's objection)

This is a history of instruments and systems, not a data-analysis paper. It covers:
- how a handful of USGS scientists assembled a portable, PC-based volcano observatory from tools built for other crises;
- how it was first used at full scale at Pinatubo;
- how it changed by Montserrat;
- what its design choices meant for the records it left.

The Pinatubo clock reconstruction appears only as a short case study of one design consequence. The ESSD paper is cited for the detail.

## 1. Introduction (about 500 words)
- **Nevado del Ruiz.** The 1985 eruption killed about 23,000 people, and VDAP was founded in 1986 by the USGS and USAID/OFDA. *Check dates and wording against Lowenstern and Ramsey (2017).*
- **The problem VDAP solved:** a crisis observatory had to be deployed within days, run on cheap commodity hardware, and be operable by host-country staff.
- **Scope:** the tools from 1985 to 1995, and two deployments with surviving digital records, Pinatubo 1991 and Montserrat 1995.

## 2. Roots of the tools, 1980–1990 (about 1,200 words)
- **PC seismic acquisition.** MDETECT/PC-Quake (W. H. K. Lee, USGS Menlo Park; Lee et al., 1988) and XDETECT (Tottingham and Lee, 1989). PC-SUDS format (Ward, 1989; Banfill). HYPO71PC (Lee and Valdés, 1985) and PCEQ (Valdés, 1989).
- **RSAM.** Developed from about 1985 by Tom Murray during the late phase of the 1980–86 Mount St Helens eruption (Murray and Endo, 1989; Endo and Murray, 1991).
  - Design: continuous amplitude rather than triggered events, small enough to store on 1980s media (2 MB per channel per year at 1-minute sampling).
  - Hardware: ran on a Tandy Model 100 laptop, with 8-bit A/D. *Confirm with Murray.*
- **SSAM.** Developed during the 1989–90 Redoubt eruption at AVO (Stephens et al., 1994; Rogers, 1995). It adds spectral bands to amplitude, to track changes in tremor and event frequency.
- **BOB.** A data aggregation and plotting system (Murray, 1990): one time axis for RSAM, SSAM, tilt, gas and counts, with a macro language.
- **Redoubt as the rehearsal.** Some of the PCs that went to Pinatubo came from AVO and the Redoubt response. *Source: J. Power, recollection; find inventory evidence or other participants' accounts.*

## 3. Pinatubo 1991: the system assembled under pressure (about 1,500 words)
- **Timeline:** first stations on 25–30 April, network complete on 13 May, climactic eruption on 15 June, network lost, redeployment by 29 June.
- **The system:**
  - telemetry: L-4 sensors, Murray's VCO boards on the J502 circuit, UHF relays;
  - named PCs: WILLIE (MDETECT, SSAM), the Tandy RSAM computer, SLEEPY (tilt), RICKY (lahar flow monitors), SQUAB (analysis), PORKY or DAVE/ANDY (BOB);
  - networking: LAN plus a serial printsharer.
  - Figure: system diagram, reusing the ESSD figure or redrawn.
- **What worked:**
  - RSAM and BOB gave a continuous picture when triggered detection failed in swarms and tremor;
  - the forecasts and evacuations (Harlow et al., 1996; Wolfe and Hoblitt, 1996).
- **Design consequences, each a short case study:**
  - **Time:** no GPS, and the GOES clock could not receive signals in the Philippines. Each PC kept its own clock, and MDETECT assumed California time. The rules and the 3-day RSAM date error show what that meant for the records. Cite the ESSD paper. Keep this to one figure, probably the RSAM–SSAM before/after figure.
  - **Triggered recording:** 18 of more than 400 deep long-period events were recorded digitally (White, 1996).
  - **Dynamic range:** 40 dB telemetry against a 12-bit digitizer, so large signals were clipped.
  - **Handwritten logbooks** for event classes.
- **Field ingenuity:** relays, the vandalized Bunker Hill link, abandoning the observatory on 15 June (Lockhart et al., 1996; Murray et al., 1996).

## 4. Between Pinatubo and Montserrat, 1991–1995 (about 500 words)
- **Deployments to research:** VDAP deployments in this period (Spurr 1992 at AVO; possibly Mayon, Rabaul, Colombian and Indonesian volcanoes) and how the kit changed. *Needs research and interviews.*
- **Software changes:** XDETECT replaced MDETECT; the RSAM PC moved to Windows; GPS clocks became affordable.

## 5. Montserrat 1995: the mature system (about 1,200 words)
- **Timeline:** SRC network and VDAP assistance; the VDAP system was running on 27 July 1995, nine days after the first explosion (Thompson et al., 2020).
- **The system:**
  - four PCs (PC-SEIS with XDETECT, RSAM PC, TILT, BRAINS) on LANtastic;
  - a **GPS clock** feeding IRIG-E into every SUDS file, which solved the timing problem Pinatubo had;
  - the Transfer, IRIG and Demux processing chain, Budspick, Volquake;
  - archiving on Zip disks.
- **What it added:**
  - the RSAM event and tremor alarms (used from 1999), which allowed unstaffed nights;
  - SSAM in 17 bands, with binary FFT files;
  - an audible tone from station GA.
- **What stayed the same:** triggered-only waveforms, 12-bit digitizers, handwritten logbooks, and media fragility (many Zip disks unreadable by 2001).
- **The end:** replaced by Seislog/SEISAN in March 2001 and phased out in December 2004.
- **Table: Pinatubo 1991 vs Montserrat 1995**, comparing the PCs, acquisition software, time reference, sampling, products, archive media, the formats that survive, and what was lost.

## 6. Legacy (about 700 words)
- **Successors:** RSAM's bar graphs and alarms were absorbed into Earthworm-era tools; helicorders gave way to SWARM; SSAM to spectrogram browsers (IceWeb, Pensive); BOB-style multi-parameter plots to web dashboards.
- **The VDAP model** of free, shared software for observatories.
- **The records left behind:** SUDS, BOB binaries, HYPO71 cards. Many observatories that VDAP supported probably hold archives in these formats.
- **Recovery tools:**
  - the Montserrat conversion (Vdap2seisanDB; Thompson et al., 2020) and GISMO readers;
  - for Pinatubo, the FloVoPy library and the conversion notebooks: DMX reading and partial-file recovery, HYPO71 and phase-card parsing, BOB readers, and the clock-rule engine.
  - Keep this to one paragraph: what exists and where. This is the "brief mention" of the software.

## 7. Conclusions (about 300 words)
- The MMS was a successful answer to a 1980s problem, and its design choices are now visible in its records.
- **Lesson for historical data:** document the system, especially the clocks, while participants are still alive.

## Figures (8–10)
1. Timeline, 1980–2005: eruptions (St Helens, Redoubt, Pinatubo, Spurr, Montserrat) against the tools (RSAM, SSAM, MDETECT/XDETECT, BOB, SUDS, Earthworm, Seislog).
2. Photo: RSAM on a Tandy Model 100, or the PVO operations room. *Ask Murray, Power and the USGS photo library; check rights.*
3. Pinatubo system diagram (as in the ESSD paper).
4. Montserrat system diagram (after Thompson et al., 2020, Fig. 4). *Needs SSA permission or a redraw.*
5. A BOB screen or RSAM bar-graph display from 1991 or 1995, if one survives.
6. Pinatubo network map (as in the ESSD paper, or simplified).
7. A design-consequence figure: the RSAM–SSAM before/after timing figure, or the drift sawtooth.
8. RSAM through the Pinatubo climax and through a Montserrat dome collapse, to show what the continuous amplitude record captured.

## Tables (2–3)
1. The tools: name, author or institution, year, crisis of origin, hardware, product, and the format that survives.
2. Pinatubo 1991 vs Montserrat 1995, as in Sect. 5.

## Possible authors and people to interview
- Tom Murray (RSAM, BOB, VCO boards)
- John Power (SSAM, Redoubt, Pinatubo)
- Andy Lockhart (telemetry)
- Randy White
- John Ewert (VDAP history)
- Wendy McCausland (VDAP today)
- Elliot Endo (RSAM)
- Jay Marso (Pinatubo and VDAP field operations)
- PHIVOLCS staff from 1991

*Check who is available and willing.* Each claim marked *check* above needs a citation or a dated recollection.

## Sources to gather
- *Fire and Mud* (Newhall and Punongbayan, 1996): Lockhart et al.; Murray et al.; Power et al.; Harlow et al.
- Murray and Endo (1989); Endo and Murray (1991); Stephens et al. (1994); Rogers (1995); Murray (1990a, b)
- Lee et al. (1988); Tottingham and Lee (1989); Ward (1989)
- Miller et al. (1990, Redoubt special issue); Power et al. (1994, Redoubt)
- Lowenstern and Ramsey (2017, VDAP history); Ewert et al. on VDAP if available
- Thompson et al. (2020, Montserrat); Thompson (2015, monitoring software review)
- USGS open-file reports for the MMS and RSAM manuals

## Relation to the ESSD paper
The ESSD paper holds the data, the clock rules and their evidence, the station metadata and the validation. This paper cites it and repeats none of it beyond one short case study.
