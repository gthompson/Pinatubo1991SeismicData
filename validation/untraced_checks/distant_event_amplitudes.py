"""Relative station amplitudes from distant earthquakes (step 72 anchors), as a check on the
nominal responses. Run on the release build: set PINATUBO_V2 to the folder holding build/.

For each record: remove the nominal count response (velocity), and in several frequency bands
measure RMS in the pre-event noise and in a P window after the onset. Writes a CSV and a figure
next to this script (or to OUT if set).
"""
import os
import numpy as np
import pandas as pd
from obspy import read, read_inventory, UTCDateTime
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

V2 = os.environ['PINATUBO_V2']
U = V2 + '/build/utc'
OUT = os.environ.get('OUT', os.path.dirname(os.path.abspath(__file__)))
INV = read_inventory(U + '/FAIR/metadata/network_history/pinatubo_nominal_count_models.xml')
REVIEW = pd.read_csv(U + '/clock_anchor_check/analyst_review.csv')
INDEX = pd.read_csv(U + '/pipeline_tmp/10_waveform_index.csv', low_memory=False)

EVENTS = ['9105300K', '9105220C', '9105301M']      # regional M4.6 first
BANDS = [(0.5, 1), (1, 2), (2, 4), (4, 8), (8, 16)]
P_WIN = 15.0           # s after onset
CLIP = 2000            # |counts| near the 12-bit limit of 2048

rows = []
fig, axes = plt.subplots(len(EVENTS), 2, figsize=(11, 3.2 * len(EVENTS)))
for k, rec in enumerate(EVENTS):
    r = REVIEW[REVIEW.record == rec].iloc[0]
    w = INDEX[INDEX.event_id.astype(str) == rec].iloc[0]
    path = U + '/FAIR/SEISAN/WAV/PNTBO/' + w.wav_file.split('/WAV/PNTBO/')[1]
    st = read(path)
    t0 = min(tr.stats.starttime for tr in st)
    onset = t0 + float(r.predicted_p_in_record_s) + float(r.recheck_offset_s)
    label = f"{rec}: M{r.mag:g}, {r.dist_km:,.0f} km"
    ax_w, ax_s = axes[k]
    for j, tr in enumerate(sorted(st, key=lambda t: t.id)):
        raw_max = np.abs(tr.data).max()
        try:
            v = tr.copy()
            v.detrend('demean'); v.taper(0.05)
            v.remove_response(inventory=INV, output='VEL', pre_filt=(0.3, 0.4, 20, 25), water_level=None)
            has_resp = True
        except Exception as e:
            v = tr.copy(); v.detrend('demean'); has_resp = False
        noise = v.slice(t0 + 0.5, onset - 1.0)
        sig = v.slice(onset, onset + P_WIN)
        for lo, hi in BANDS:
            n = noise.copy().filter('bandpass', freqmin=lo, freqmax=hi, corners=4, zerophase=True)
            s = sig.copy().filter('bandpass', freqmin=lo, freqmax=hi, corners=4, zerophase=True)
            rn, rs = np.sqrt(np.mean(n.data**2)), np.sqrt(np.mean(s.data**2))
            rows.append(dict(record=rec, mag=r.mag, dist_km=r.dist_km, id=tr.id, band=f'{lo}-{hi}', lo=lo, hi=hi,
                             has_response=has_resp, noise_rms=rn, signal_rms=rs, snr=rs / rn if rn > 0 else np.nan,
                             raw_max_counts=int(raw_max), clipped=bool(raw_max >= CLIP),
                             noise_s=noise.stats.npts / noise.stats.sampling_rate))
        if tr.id.endswith('Z'):
            f = v.copy().filter('bandpass', freqmin=1, freqmax=4, corners=4, zerophase=True)
            x = f.times() + (f.stats.starttime - onset)
            ax_w.plot(x, f.data / (np.abs(f.data).max() or 1) * 0.45 + j, lw=0.5, color='k')
            ax_w.text(x[0], j + 0.2, tr.id.split('.')[1], fontsize=7)
    ax_w.axvline(0, color='r', lw=0.6)
    ax_w.set(title=label + ' (1-4 Hz, each trace normalised)', xlabel='s after onset', yticks=[])
    d = pd.DataFrame([x for x in rows if x['record'] == rec and x['id'].endswith('Z')])
    for sid, g in d.groupby('id'):
        ax_s.semilogy([np.sqrt(a * b) for a, b in zip(g.lo, g.hi)], g.snr, 'o-', ms=3, label=sid.split('.')[1])
    ax_s.axhline(2, color='0.6', ls='--', lw=0.8)
    ax_s.set(xscale='log', xlabel='band centre (Hz)', ylabel='P RMS / noise RMS', title=label)
    ax_s.legend(fontsize=7, ncol=3)
fig.tight_layout()
fig.savefig(OUT + '/distant_event_amplitudes.png', dpi=150)

df = pd.DataFrame(rows)
df.to_csv(OUT + '/distant_event_amplitudes.csv', index=False)
pd.set_option('display.width', 200)
print(df.pivot_table(index=['record', 'id'], columns='band', values='snr').round(1).to_string())
# Relative amplitudes: noise-corrected P RMS (velocity) of each vertical over the event median,
# in bands with SNR >= 3; and the same ratio for the pre-event noise.
z = df[df.id.str.endswith('Z')].copy()
z['sig'] = np.sqrt(np.clip(z.signal_rms**2 - z.noise_rms**2, 0, None)).where(z.snr >= 3)
z['rel_signal'] = z.sig / z.groupby(['record', 'band']).sig.transform('median')
z['rel_noise'] = z.noise_rms / z.groupby(['record', 'band']).noise_rms.transform('median')
z[['record', 'id', 'band', 'snr', 'rel_signal', 'rel_noise']].to_csv(OUT + '/distant_event_relative.csv', index=False)
for band in ['1-2', '2-4']:
    print('relative signal', band); print(z[z.band == band].pivot(index='id', columns='record', values='rel_signal').round(2).to_string())
r = z[z.band.isin(['1-2', '2-4'])].rel_signal.dropna()
print('relative signal 1-4 Hz: n', len(r), 'range', round(r.min(), 2), round(r.max(), 2),
      'within 0.5-2:', int(((r >= 0.5) & (r <= 2)).sum()))
print(df.groupby(['record', 'id']).agg(raw_max=('raw_max_counts', 'first'), clipped=('clipped', 'first'),
                                        resp=('has_response', 'first'), noise_s=('noise_s', 'first')).to_string())
