"""Supplement figure for the IRIG channel (11 Dec 2026).

Reads one DMX file and the per-file metrics of validation/irig_decode.py, and draws:
(a) 6 s of the raw IRIG trace with the fitted mains-synchronous model; (b) the residual;
(c) the raw trace against mains phase; (d) the fraction of variance explained by mains in every file.

Usage: python validation/irig_figure.py <dmx_file> <irig_file_metrics.csv> <out_stem>
"""
import sys, numpy as np, pandas as pd, matplotlib
matplotlib.use('Agg'); import matplotlib.pyplot as plt
from obspy import read
from scipy.signal import butter, filtfilt, hilbert

dmx, metrics, stem = sys.argv[1:4]
K = 25
tr = read(dmx).select(station='IRIG')[0]; fs = tr.stats.sampling_rate
d = tr.data.astype(float); d -= d.mean()
b, a = butter(3, [38.5, 42.5], btype='band', fs=fs)
th = -np.unwrap(np.angle(hilbert(filtfilt(b, a, d))))
X = np.column_stack([np.ones_like(d)] + [f(k * th) for k in range(1, K + 1) for f in (np.cos, np.sin)])
c, *_ = np.linalg.lstsq(X, d, rcond=None); model = X @ c; r = d - model
t = np.arange(len(d)) / fs
M = pd.read_csv(metrics).dropna(subset=['explained']).sort_values('H').reset_index(drop=True)

fig = plt.figure(figsize=(7.5, 7.2))
gs = fig.add_gridspec(3, 2, height_ratios=[1, 1, 1.1])
ax1 = fig.add_subplot(gs[0, :]); ax2 = fig.add_subplot(gs[1, :], sharex=ax1)
ax3 = fig.add_subplot(gs[2, 0]); ax4 = fig.add_subplot(gs[2, 1])
w = (t >= 30) & (t < 36)
ax1.plot(t[w], d[w], '.', ms=2.5, color='k', label='IRIG samples')
ax1.plot(t[w], model[w], '-', lw=0.6, color='tab:red', label='mains model, 25 harmonics')
ax1.set_ylabel('counts'); ax1.legend(fontsize=7, loc='upper right', ncol=2)
ax2.plot(t[w], r[w], '.-', ms=2, lw=0.4, color='k'); ax2.set_ylabel('residual (counts)'); ax2.set_xlabel('time in record (s)')
ax2.set_ylim(ax1.get_ylim())
ph = np.degrees(np.mod(th, 2 * np.pi))
ax3.plot(ph, d, '.', ms=0.8, color='k'); ax3.set_xlabel('mains phase (degrees)'); ax3.set_ylabel('counts'); ax3.set_xlim(0, 360)
ax4.plot(M.index, 100 * M.explained, '.', ms=2, color='k'); ax4.set_ylim(0, 102)
ax4.set_xlabel('file, in time order (30 Apr – 12 May)'); ax4.set_ylabel('variance explained (%)')
for ax, l in zip((ax1, ax2, ax3, ax4), 'abcd'):
    ax.text(0.01, 0.97, f'({l})', transform=ax.transAxes, va='top', fontsize=9, fontweight='bold')
    ax.tick_params(labelsize=7); ax.xaxis.label.set_size(8); ax.yaxis.label.set_size(8)
fig.tight_layout()
for ext in ('pdf', 'png'):
    fig.savefig(f'{stem}.{ext}', dpi=200)
print('explained median', M.explained.median(), 'resid MAD median', M.resid_mad.median(), 'n', len(M),
      'this file explained', 1 - r[20:-20].var() / d[20:-20].var(), 'mains Hz', M.mains_hz.mean(), M.mains_hz.std())
