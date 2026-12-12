"""Try to decode the IRIG time-code trace in the 30 Apr - 12 May 1991 PC-SUDS DMX files (11 Dec 2026).

For each DMX file whose IRIG trace was dropped at conversion (10_waveform_index.csv, dropped_trace_ids
contains 'irig'):
  1. read the raw IRIG trace with ObsPy;
  2. track the strongest line (aliased mains hum, near 40.5 Hz at the nominal 100.806 Hz rate) with a
     band-pass + Hilbert transform, giving the mains phase at each sample;
  3. remove a mains-synchronous waveform: least squares on cos/sin(k * mains phase), k = 1..K;
  4. measure what is left: residual rms, explained variance, mains frequency, and the residual
     spectrum near 1 Hz and 10 Hz (an IRIG-E frame has 1 s position markers and 10 bit/s;
     a DC-level-shift code would leave lines at 1 and 10 Hz and their harmonics; a 100 Hz or 1 kHz
     AM carrier would alias to ~0.81 Hz or ~8.06 Hz at the nominal rate).
Writes per-file metrics, a stacked residual spectrum and diagnostic plots. Read-only on the data.

Result (run on hal, 11 Dec 2026, all 512 files): no time code is present. The trace is mains hum
(60.03 +/- 0.16 Hz at the nominal rate, odd harmonics 1, 3, 5, 7, 9, 11: a clipped or square-ish
pickup), which explains a median 98% of the variance. The rest is ~1.4 counts of noise, a 71.00-sample
periodic spike pattern locked to the sample clock (interference from the digitizer itself), weak
seismic crosstalk, and in ~20 files common-mode DC steps seen on every channel. No line at 1 Hz,
10 Hz, 0.81 Hz or 8.06 Hz stands out in the stacked residual spectrum. The "5-sample carrier with
46-51-sample bursts" is the 60 Hz alias at 40.5 Hz (close to 2/5 of fs) beating with the 5th harmonic
alias at ~1.1 Hz. The channel was probably an open input: the generator was not connected.

Usage: python validation/irig_decode.py [output_root] [outdir]
"""
import os, sys, numpy as np, pandas as pd, matplotlib
matplotlib.use('Agg'); import matplotlib.pyplot as plt
from obspy import read
from scipy.signal import butter, filtfilt, hilbert

U = sys.argv[1] if len(sys.argv) > 1 else '/data/Pinatubo/PINATUBO1991_v2/build/utc'
OUT = sys.argv[2] if len(sys.argv) > 2 else os.path.expanduser('~/work/irig_decode')
os.makedirs(OUT, exist_ok=True)
K = 25            # mains harmonics removed
NF = 8192         # FFT length for the stacked residual spectrum

W = pd.read_csv(f'{U}/pipeline_tmp/10_waveform_index.csv')
W = W[W.dropped_trace_ids.astype(str).str.contains('irig')].copy()
W['path'] = W.dmx_file.str.replace('/mnt/RAIDZ/share/data', '/data', regex=False)
W = W.sort_values('raw_starttime')


def mains_model(d, fs):
    """Return (residual, mains_freq_mean, mains_freq_std, harmonic_amps, alias_freq)."""
    b, a = butter(3, [38.5, 42.5], btype='band', fs=fs)
    z = hilbert(filtfilt(b, a, d))
    ph = np.unwrap(np.angle(z))
    fa = np.gradient(ph) * fs / (2 * np.pi)
    th = -ph                                         # alias at fs - f_mains: phase reversed
    X = np.column_stack([np.ones_like(d)] + [f(k * th) for k in range(1, K + 1) for f in (np.cos, np.sin)])
    c, *_ = np.linalg.lstsq(X, d, rcond=None)
    r = d - X @ c
    amps = np.hypot(c[1::2], c[2::2])
    core = fa[50:-50]
    return r, fs - core.mean(), core.std(), amps, core.mean()


rows, spec_sum, nspec = [], np.zeros(NF // 2 + 1), 0
examples = {}
for w in W.itertuples():
    try:
        st = read(w.path)
    except Exception as e:
        rows.append(dict(dmx=os.path.basename(w.path), error=str(e))); continue
    tr = st.select(station='IRIG')
    if not tr:
        rows.append(dict(dmx=os.path.basename(w.path), error='no IRIG trace')); continue
    tr = tr[0]; fs = tr.stats.sampling_rate
    d = tr.data.astype(float); d -= d.mean()
    r, fm, fm_sd, amps, fa = mains_model(d, fs)
    rr = r[20:-20]
    # robust residual rms (MAD) to discount seismic crosstalk bursts
    mad = 1.4826 * np.median(np.abs(rr - np.median(rr)))
    seg = rr[:NF] if len(rr) >= NF else np.pad(rr, (0, NF - len(rr)))
    S = np.abs(np.fft.rfft(seg * np.hanning(NF))) ** 2
    spec_sum += S / np.median(S[1:]); nspec += 1
    f = np.fft.rfftfreq(NF, 1 / fs)
    def band(f0, hw=0.15):
        m = (f > f0 - hw) & (f < f0 + hw); return float(S[m].max() / np.median(S[1:]))
    ac = np.correlate(rr - rr.mean(), rr - rr.mean(), 'full'); ac = ac[len(ac) // 2:] / ac[len(ac) // 2]
    rows.append(dict(dmx=os.path.basename(w.path), event_id=w.event_id, H=w.raw_starttime,
                     utc=w.starttime, nsamp=len(d), fs=fs, raw_min=int(tr.data.min()), raw_max=int(tr.data.max()),
                     rms=d.std(), resid_rms=rr.std(), resid_mad=mad, explained=1 - rr.var() / d[20:-20].var(),
                     mains_hz=fm, mains_sd=fm_sd, h1=amps[0], h3=amps[2], h5=amps[4], h7=amps[6],
                     even_max=amps[1::2].max(),
                     p1Hz=band(1.0), p10Hz=band(10.0), p0p81Hz=band(0.806), p8p06Hz=band(8.06),
                     ac_100=float(ac[95:106].max()), ac_10=float(ac[9:12].max()), ac_71=float(ac[69:74].max())))
    if len(examples) < 3 or w.Index % 100 == 0:
        examples[os.path.basename(w.path)] = (d, r, fs)
    print(rows[-1]['dmx'], f"mains {fm:.3f} Hz expl {rows[-1]['explained']:.3f} resid {mad:.2f}", flush=True)

M = pd.DataFrame(rows); M.to_csv(f'{OUT}/irig_file_metrics.csv', index=False)
f = np.fft.rfftfreq(NF, 1 / (3125 / 31)); avg = spec_sum / max(nspec, 1)
pd.DataFrame(dict(freq_hz=f, mean_norm_power=avg)).to_csv(f'{OUT}/irig_resid_stacked_spectrum.csv', index=False)

fig, ax = plt.subplots(4, 1, figsize=(12, 13))
ok = M.dropna(subset=['mains_hz']).reset_index(drop=True)
ax[0].plot(ok.index, ok.mains_hz, '.'); ax[0].set_ylabel('mains (Hz) at nominal fs'); ax[0].set_xlabel('file order')
ax[1].plot(ok.index, ok.explained, '.'); ax[1].set_ylabel('variance explained by mains')
ax[2].semilogy(ok.index, ok.resid_mad, '.', label='residual MAD-rms'); ax[2].semilogy(ok.index, ok.rms, '.', label='raw rms'); ax[2].legend()
ax[3].semilogy(f, avg, lw=.6)
for x in (1, 10, 0.806, 8.06): ax[3].axvline(x, color='r', lw=.5, ls=':')
ax[3].set_xlabel('Hz (nominal fs)'); ax[3].set_ylabel('stacked residual power / median')
plt.tight_layout(); plt.savefig(f'{OUT}/irig_survey.png', dpi=90)

fig, ax = plt.subplots(len(examples), 1, figsize=(14, 2.2 * len(examples)), squeeze=False)
for a_, (k, (d, r, fs)) in zip(ax[:, 0], examples.items()):
    t = np.arange(len(d)) / fs
    a_.plot(t, d, lw=.4, color='0.6', label='raw IRIG'); a_.plot(t, r, lw=.4, color='k', label='after mains removal')
    a_.set_title(k, fontsize=8); a_.set_xlim(10, 20)
ax[0, 0].legend(fontsize=7); plt.tight_layout(); plt.savefig(f'{OUT}/irig_examples.png', dpi=90)
print(M.describe().T.to_string())
