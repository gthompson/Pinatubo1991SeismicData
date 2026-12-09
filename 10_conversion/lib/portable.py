"""Write paths into products without the author's machine layout, and read them back.

Absolute paths under a known root are written as a token plus the relative part:
``$FAIR/SEISAN/WAV/...``, ``$OUTPUT_ROOT/...``, ``$LEGACY/WAVEFORM_DATA/...``, ``$DATA/...``,
``$REPO/10_conversion/...``. Anything else under the home directory becomes ``~/...``.
``localize`` reverses this on the machine that reads the file.
"""
from pathlib import Path

import pandas as pd

REPO = Path(__file__).resolve().parents[2]


def _roots(P):
    """(token, absolute prefix) pairs, most specific first; resolved and unresolved spellings both."""
    if P is None:
        from lib.config import pipeline_paths
        P = pipeline_paths()
    named = [('$FAIR', P.get('FAIR_TOP')), ('$OUTPUT_ROOT', P.get('OUTPUT_ROOT')), ('$LEGACY', P.get('LEGACY_TOP')),
             ('$DATA', P.get('DATA_TOP')), ('$REPO', str(REPO))]
    pairs = []
    home = str(Path.home())
    for token, root in named:
        if not root:
            continue
        spellings = {str(Path(root)), str(Path(root).resolve())}
        spellings |= {'~' + x[len(home):] for x in spellings if x.startswith(home + '/')}  # as written in a config
        for spelling in spellings:
            pairs.append((token, spelling.rstrip('/')))
    # Longest prefix first, so $FAIR wins over $OUTPUT_ROOT and $LEGACY over $DATA.
    pairs.sort(key=lambda pair: len(pair[1]), reverse=True)
    return pairs, home


def _text(s, pairs, home):
    for token, root in pairs:
        if s == root:
            return token
        s = s.replace(root + '/', token + '/')
    return s.replace(home + '/', '~/')


def portable(obj, P=None):
    """Return obj with absolute paths replaced by root tokens: str, Path, dict (keys too), list, tuple, DataFrame."""
    pairs, home = _roots(P)

    def walk(x):
        if isinstance(x, Path):
            return _text(str(x), pairs, home)
        if isinstance(x, str):
            return _text(x, pairs, home)
        if isinstance(x, dict):
            return {walk(k): walk(v) for k, v in x.items()}
        if isinstance(x, (list, tuple)):
            return type(x)(walk(v) for v in x)
        if isinstance(x, pd.DataFrame):
            out = x.copy()
            for column in out.columns:
                if out[column].dtype == object or pd.api.types.is_string_dtype(out[column]):
                    out[column] = out[column].map(lambda v: walk(v) if isinstance(v, (str, Path)) else v)
            return out
        return x

    return walk(obj)


def localize(s, P=None):
    """Turn a tokenized path back into an absolute path on this machine."""
    s = str(s)
    pairs, home = _roots(P)
    for token, root in sorted(pairs, key=lambda pair: len(pair[1])):  # any spelling of the root will do
        if s == token or s.startswith(token + '/'):
            return root + s[len(token):]
    return home + s[1:] if s.startswith('~/') else s
