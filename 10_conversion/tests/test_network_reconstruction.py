"""Step 71's controlled reconstruction checks, run with the rest of the conversion tests.

They rebuild the channel epochs from the station evidence (LEGACY/STATION_METADATA) and write
temporary StationXML; production network-history products are never touched.
"""
import json
import sys
from pathlib import Path

PIPELINE = Path(__file__).resolve().parents[1]
if str(PIPELINE) not in sys.path:
    sys.path.insert(0, str(PIPELINE))

_notebook = PIPELINE / '71_validate_network_history.ipynb'
_namespace = {'PIPELINE': PIPELINE, '__name__': 'step71_definitions'}
for _cell in json.loads(_notebook.read_text())['cells']:
    if _cell['cell_type'] == 'code' and 'pipeline_definitions' in _cell.get('metadata', {}).get('tags', []):
        exec(compile(''.join(_cell['source']), str(_notebook), 'exec'), _namespace)

ReconstructionTests = _namespace['ReconstructionTests']

# The checks rebuild epochs from the LEGACY station evidence. Skip them, with the reason,
# on a machine that has the code but not LEGACY (data_top in conversion_config.json).
import unittest
from lib.config import pipeline_paths
_evidence = Path(pipeline_paths()['NETWORK_HISTORY_INPUT'])
if not (_evidence / 'stations.json').is_file():
    ReconstructionTests = unittest.skip(f'LEGACY station evidence not found at {_evidence}')(ReconstructionTests)
