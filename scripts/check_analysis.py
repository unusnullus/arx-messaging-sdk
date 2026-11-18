#!/usr/bin/env python3
"""Reject new diagnostics without rewriting unchanged baseline runtime code."""
import json
from pathlib import Path
import shutil
import subprocess

ROOT = Path(__file__).resolve().parents[1]
DART = shutil.which('dart')
if DART is None:
    raise SystemExit('Dart executable was not found on PATH')
# Windows PATHEXT may return .EXE; Dart's hook runner expects lowercase .exe.
if Path(DART).suffix.lower() == '.exe':
    DART = str(Path(DART).with_suffix('.exe'))
baseline = set(json.loads((ROOT / 'provenance/analyzer-baseline.json').read_text()))
actual = set()
targets = [
    'packages/pipe_log', 'packages/comm_pipe', 'packages/arx_signal_rust',
    'packages/signal_crypto', 'packages/signal_secure_messenger',
    'packages/arx_messaging_test_support', 'examples/local_delivery',
]
for target in targets:
    result = subprocess.run([DART, 'analyze', '--format', 'machine'], cwd=ROOT / target, capture_output=True, text=True)
    found = 0
    for line in (result.stdout + '\n' + result.stderr).splitlines():
        parts = line.split('|', 7)
        if len(parts) != 8 or parts[0] not in ('ERROR', 'WARNING', 'INFO'):
            continue
        parts[3] = Path(parts[3]).resolve().relative_to(ROOT).as_posix()
        actual.add('|'.join(parts))
        found += 1
    if result.returncode and not found:
        raise SystemExit(f'Analyzer failed without a diagnostic report: {target}')
new = actual - baseline
if new:
    raise SystemExit('New analyzer diagnostics:\n' + '\n'.join(sorted(new)))
print(f'No new diagnostics; {len(actual)} unchanged baseline informational lints; no errors or warnings.')
