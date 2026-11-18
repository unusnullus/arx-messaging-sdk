#!/usr/bin/env python3
"""Compare resolved SDK versions, sources and hashes with the ARX baseline."""
import json
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
baseline = json.loads((ROOT / 'provenance/dependency-baseline.json').read_text())
resolved = yaml.safe_load((ROOT / 'pubspec.lock').read_text())['packages']
errors = []
for name, old in baseline.items():
    new = resolved.get(name)
    if new is None or any(old[key] != new[key] for key in ('version', 'source', 'description')):
        errors.append(name)
if errors or set(resolved) != set(baseline):
    raise SystemExit(f'Dependency drift: {errors}; added={sorted(set(resolved) - set(baseline))}')
print(f'Verified {len(baseline)} dependency versions, sources and hashes.')

example = ROOT / 'packages/arx_signal_rust/example/pubspec.lock'
expected = json.loads((ROOT / 'provenance/device-example-dependency-baseline.json').read_text())
actual = yaml.safe_load(example.read_text())['packages']
for name, old in expected.items():
    new = actual.get(name)
    if new is None or any(old[key] != new[key] for key in ('version', 'source', 'description')):
        raise SystemExit(f'Device example dependency drift: {name}')
if set(actual) != set(expected) | {'arx_signal_rust'}:
    raise SystemExit('Device example dependency set changed')
print(f'Verified {len(expected)} device example dependencies against the application baseline.')
