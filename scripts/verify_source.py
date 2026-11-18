#!/usr/bin/env python3
"""Verify the exported source without access to the private source repository."""
import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
manifest = json.loads((ROOT / 'provenance/source-manifest.json').read_text())
failures = []
for entry in manifest['files']:
    path = ROOT / entry['path']
    if not path.is_file() or hashlib.sha256(path.read_bytes()).hexdigest() != entry['candidate_sha256']:
        failures.append(entry['path'])
    if '/lib/' in entry['path'] and '/example/' not in entry['path']:
        if entry['candidate_sha256'] != entry['source_sha256']:
            failures.append('Runtime source changed: ' + entry['path'])
if failures:
    raise SystemExit('\n'.join(failures))
print(f"Verified {len(manifest['files'])} exported files against the reviewed source manifest.")

contract = ROOT / 'packages/comm_pipe/test/store/event_store_contract.dart'
export = ROOT / 'packages/arx_messaging_test_support/lib/src/event_store_contract.dart'
if contract.read_bytes() != export.read_bytes():
    raise SystemExit('Public test-support contract drifted from the original contract')

inventory = json.loads((ROOT / 'provenance/third-party-inventory.json').read_text())
notices = {item['path']: item['sha256'] for package in inventory['packages'] for item in package['licenses']}
for path, expected in notices.items():
    if hashlib.sha256((ROOT / path).read_bytes()).hexdigest() != expected:
        raise SystemExit('Third-party notice bytes changed: ' + path)
print(f'Verified {len(notices)} retained license/notice texts.')
