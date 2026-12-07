#!/usr/bin/env python3
"""Verify the exported source without access to the private source repository."""
import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
manifest = json.loads((ROOT / 'provenance/source-manifest.json').read_text())
# The imported paths, ARX revisions and original hashes at SDK cutover (f52e4b88).
# Keep this check usable from a shallow checkout or a downloaded source archive.
origins = sorted((e['path'], e['source_path'], e.get('source_commit', manifest['source_commit']),
                  e['source_sha256']) for e in manifest['files'])
origin_bytes = json.dumps(origins, separators=(',', ':')).encode()
if hashlib.sha256(origin_bytes).hexdigest() != 'f67016b661323669b0e08c9a7f1f559d94305f8524d486e2b5004bda6f96482b':
    raise SystemExit('Imported source identity differs from the extraction record')

failures = []
for entry in manifest['files']:
    path = ROOT / entry['path']
    if 'sdk_removed' in entry:
        # The SDK deleted this imported file. The origin identity above still covers it.
        if path.exists() or not str(entry['sdk_removed']).strip():
            failures.append('Invalid SDK removal record: ' + entry['path'])
        continue
    if not path.is_file() or hashlib.sha256(path.read_bytes()).hexdigest() != entry['candidate_sha256']:
        failures.append(entry['path'])
    changed = entry['candidate_sha256'] != entry['source_sha256']
    if 'sdk_change' in entry:
        reason = entry['sdk_change']
        if not changed or not isinstance(reason, str) or not reason.strip():
            failures.append('Invalid SDK change record: ' + entry['path'])
    elif changed:
        runtime = '/lib/' in entry['path'] and '/example/' not in entry['path']
        if runtime or not entry.get('adaptation'):
            failures.append('Undocumented source change: ' + entry['path'])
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
