#!/usr/bin/env python3
"""Scan exactly the Git index, with hash-bound reviewed fixture exceptions."""
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
review = json.loads((ROOT / 'provenance/secret-scan-review.json').read_text())
allowed = {(x['path'], x['rule'], x['line']): x for x in review}
tracked = subprocess.check_output(['git', 'ls-files', '-z'], cwd=ROOT).decode().split('\0')[:-1]
if not tracked:
    raise SystemExit('Stage the reviewed candidate before scanning; an empty scan is not evidence.')

with tempfile.TemporaryDirectory(prefix='sdk-secret-scan-') as tmp:
    export = Path(tmp) / 'source'
    for name in tracked:
        dest = export / name
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(subprocess.check_output(['git', 'show', ':' + name], cwd=ROOT))
    report = Path(tmp) / 'report.json'
    result = subprocess.run([
        'gitleaks', 'dir', str(export), '--redact', '--no-banner',
        '--report-format', 'json', '--report-path', str(report),
    ], capture_output=True, text=True)
    if result.returncode not in (0, 1) or not report.exists():
        raise SystemExit('Secret scanner failed; no successful audit result.')
    findings = json.loads(report.read_text())
    failures = []
    for item in findings:
        path = Path(item['File']).relative_to(export).as_posix()
        key = (path, item['RuleID'], item['StartLine'])
        expected = allowed.get(key)
        if expected is None or hashlib.sha256((export / path).read_bytes()).hexdigest() != expected['sha256']:
            failures.append(f'{path}:{item["StartLine"]}: {item["RuleID"]}')
    if failures:
        raise SystemExit('Unreviewed secret-scan findings (values redacted):\n' + '\n'.join(failures))
    print(f'Scanned {len(tracked)} staged files; {len(findings)} hash-bound reviewed fixture/lock findings; no unreviewed findings.')
