#!/usr/bin/env python3
"""Scan exactly the Git index, with hash-bound reviewed fixture exceptions."""
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
tracked = subprocess.check_output(['git', 'ls-files', '-z'], cwd=ROOT).decode().split('\0')[:-1]
if not tracked:
    raise SystemExit('Stage the reviewed candidate before scanning; an empty scan is not evidence.')

with tempfile.TemporaryDirectory(prefix='sdk-secret-scan-') as tmp:
    export = Path(tmp) / 'source'
    for name in tracked:
        dest = export / name
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(subprocess.check_output(['git', 'show', ':' + name], cwd=ROOT))

    review = json.loads((export / 'provenance/secret-scan-review.json').read_text())
    allowed = {f"{x['path']}:{x['rule']}:{x['line']}": x for x in review}
    fingerprints = [
        line.strip() for line in (export / '.sast/.gitleaksignore').read_text().splitlines()
        if line.strip() and not line.lstrip().startswith('#')
    ]
    if len(allowed) != len(review) or sorted(allowed) != sorted(fingerprints):
        raise SystemExit('Gitleaks fingerprints differ from the reviewed entries or contain duplicates.')

    # Scan the staged snapshot with the default rules and no repository exceptions.
    # A fingerprint alone cannot detect a replacement on the same line.
    config = Path(tmp) / 'default.toml'
    config.write_text('[extend]\nuseDefault = true\n')
    report = Path(tmp) / 'report.json'
    result = subprocess.run([
        'gitleaks', 'dir', '.', '--redact', '--no-banner', '--ignore-gitleaks-allow',
        '--config', str(config), '--gitleaks-ignore-path', tmp,
        '--report-format', 'json', '--report-path', str(report),
    ], cwd=export, capture_output=True, text=True)
    if result.returncode not in (0, 1) or not report.exists():
        raise SystemExit('Secret scanner failed; no successful audit result.')
    findings = json.loads(report.read_text())
    found = {item['Fingerprint'] for item in findings}
    if found != allowed.keys():
        raise SystemExit('Unexpected or stale secret-scan findings (values redacted):\n' +
                         '\n'.join(sorted(found ^ allowed.keys())))
    for entry in review:
        if hashlib.sha256((export / entry['path']).read_bytes()).hexdigest() != entry['sha256']:
            raise SystemExit('Reviewed file changed: ' + entry['path'])
    print(f'Scanned {len(tracked)} staged files; {len(findings)} hash-bound reviewed fixture/lock findings; no unreviewed findings.')
