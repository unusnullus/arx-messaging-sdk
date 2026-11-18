#!/usr/bin/env python3
"""Verify real Git package resolution and public test imports outside the workspace."""
import json
from pathlib import Path
import shutil
import subprocess
import tempfile

import yaml

ROOT = Path(__file__).resolve().parents[1]
DART = shutil.which('dart')
if DART is None:
    raise SystemExit('Dart executable was not found on PATH')
# Windows PATHEXT may return .EXE; Dart's hook runner expects lowercase .exe.
if Path(DART).suffix.lower() == '.exe':
    DART = str(Path(DART).with_suffix('.exe'))
revision = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT).decode().strip()
runtime = ['pipe_log', 'comm_pipe', 'arx_signal_rust', 'signal_crypto', 'signal_secure_messenger']
support = 'arx_messaging_test_support'
baseline = json.loads((ROOT / 'provenance/dependency-baseline.json').read_text())


def git_dependency(name):
    return {'git': {'url': ROOT.as_uri(), 'ref': revision, 'path': 'packages/' + name}}


with tempfile.TemporaryDirectory(prefix='sdk-git-consumer-') as tmp:
    target = Path(tmp)
    pubspec = {
        'name': 'external_sdk_acceptance', 'publish_to': 'none',
        'environment': {'sdk': '^3.11.4'},
        'dependencies': {name: git_dependency(name) for name in runtime},
        'dev_dependencies': {support: git_dependency(support), 'test': '^1.24.0'},
        'dependency_overrides': yaml.safe_load((ROOT / 'pubspec.yaml').read_text())['dependency_overrides'],
    }
    pubspec['dependencies'].update({'libsignal_protocol_dart': '^0.7.2', 'sqlite3': '^2.9.3'})
    (target / 'pubspec.yaml').write_text(yaml.safe_dump(pubspec, sort_keys=False))
    shutil.copyfile(ROOT / 'pubspec.lock', target / 'pubspec.lock')
    (target / 'bin').mkdir()
    shutil.copyfile(ROOT / 'examples/local_delivery/bin/main.dart', target / 'bin/main.dart')
    (target / 'test').mkdir()
    contract = (ROOT / 'packages/comm_pipe/test/store/event_store_sqlite_contract_test.dart').read_text()
    contract = contract.replace(
        "import 'event_store_contract.dart';",
        "import 'package:arx_messaging_test_support/arx_messaging_test_support.dart';",
    )
    (target / 'test/store_test.dart').write_text(contract)
    subprocess.run([DART, 'pub', 'get', '--no-example'], cwd=target, check=True)
    subprocess.run([DART, 'pub', 'get', '--no-example', '--enforce-lockfile'], cwd=target, check=True)
    locked = yaml.safe_load((target / 'pubspec.lock').read_text())['packages']
    for name in runtime + [support]:
        if locked[name]['source'] != 'git' or locked[name]['description']['resolved-ref'] != revision:
            raise SystemExit('SDK Git revision drift: ' + name)
    for name, package in locked.items():
        if package['source'] == 'hosted':
            expected = baseline[name]
            if any(package[key] != expected[key] for key in ('version', 'source', 'description')):
                raise SystemExit('External consumer dependency drift: ' + name)
    subprocess.run([DART, 'run', 'bin/main.dart'], cwd=target, check=True)
    subprocess.run([DART, 'test'], cwd=target, check=True)
    print(f'External Git consumer passed at {revision}; shared hosted dependencies match the ARX baseline.')
