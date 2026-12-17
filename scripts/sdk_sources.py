#!/usr/bin/env python3
"""Measure the SDK sources resolved by Pub, or reconstruct their digests from Git."""

import argparse
import hashlib
import io
import json
import re
import subprocess
from pathlib import Path
from urllib.parse import urljoin, urlsplit
from urllib.request import url2pathname

PACKAGES = ('pipe_log', 'comm_pipe', 'arx_signal_rust', 'signal_crypto', 'signal_secure_messenger')
SCHEME = 'arx-package-sources-v1'
ROOTS = ('lib', 'hook', 'rust/src', 'web/src', 'rust/.cargo', 'web/.cargo')
FILES = ('pubspec.yaml',) + tuple(
    f'{crate}/{name}'
    for crate in ('rust', 'web')
    for name in ('Cargo.toml', 'Cargo.lock', 'build.rs', 'rust-toolchain.toml')
)


def git(repo, *args, data=None):
    return subprocess.check_output(['git', '--no-replace-objects', '-C', repo, *args], input=data)


def validate_revision(revision):
    if not isinstance(revision, str) or not re.fullmatch('[0-9a-f]{40}', revision):
        raise ValueError('Expected the full SDK commit SHA')


def committed_files(repo, revision):
    validate_revision(revision)
    names = [f'packages/{package}/{path}' for package in PACKAGES for path in (*ROOTS, *FILES)]
    entries = git(repo, 'ls-tree', '-rz', revision, '--', *names).split(b'\0')[:-1]
    objects = []
    for entry in entries:
        metadata, raw_path = entry.split(b'\t', 1)
        mode, kind, oid = metadata.split()
        if kind != b'blob' or mode not in (b'100644', b'100755'):
            raise ValueError('Unexpected non-file in SDK sources')
        objects.append((raw_path.decode('utf-8'), oid))
    # One Git process for all files, including generated bindings. Do not check
    # out a revision or execute any scripts from the commit being inspected.
    ids = b''.join(oid + b'\n' for _, oid in objects)
    stream = io.BytesIO(git(repo, 'cat-file', '--batch', data=ids))
    result = {}
    for path, oid in objects:
        actual, kind, length = stream.readline().split()
        content = stream.read(int(length))
        if actual != oid or kind != b'blob' or len(content) != int(length) or stream.read(1) != b'\n':
            raise ValueError(f'Cannot read SDK object for {path}')
        result[path] = hashlib.sha256(content).digest()
    return result


def checkout_files(repo):
    result = {}
    for name in PACKAGES:
        base = repo / 'packages' / name
        for item in (*FILES, *ROOTS):
            root = base / item
            if root.resolve() != root:
                raise ValueError(f'Unexpected symlink in {name}/{item}')
            if not root.exists():
                continue
            if root.is_dir() != (item in ROOTS):
                raise ValueError(f'Invalid source path in {name}/{item}')
            for path in root.rglob('*') if root.is_dir() else [root]:
                if path.is_symlink():
                    raise ValueError(f'Unexpected symlink in {name}/{item}')
                if path.is_dir():
                    continue
                if not path.is_file():
                    raise ValueError(f'Unexpected source entry in {name}/{item}')
                result[path.relative_to(repo).as_posix()] = hashlib.sha256(path.read_bytes()).digest()
    return result


def source_record(repo, revision, *, check_checkout=False):
    repo = repo.resolve()
    files = committed_files(repo, revision)
    if check_checkout:
        if git(repo, 'rev-parse', 'HEAD').decode().strip() != revision:
            raise ValueError('Resolved checkout is at a different SDK revision')
        actual = checkout_files(repo)
        if actual != files:
            changed = next(path for path in sorted(actual.keys() | files.keys()) if actual.get(path) != files.get(path))
            raise ValueError(f'SDK source differs from the commit in {changed.split("/")[1]}')
    packages = {}
    for name in PACKAGES:
        prefix = f'packages/{name}/'
        paths = sorted(path for path in files if path.startswith(prefix))
        if prefix + 'pubspec.yaml' not in files or not any(p.startswith(prefix + 'lib/') for p in paths):
            raise ValueError(f'Incomplete SDK package {name}')
        digest = hashlib.sha256()
        for path in paths:
            digest.update(path[len(prefix) :].encode('utf-8') + b'\0' + files[path])
        packages[name] = digest.hexdigest()
    return {'scheme': SCHEME, 'sdk_revision': revision, 'packages': packages}


def check_record(record, revision):
    if not isinstance(record, dict) or set(record) != {'scheme', 'sdk_revision', 'packages'}:
        raise ValueError('Invalid SDK source record')
    if record['scheme'] != SCHEME or record['sdk_revision'] != revision:
        raise ValueError('Unexpected source scheme or SDK revision')
    packages = record['packages']
    if not isinstance(packages, dict) or set(packages) != set(PACKAGES):
        raise ValueError('Expected exactly five SDK runtime packages')
    for name, value in packages.items():
        if not isinstance(value, str) or not re.fullmatch('[0-9a-f]{64}', value):
            raise ValueError(f'Invalid source digest for {name}')


def compare_record(record, repo, revision, *, check_checkout=False):
    check_record(record, revision)
    expected = source_record(repo, revision, check_checkout=check_checkout)
    for name in PACKAGES:
        if record['packages'][name] != expected['packages'][name]:
            raise ValueError(f'Source digest mismatch for {name}')


def resolved_sources(config, repo, revision):
    """Run on the actual Pub checkout immediately before the host build."""
    repo = repo.resolve()
    entries = json.loads(config.read_bytes())['packages']
    for name in PACKAGES:
        matches = [p for p in entries if p['name'] == name]
        if len(matches) != 1 or matches[0].get('packageUri') != 'lib/':
            raise ValueError(f'Expected one lib/ package entry for {name}')
        location = urlsplit(urljoin(config.resolve().as_uri(), matches[0]['rootUri']))
        if (
            location.scheme != 'file'
            or location.netloc
            or location.query
            or location.fragment
            or Path(url2pathname(location.path)).resolve() != repo / 'packages' / name
        ):
            raise ValueError(f'Unexpected resolved package path for {name}')
    return source_record(repo, revision, check_checkout=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--sdk', type=Path, required=True)
    parser.add_argument('--revision', required=True)
    parser.add_argument('--package-config', type=Path, required=True)
    args = parser.parse_args()
    try:
        record = resolved_sources(args.package_config, args.sdk, args.revision)
    except (OSError, ValueError, KeyError, TypeError, subprocess.CalledProcessError) as error:
        parser.exit(1, f'SDK source verification failed: {error}\n')
    print(json.dumps(record, indent=2))
