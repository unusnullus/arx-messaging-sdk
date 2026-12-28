#!/usr/bin/env python3
"""Check an original ARX distribution file locally against its SDK release report."""

import argparse
import json
import os
import plistlib
import re
import subprocess
import sys
import tempfile
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import HTTPRedirectHandler, Request, build_opener
from zipfile import BadZipFile

from sdk_sources import PACKAGES, compare_record, git, validate_revision
from verify_packaged_signal import (
    PROFILES,
    file_sha,
    public_report,
    sdk_blob,
    verify,
    verify_macos_app,
    web_components,
    windows_components,
)

REPO = 'unusnullus/arx-messaging-sdk'
RELEASES = f'https://api.github.com/repos/{REPO}/releases'
DOWNLOADS = f'https://github.com/{REPO}/releases/download/'
ASSET_ORIGINS = (
    'https://release-assets.githubusercontent.com/',
    'https://objects.githubusercontent.com/',
    'https://github-releases.githubusercontent.com/',
)
HEADERS = {'User-Agent': 'ARX-Release-Verifier/1.0 (+https://github.com/unusnullus/arx-messaging-sdk)'}
PAGE_SIZE = 50
MAX_REPORT = 65536
SUFFIXES = {'.apk', '.aab', '.ipa', '.pkg', '.deb', '.zip'}


class Unavailable(Exception):
    """No matching record or required tool is available."""


class ReleaseRedirects(HTTPRedirectHandler):
    """Only a release attachment may redirect, once, to GitHub's file storage."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        if not req.full_url.startswith(DOWNLOADS) or not newurl.startswith(ASSET_ORIGINS):
            return None
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def unique_object(items):
    result = {}
    for key, value in items:
        if key in result:
            raise ValueError('Duplicate JSON field')
        result[key] = value
    return result


def read_json(stream, limit=MAX_REPORT):
    data = stream.read(limit + 1)
    if len(data) > limit:
        raise ValueError('Unexpected JSON size')
    return json.loads(data, object_pairs_hook=unique_object)


def github_json(url, limit=MAX_REPORT):
    if not url.startswith((RELEASES + '?', DOWNLOADS)):
        raise ValueError('Unexpected SDK release URL')
    try:
        with build_opener(ReleaseRedirects).open(Request(url, headers=HEADERS), timeout=20) as response:
            return read_json(response, limit)
    except HTTPError as error:
        error.close()
        raise Unavailable(f'GitHub returned HTTP {error.code}. Supply the matching JSON with --report.') from error
    except OSError as error:
        raise Unavailable('Cannot reach GitHub. Supply the matching JSON with --report.') from error


def find_report(digest):
    # Compare locally. No archive bytes, file names or hashes are sent to GitHub.
    # The Web version can repeat across releases, so never select by version alone.
    for page in range(1, 21):
        releases = github_json(f'{RELEASES}?per_page={PAGE_SIZE}&page={page}', 16 * 1024 * 1024)
        for release in releases:
            tag = release['tag_name']
            match = re.fullmatch(r'verification-(\d+\.\d+\.\d+)-build\.(\d+)', tag)
            if not match or release['draft'] or release['prerelease']:
                continue
            body = (release.get('body') or '').replace('\r\n', '\n')
            for section in body.split('\n## ')[1:]:
                profile = section.split('\n', 1)[0]
                if profile not in PROFILES or f'Archive SHA-256: `{digest}`' not in section.splitlines():
                    continue
                names = [
                    a['name']
                    for a in release['assets']
                    if a['name'].startswith(profile + '-')
                    and re.fullmatch(r'[a-z0-9-]+-\d+\.\d+\.\d+(?:-build\.\d+)?\.json', a['name'])
                ]
                if len(names) != 1:
                    raise Unavailable('Expected one JSON attachment for this distribution')
                report = github_json(f'{DOWNLOADS}{tag}/{names[0]}')
                version = report['version']
                if (
                    report['profile'] != profile
                    or names[0] != profile + '-' + version.replace('+', '-build.') + '.json'
                    or (profile != 'web' and version != '+'.join(match.groups()))
                ):
                    raise ValueError('Report does not match the release or distribution')
                return report
        if len(releases) < PAGE_SIZE:
            break
    raise Unavailable('No published report matches this file. Check the original download or supply --report.')


def validate_report(report):
    if not isinstance(report, dict) or type(report.get('schema_version')) is not int:
        raise ValueError('Missing report schema')
    if report['schema_version'] not in (1, 2):
        raise Unavailable('Unsupported report schema')
    if report != public_report(report):
        raise ValueError('Unexpected report fields or schema')


def live_web_file(relative):
    if relative not in ('version.json', 'arx_signal/arx_signal_web.js', 'arx_signal/arx_signal_web_bg.wasm'):
        raise ValueError('Unexpected Web component')
    url = 'https://app.arx.pro/' + relative
    limit = 8 * 1024 * 1024
    try:
        with build_opener(ReleaseRedirects).open(Request(url, headers=HEADERS), timeout=20) as response:
            data = response.read(limit + 1)
    except HTTPError as error:
        error.close()
        raise Unavailable(f'Web host returned HTTP {error.code}. Use a local copy instead.') from error
    except OSError as error:
        raise Unavailable('Cannot download the Web files. Use a local copy instead.') from error
    if len(data) > limit:
        raise ValueError('Web file exceeds size limit')
    return data


def selected_components(args):
    """Check selected installed files only. Never infer archive identity from them."""
    root = args.artifact.resolve() if args.artifact else None

    def read(relative):
        path = (root / relative).resolve(strict=True)
        if not path.is_relative_to(root) or not path.is_file() or path.stat().st_size > 128 * 1024 * 1024:
            raise ValueError('Invalid component path or size')
        return path.read_bytes()

    manifest = json.loads(sdk_blob(args.sdk, args.revision, 'prebuilt/manifest.json'))
    if args.profile == 'web':
        return web_components(args, manifest, live_web_file if args.web else read)
    if args.profile == 'windows-zip':
        return windows_components(args, manifest, read)
    if args.profile == 'macos-pkg':
        with tempfile.TemporaryDirectory() as temp:
            return verify_macos_app(args, manifest, Path(temp), root)
    raise Unavailable('Directory comparison supports Web, Windows and macOS')


def load_report(args, digest):
    if args.report:
        with args.report.open('rb') as stream:
            report = read_json(stream)
    elif digest:
        report = find_report(digest)
    else:
        raise Unavailable('Supply a release archive or --report with a distribution JSON')
    validate_report(report)
    for field, key in [('revision', 'sdk_revision'), ('version', 'version'), ('profile', 'profile')]:
        expected = getattr(args, field)
        if expected and expected != report[key]:
            raise ValueError(f'Unexpected {field} in report')
        setattr(args, field, report[key])
    if digest:
        if report['artifact_sha256'] != digest:
            raise ValueError('Archive SHA-256 differs from report')
        print('MATCH  Archive SHA-256 agrees with report')
    return report


def run(args):
    if args.web and (args.artifact or not args.report):
        raise ValueError('--web requires a Web JSON report and no local artifact')
    archive = args.artifact and args.artifact.is_file()
    if args.artifact and not args.artifact.is_dir() and (not archive or args.artifact.suffix not in SUFFIXES):
        raise Unavailable('Expected an original APK, AAB, IPA, PKG, DEB or ZIP file')
    report = None
    if args.component_only:
        if not (args.artifact and args.revision and args.profile and args.version):
            raise ValueError('Component-only mode requires a file or directory, --revision, --profile and --version')
        validate_revision(args.revision)
        if not re.fullmatch(r'\d+\.\d+\.\d+(?:\+\d+)?', args.version):
            raise ValueError('Invalid version')
    else:
        report = load_report(args, file_sha(args.artifact) if archive else None)

    if args.web and args.profile != 'web':
        raise ValueError('Expected a Web report')
    print(f'{PROFILES[args.profile]}  {args.version}  SDK {args.revision}')
    # Never fetch or run code from a supplied URL, archive or report.
    if subprocess.run(
        ['git', '--no-replace-objects', '-C', args.sdk, 'cat-file', '-e', args.revision + '^{commit}'],
        check=False,
        stderr=subprocess.DEVNULL,
    ).returncode:
        raise Unavailable('SDK commit unavailable. Fetch the SDK history and retry.')

    if args.artifact or args.web:
        if archive:
            actual = public_report(verify(args))
            if report:
                evidence = dict(report, schema_version=1)
                evidence.pop('sources', None)
                if actual != evidence:
                    raise ValueError('Recomputed component or archive evidence differs from report')
        else:
            libraries = selected_components(args)
            if report and libraries != report['libraries']:
                raise ValueError('Selected components differ from the report')
        print('MATCH  Signal components agree with SDK prebuilts')
    if report is None:
        print('PARTIAL  Component only. No archive or source report was checked.')
        return 2
    if 'sources' not in report:
        print('PARTIAL  Legacy report has no SDK package source digests.')
        return 2

    at_revision = git(args.sdk, 'rev-parse', 'HEAD').decode().strip() == args.revision
    compare_record(report['sources'], args.sdk, args.revision, check_checkout=at_revision)
    print('MATCH  SDK source files agree with the reported build inputs')
    for name in PACKAGES:
        print(f'  {name}  {report["sources"]["packages"][name]}')
    print('Dart code is compiled into ARX. These checks do not isolate it from the application.')
    if not archive:
        print('PARTIAL  No original release archive was checked.')
        return 2
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('artifact', type=Path, nargs='?', help='Original distribution archive or component directory')
    parser.add_argument('--web', action='store_true', help='With --report, check live JS and WASM from app.arx.pro')
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--report', type=Path, help='Use a local distribution JSON without contacting GitHub')
    mode.add_argument('--component-only', action='store_true', help='Compare packaged Signal without a report')
    parser.add_argument('--revision', help='Expected SDK commit from About')
    parser.add_argument('--profile', choices=PROFILES, help='Expected distribution')
    parser.add_argument('--version', help='Expected distribution version, including build number when present')
    parser.add_argument('--sdk', type=Path, default=Path(__file__).resolve().parents[1], help='SDK Git checkout')
    parser.add_argument('--android-home', default=os.environ.get('ANDROID_HOME') or os.environ.get('ANDROID_SDK_ROOT'))
    parser.add_argument('--linux-strip', default='strip', help='GNU strip for the target Linux architecture')
    parser.set_defaults(app_revision=None)
    args = parser.parse_args()
    if args.artifact:
        args.artifact = args.artifact.absolute()
    try:
        return run(args)
    except (Unavailable, FileNotFoundError) as error:
        print(f'UNAVAILABLE  {error}', file=sys.stderr)
        return 2
    except (
        BadZipFile,
        OSError,
        ValueError,
        KeyError,
        TypeError,
        AttributeError,
        plistlib.InvalidFileException,
        subprocess.CalledProcessError,
    ) as error:
        print(f'FAILED  {error}', file=sys.stderr)
        return 1


if __name__ == '__main__':
    sys.exit(main())
