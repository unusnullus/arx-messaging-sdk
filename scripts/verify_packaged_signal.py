#!/usr/bin/env python3
"""Compare packaged Flutter Signal components with binaries at one SDK commit."""

import argparse
import hashlib
import json
import os
import plistlib
import re
import struct
import subprocess
import tempfile
from pathlib import Path
from zipfile import BadZipFile, ZipFile

from sdk_sources import check_record, compare_record, git, validate_revision

ANDROID_TARGETS = {
    'arm64-v8a': ('android_arm64', 'aarch64-linux-android'),
    'armeabi-v7a': ('android_arm', 'armv7-linux-androideabi'),
    'x86_64': ('android_x64', 'x86_64-linux-android'),
}
PROFILES = {
    'play-aab': 'Android · Google Play bundle',
    'website-aab': 'Android · Website bundle',
    'website-apk': 'Android · Website APK',
    'standard-arm64': 'Android · Direct APK (arm64)',
    'graphene-arm64': 'GrapheneOS · Direct APK (arm64)',
    'ios': 'iOS · IPA',
    'web': 'Web · site bundle',
    'windows-zip': 'Windows · portable ZIP',
    'linux-deb-x64': 'Linux · x64 DEB',
    'linux-deb-arm64': 'Linux · arm64 DEB',
    'macos-pkg': 'macOS · App Store package',
}
LIBRARY = 'libarx_signal_rust.so'
FRAMEWORK = 'arx_signal_rust.framework/arx_signal_rust'
SOURCE_URL = 'https://github.com/unusnullus/arx-messaging-sdk/tree/'


def sha(data):
    return hashlib.sha256(data).hexdigest()


def file_sha(path):
    digest = hashlib.sha256()
    with path.open('rb') as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b''):
            digest.update(chunk)
    return digest.hexdigest()


def member(archive, name):
    if archive.namelist().count(name) != 1:
        raise ValueError(f'Expected one archive member {name}')
    if archive.getinfo(name).file_size > 128 * 1024 * 1024:
        raise ValueError('Unexpectedly large component in archive')
    return archive.read(name)


def sdk_blob(repo, revision, path):
    return git(repo, 'cat-file', 'blob', f'{revision}:packages/arx_signal_rust/{path}')


def sdk_library(args, manifest, target):
    entry = manifest['native'][target]
    data = sdk_blob(args.sdk, args.revision, entry['path'])
    if sha(data) != entry['sha256']:
        raise ValueError(f'{target}: SDK binary differs from its committed manifest')
    return entry, data


def check_loader(assets, platform, entry, library):
    key = 'package:arx_signal_rust/' + entry['asset_name']
    if assets[platform].get(key) != ['absolute', library]:
        raise ValueError(f'{platform}: NativeAssetsManifest does not select {library}')


def android_identity(archive, path, temp, aapt):
    # aapt2 accepts protobuf APKs. An AAB stores the same manifest and resource
    # table under its base module rather than at the root.
    if path.suffix == '.aab':
        path = temp / 'base.apk'
        with ZipFile(path, 'w') as base:
            base.writestr('AndroidManifest.xml', member(archive, 'base/manifest/AndroidManifest.xml'))
            base.writestr('resources.pb', member(archive, 'base/resources.pb'))
    else:
        member(archive, 'AndroidManifest.xml')
    output = subprocess.check_output([aapt, 'dump', 'badging', path], text=True)
    match = re.search(r"^package: name='([^']+)' versionCode='(\d+)' versionName='([^']+)'", output, re.MULTILINE)
    if not match:
        raise ValueError('Cannot read package identity with aapt2')
    package, code, version = match.groups()
    return package, f'{version}+{code}'


def verify_android(args, archive, manifest, temp):
    if not args.android_home:
        raise FileNotFoundError('Set ANDROID_HOME or supply --android-home')
    home = Path(args.android_home)
    ndk = manifest['android_ndk']
    if not re.fullmatch(r'[0-9]+[.][0-9]+[.][0-9]+', ndk):
        raise ValueError('Invalid SDK Android NDK version')
    exe = '.exe' if os.name == 'nt' else ''
    tools = list((home / 'ndk' / ndk).glob(f'toolchains/llvm/prebuilt/*/bin/llvm-strip{exe}'))
    if len(tools) != 1:
        raise FileNotFoundError(f'Install Android NDK {ndk} for this host')
    package, version = android_identity(archive, args.artifact, temp, home / f'build-tools/35.0.0/aapt2{exe}')
    prefix = 'base/' if args.artifact.suffix == '.aab' else ''
    platforms = ['arm64-v8a'] if args.profile.endswith('-arm64') else list(ANDROID_TARGETS)
    paths = {abi: f'{prefix}lib/{abi}/{LIBRARY}' for abi in platforms}
    packaged = [n for n in archive.namelist() if n.rsplit('/', 1)[-1] == LIBRARY]
    if sorted(packaged) != sorted(paths.values()):
        raise ValueError(f'Unexpected packaged Signal libraries: {packaged}')
    assets = json.loads(member(archive, prefix + 'assets/flutter_assets/NativeAssetsManifest.json'))['native-assets']
    if set(assets) != {ANDROID_TARGETS[abi][0] for abi in platforms}:
        raise ValueError('Unexpected Android targets in NativeAssetsManifest')
    results = []
    for abi, path in paths.items():
        platform, triple = ANDROID_TARGETS[abi]
        entry, source = sdk_library(args, manifest, triple)
        check_loader(assets, platform, entry, LIBRARY)
        shipped = sha(member(archive, path))
        expected = temp / LIBRARY
        expected.write_bytes(source)
        method = 'byte-for-byte'
        if shipped != entry['sha256']:
            subprocess.run([tools[0], '--strip-unneeded', expected], check=True)
            method = 'ndk-llvm-strip-unneeded'
        if file_sha(expected) != shipped:
            raise ValueError(f'{path}: packaged bytes differ from SDK {args.revision}')
        results.append(
            {
                'target': triple,
                'path': path,
                'sdk_path': entry['path'],
                'sdk_sha256': entry['sha256'],
                'packaged_sha256': shipped,
                'method': method,
                'android_ndk': ndk,
            }
        )
    return package, version, results


def normalized_framework(data, path, reference, arch):
    path.write_bytes(data)
    if subprocess.check_output(['xcrun', 'lipo', '-archs', path], text=True).strip() != arch:
        raise ValueError(f'Expected exactly one {arch} slice')
    if data[:4] in (bytes.fromhex('cafebabe'), bytes.fromhex('cafebabf')):
        thin = path.with_suffix('.thin')
        subprocess.run(['xcrun', 'lipo', path, '-thin', arch, '-output', thin], check=True)
        thin.replace(path)
    if reference:
        # Stripping first can leave trailing __LINKEDIT padding that install_name_tool rejects.
        subprocess.run(['xcrun', 'install_name_tool', '-id', '@rpath/' + FRAMEWORK, path], check=True)
    subprocess.run(['codesign', '--remove-signature', path], check=True)
    # Apply the same signature to both temporary files. This also recomputes
    # signature-related __LINKEDIT sizes. Keep the shipped install name intact.
    subprocess.run(
        ['codesign', '--force', '--sign', '-', '-i', 'arx_signal_rust', '--timestamp=none', path], check=True
    )
    return file_sha(path)


def verify_ios(args, archive, manifest, temp):
    plists = [n for n in archive.namelist() if re.fullmatch(r'Payload/[^/]+\.app/Info\.plist', n)]
    if len(plists) != 1:
        raise ValueError('Expected one iOS application')
    info = plistlib.loads(member(archive, plists[0]))
    frameworks = plists[0].removesuffix('Info.plist') + 'Frameworks/'
    path = frameworks + FRAMEWORK
    shipped = member(archive, path)
    entry, source = sdk_library(args, manifest, 'aarch64-apple-ios')
    assets = json.loads(member(archive, frameworks + 'App.framework/flutter_assets/NativeAssetsManifest.json'))
    check_loader(assets['native-assets'], 'ios_arm64', entry, FRAMEWORK)
    expected = normalized_framework(source, temp / 'sdk', reference=True, arch='arm64')
    if normalized_framework(shipped, temp / 'shipped', reference=False, arch='arm64') != expected:
        raise ValueError(f'{path}: normalized arm64 framework differs from SDK {args.revision}')
    result = {
        'target': 'aarch64-apple-ios',
        'path': path,
        'sdk_path': entry['path'],
        'sdk_sha256': entry['sha256'],
        'packaged_sha256': sha(shipped),
        'normalized_sha256': expected,
        'method': 'arm64-framework-adhoc-signature',
    }
    return info['CFBundleIdentifier'], f'{info["CFBundleShortVersionString"]}+{info["CFBundleVersion"]}', [result]


def verify_macos_app(args, manifest, temp, app):
    def inside(relative):
        path = (app / relative).resolve(strict=True)
        if not path.is_relative_to(app.resolve()):
            raise ValueError('Framework path escapes the application')
        return path

    info = plistlib.loads(inside('Contents/Info.plist').read_bytes())
    if (info['CFBundleIdentifier'], f'{info["CFBundleShortVersionString"]}+{info["CFBundleVersion"]}') != (
        'com.arx.pro',
        args.version,
    ):
        raise ValueError('Unexpected macOS application identity')
    frameworks = 'Contents/Frameworks/'
    assets = json.loads(
        inside(frameworks + 'App.framework/Resources/flutter_assets/NativeAssetsManifest.json').read_bytes()
    )['native-assets']
    binary = inside(frameworks + FRAMEWORK)
    if set(subprocess.check_output(['xcrun', 'lipo', '-archs', binary], text=True).split()) != {'arm64', 'x86_64'}:
        raise ValueError('Expected both macOS release architectures')
    results = []
    for arch, platform, triple in [
        ('arm64', 'macos_arm64', 'aarch64-apple-darwin'),
        ('x86_64', 'macos_x64', 'x86_64-apple-darwin'),
    ]:
        entry, source = sdk_library(args, manifest, triple)
        check_loader(assets, platform, entry, FRAMEWORK)
        thin = temp / arch
        subprocess.run(['xcrun', 'lipo', binary, '-thin', arch, '-output', thin], check=True)
        shipped = thin.read_bytes()
        expected = normalized_framework(source, temp / 'sdk', True, arch)
        if normalized_framework(shipped, temp / 'packaged', False, arch) != expected:
            raise ValueError(f'{arch}: normalized macOS framework differs')
        results.append(
            {
                'target': triple,
                'method': 'macos-framework-adhoc-signature',
                'normalized_sha256': expected,
                'sdk_sha256': entry['sha256'],
                'packaged_sha256': sha(shipped),
            }
        )
    return results


def verify_macos(args, manifest, temp):
    expanded = temp / 'expanded'
    subprocess.run(['pkgutil', '--expand-full', args.artifact, expanded], check=True)
    apps = list(expanded.glob('*/Payload/*.app'))
    if (
        len(apps) != 1
        or apps[0].name != 'ARX.app'
        or apps[0].is_symlink()
        or not apps[0].resolve().is_relative_to(expanded.resolve())
    ):
        raise ValueError('Expected one ARX.app in the macOS package')
    return verify_macos_app(args, manifest, temp, apps[0])


def compare_desktop(args, manifest, target, platform, assets, data, temp):
    entry, expected = sdk_library(args, manifest, target)
    check_loader(assets, platform, entry, entry['filename'])
    method = 'byte-for-byte'
    if platform.startswith('linux_') and sha(data) != entry['sha256']:
        reference = temp / 'reference.so'
        reference.write_bytes(expected)
        subprocess.run([args.linux_strip, '--strip-unneeded', reference], check=True)
        expected = reference.read_bytes()
        method = 'gnu-strip-unneeded'
    if data != expected:
        raise ValueError(f'{target}: packaged bytes differ from SDK {args.revision}')
    return {'target': target, 'method': method, 'sdk_sha256': entry['sha256'], 'packaged_sha256': sha(data)}


def verify_linux(args, manifest, temp):
    # bsdtar reads Debian ar members and their zstd-compressed tar streams.
    def extract(archive, path):
        names = subprocess.check_output(['bsdtar', '-tf', archive], text=True).splitlines()
        if names.count(path) != 1:
            raise ValueError(f'Expected one archive member {path}')
        return subprocess.check_output(['bsdtar', '-xOf', archive, path])

    control = temp / 'control.tar.zst'
    control.write_bytes(extract(args.artifact, control.name))
    metadata = extract(control, './control').decode()
    arch = 'amd64' if args.profile.endswith('x64') else 'arm64'
    for field, value in [('Package', 'arx'), ('Version', args.version.replace('+', '-')), ('Architecture', arch)]:
        if re.findall(f'^{field}: (.+)$', metadata, re.MULTILINE) != [value]:
            raise ValueError(f'Unexpected Debian {field}')
    payload = temp / 'data.tar.zst'
    payload.write_bytes(extract(args.artifact, payload.name))
    root = './opt/arx/'
    assets = json.loads(extract(payload, root + 'data/flutter_assets/NativeAssetsManifest.json'))['native-assets']
    triple = ('x86_64' if arch == 'amd64' else 'aarch64') + '-unknown-linux-gnu'
    platform = 'linux_' + ('x64' if arch == 'amd64' else arch)
    library = compare_desktop(args, manifest, triple, platform, assets, extract(payload, root + 'lib/' + LIBRARY), temp)
    return [library]


def windows_version(data):
    # VS_VERSIONINFO contains a UTF-16 key, alignment padding, then a
    # VS_FIXEDFILEINFO with the file and product version in four WORDs.
    key = 'VS_VERSION_INFO\0'.encode('utf-16-le')
    versions = []
    for match in re.finditer(key, data):
        start = match.start() - 6
        offset = (match.end() + 3) & ~3
        if start < 0 or offset + 52 > len(data):
            continue
        length, value_length, kind = struct.unpack_from('<3H', data, start)
        if (value_length, kind) != (52, 0) or start + length > len(data):
            continue
        signature, structure, file_hi, file_lo, product_hi, product_lo = struct.unpack_from('<6I', data, offset)
        if (signature, structure, file_hi, file_lo) == (0xFEEF04BD, 0x10000, product_hi, product_lo):
            versions.append(f'{file_hi >> 16}.{file_hi & 0xFFFF}.{file_lo >> 16}+{file_lo & 0xFFFF}')
    if len(versions) != 1:
        raise ValueError('Expected one Windows application version resource')
    return versions[0]


def verify_windows(args, archive, manifest):
    root = f'arx-messenger-windows-x64-{args.version}/'

    # Compress-Archive on Windows may store backslashes in member names.
    def at(path):
        options = [n for n in archive.namelist() if n.replace(chr(92), '/') == root + path]
        if len(options) != 1:
            raise ValueError(f'Expected one Windows bundle member {path}')
        return member(archive, options[0])

    if not any(line.endswith('version ' + args.version) for line in at('README.txt').decode('utf-8-sig').splitlines()):
        raise ValueError('Unexpected Windows release version')
    return windows_components(args, manifest, lambda path: at('arx-messenger/' + path))


def windows_components(args, manifest, read):
    if windows_version(read('arx_pro.exe')) != args.version:
        raise ValueError('Unexpected Windows executable version')
    assets = json.loads(read('data/flutter_assets/NativeAssetsManifest.json'))['native-assets']
    return [
        compare_desktop(
            args, manifest, 'x86_64-pc-windows-msvc', 'windows_x64', assets, read('arx_signal_rust.dll'), None
        )
    ]


def web_components(args, manifest, read):
    identity = json.loads(read('version.json'))
    version = identity['version']
    if identity.get('build_number'):
        version += '+' + identity['build_number']
    if identity['package_name'] != 'arx_web' or version != args.version:
        raise ValueError('Unexpected Web build identity')
    results = []
    for name in ('arx_signal_web.js', 'arx_signal_web_bg.wasm'):
        expected = sdk_blob(args.sdk, args.revision, 'lib/src/web/pkg/' + name)
        data = read('arx_signal/' + name)
        if sha(expected) != manifest['web'][name] or data != expected:
            raise ValueError(f'{name}: packaged bytes or SDK manifest differ')
        results.append(
            {'target': name, 'method': 'byte-for-byte', 'sdk_sha256': sha(expected), 'packaged_sha256': sha(data)}
        )
    return results


def verify(args):
    validate_revision(args.revision)
    if args.app_revision is not None and not re.fullmatch('[0-9a-f]{40}', args.app_revision):
        raise ValueError('Expected full application commit SHA')
    suffixes = {
        'ios': '.ipa',
        'play-aab': '.aab',
        'website-aab': '.aab',
        'web': '.zip',
        'windows-zip': '.zip',
        'linux-deb-x64': '.deb',
        'linux-deb-arm64': '.deb',
        'macos-pkg': '.pkg',
    }
    expected_suffix = suffixes.get(args.profile, '.apk')
    if args.artifact.suffix != expected_suffix:
        raise ValueError(f'{args.profile} requires {expected_suffix}')
    manifest = json.loads(sdk_blob(args.sdk, args.revision, 'prebuilt/manifest.json'))
    version = args.version
    package = 'com.arx.pro'
    with tempfile.TemporaryDirectory() as temporary:
        temp = Path(temporary)
        if args.profile.startswith('linux-deb-'):
            libraries = verify_linux(args, manifest, temp)
        elif args.profile == 'macos-pkg':
            libraries = verify_macos(args, manifest, temp)
        else:
            with ZipFile(args.artifact) as archive:
                if args.profile == 'web':
                    package = 'arx_web'
                    libraries = web_components(args, manifest, lambda path: member(archive, path))
                elif args.profile == 'windows-zip':
                    libraries = verify_windows(args, archive, manifest)
                else:
                    compare = verify_ios if args.profile == 'ios' else verify_android
                    package, version, libraries = compare(args, archive, manifest, temp)
                    expected = 'com.arx.pro.graphene' if args.profile == 'graphene-arm64' else 'com.arx.pro'
                    if (package, version) != (expected, args.version):
                        raise ValueError(f'Expected {expected} {args.version}, found {package} {version}')
    return {
        'schema_version': 1,
        'package': package,
        'version': version,
        'profile': args.profile,
        'app_revision': args.app_revision,
        'sdk_revision': args.revision,
        'sdk_source': SOURCE_URL + args.revision,
        'artifact': args.artifact.name,
        'artifact_sha256': file_sha(args.artifact),
        'libraries': libraries,
    }


def comparison_description(report):
    profile = report['profile']
    if profile in ('ios', 'macos-pkg'):
        return 'The framework slices matched after normalizing install names and signatures.'
    if profile == 'web':
        return 'The JavaScript loader and WebAssembly module both matched byte for byte.'
    if profile == 'windows-zip':
        return 'The packaged Signal DLL matched byte for byte.'
    if profile.startswith('linux-deb-'):
        return 'The packaged shared library matched after accounting for symbol stripping.'
    return 'The libraries matched after accounting for Android packaging.'


def release_summary(report):
    architectures = ', '.join(item['target'] for item in report['libraries'])
    comparison = comparison_description(report)
    return (
        f'## ARX {report["version"]} · {report["profile"]}\n\n'
        f'The packaged Rust Signal bridge matched the [SDK at commit '
        f'`{report["sdk_revision"][:12]}`]({report["sdk_source"]}).\n\n'
        f'{comparison} Checked components or targets: {architectures}.\n\n'
        f'SHA-256 of the complete download: `{report["artifact_sha256"]}`.\n\n'
        'See report.json for the component digests and VERIFICATION.md to repeat the check.\n'
    )


def public_report(report):
    """Project a successful in-memory comparison onto the public release fields."""
    profile = report['profile']
    revision = report['sdk_revision']
    build = r'(?:\+[0-9]+)?' if profile == 'web' else r'\+[0-9]+'
    if profile not in PROFILES or not re.fullmatch(r'[0-9]+\.[0-9]+\.[0-9]+' + build, report['version']):
        raise ValueError('Invalid public release identity')
    validate_revision(revision)

    def digest(value):
        if not re.fullmatch(r'[a-f0-9]{64}', value):
            raise ValueError('Invalid public SHA-256 digest')
        return value

    libraries = []
    if profile in ('ios', 'macos-pkg'):
        ios = profile == 'ios'
        targets = {'aarch64-apple-ios'} if ios else {'aarch64-apple-darwin', 'x86_64-apple-darwin'}
        methods = {'arm64-framework-adhoc-signature' if ios else 'macos-framework-adhoc-signature'}
    elif profile.startswith('linux-deb-'):
        targets = {'x86_64-unknown-linux-gnu' if profile.endswith('-x64') else 'aarch64-unknown-linux-gnu'}
        methods = {'byte-for-byte', 'gnu-strip-unneeded'}
    elif profile in ('web', 'windows-zip'):
        targets = {'arx_signal_web.js', 'arx_signal_web_bg.wasm'} if profile == 'web' else {'x86_64-pc-windows-msvc'}
        methods = {'byte-for-byte'}
    else:
        targets = (
            {'aarch64-linux-android'}
            if profile.endswith('-arm64')
            else {triple for _, triple in ANDROID_TARGETS.values()}
        )
        methods = {'byte-for-byte', 'ndk-llvm-strip-unneeded'}
    if sorted(item['target'] for item in report['libraries']) != sorted(targets):
        raise ValueError('Unexpected set of comparison targets')
    for library in report['libraries']:
        if library['method'] not in methods:
            raise ValueError('Unexpected comparison method for distribution')
        if library['method'] == 'byte-for-byte' and library['sdk_sha256'] != library['packaged_sha256']:
            raise ValueError('Inconsistent byte-for-byte comparison')
        item = {
            'target': library['target'],
            'method': library['method'],
            'sdk_sha256': digest(library['sdk_sha256']),
            'packaged_sha256': digest(library['packaged_sha256']),
        }
        if library['method'].endswith('framework-adhoc-signature'):
            item['normalized_sha256'] = digest(library['normalized_sha256'])
        libraries.append(item)
    clean = {
        'schema_version': 1,
        'version': report['version'],
        'profile': profile,
        'sdk_revision': revision,
        'sdk_source': SOURCE_URL + revision,
        'artifact_sha256': digest(report['artifact_sha256']),
        'component': 'arx_signal_rust',
        'result': 'matched',
        'libraries': libraries,
    }
    if 'sources' in report:
        check_record(report['sources'], revision)
        clean.update(schema_version=2, sources=report['sources'])
    return clean


def write_public_report(report, directory):
    public = public_report(report)
    if directory.exists():
        raise ValueError('Choose a new directory for the public report')
    with tempfile.TemporaryDirectory(dir=directory.parent) as temp:
        # A completed directory is nonempty, so even concurrent writers cannot replace it.
        stage = Path(temp) / 'public'
        stage.mkdir()
        (stage / 'report.json').write_text(json.dumps(public, indent=2) + '\n', encoding='utf-8')
        architectures = ', '.join(item['target'] for item in public['libraries'])
        method = comparison_description(public)
        name, _, build = public['version'].partition('+')
        display = f'{name} ({build})' if build else name
        summary = (
            f'# ARX {display} · {PROFILES[public["profile"]]}\n\n'
            f'The packaged Rust Signal bridge matched the [Messaging SDK at '
            f'`{public["sdk_revision"][:12]}`]({public["sdk_source"]}).\n\n'
            f'{method} Checked components or targets: {architectures}.\n\n'
            f'SHA-256 of the verified archive: `{public["artifact_sha256"]}`.\n\n'
            'To check a direct download, calculate its SHA-256 and compare it with the value above. '
            'App stores may repackage or re-sign the archive. '
            'For detailed checksums, download the JSON attachment for this distribution from Assets.\n'
        )
        if 'sources' in public:
            summary += (
                '\nThe build recorded five SDK package source digests in the JSON file. '
                'These describe build inputs. The compiled Dart code is part of the application.\n'
            )
        (stage / 'verification.md').write_text(summary, encoding='utf-8')
        stage.rename(directory)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('artifact', type=Path)
    parser.add_argument('--sdk', required=True, type=Path, help='Local SDK Git repository containing the pinned commit')
    parser.add_argument('--revision', required=True, help='Expected SDK commit')
    parser.add_argument('--app-revision', help='ARX commit for the private build record')
    parser.add_argument(
        '--internal-output',
        action='store_true',
        help='Include the application commit, file name and build metadata on stdout for private CI only',
    )
    parser.add_argument('--version', required=True, help='Expected app version+build')
    parser.add_argument('--profile', choices=PROFILES, required=True)
    parser.add_argument('--android-home', default=os.environ.get('ANDROID_HOME') or os.environ.get('ANDROID_SDK_ROOT'))
    parser.add_argument('--linux-strip', default='strip', help='GNU strip for the target ELF architecture')
    parser.add_argument('--source-record', type=Path, help='Pre-build output from sdk_sources.py for a v2 report')
    parser.add_argument('--summary', type=Path, help='Also write a human-readable release card')
    parser.add_argument('--public-report-dir', type=Path, help='Write public JSON and Markdown into a new directory')
    args = parser.parse_args()
    if args.internal_output and not args.app_revision:
        parser.error('--internal-output requires --app-revision')
    try:
        report = verify(args)
        if args.source_record:
            record = json.loads(args.source_record.read_bytes())
            compare_record(record, args.sdk, args.revision)
            report.update(schema_version=2, sources=record)
        if args.public_report_dir:
            write_public_report(report, args.public_report_dir)
        if args.summary:
            args.summary.write_text(release_summary(report), encoding='utf-8')
        print(json.dumps(report if args.internal_output else public_report(report), indent=2))
    except (BadZipFile, OSError, ValueError, KeyError, TypeError, subprocess.CalledProcessError) as error:
        parser.exit(1, f'Signal artifact verification failed: {error}\n')


if __name__ == '__main__':
    main()
