"""Produce private SDK assets with the pinned source builder, or assemble verified shards."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import shutil
import subprocess
import struct
import tempfile

PACKAGE = Path(__file__).resolve().parents[1]
WEB_FILES = ('arx_signal_web.js', 'arx_signal_web_bg.wasm')
NDK = '28.2.13676358'
ASSET = 'package:arx_signal_rust/src/rust/frb_generated.io.dart'
TARGETS = {
    'aarch64-apple-darwin': ('macos', 'arm64'),
    'x86_64-apple-darwin': ('macos', 'x64'),
    'aarch64-apple-ios': ('ios', 'arm64'),
    'aarch64-apple-ios-sim': ('ios', 'arm64'),
    'x86_64-apple-ios': ('ios', 'x64'),
    'aarch64-linux-android': ('android', 'arm64'),
    'armv7-linux-androideabi': ('android', 'arm'),
    'x86_64-linux-android': ('android', 'x64'),
    'aarch64-unknown-linux-gnu': ('linux', 'arm64'),
    'x86_64-unknown-linux-gnu': ('linux', 'x64'),
    'x86_64-pc-windows-msvc': ('windows', 'x64'),
}
FLOORS = {'macos': '12.0', 'ios': '16.4', 'windows': '10.0.17763', 'linux': 'glibc 2.39', 'android': 'API 24'}


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def fingerprint():
    inputs = []
    for directory in ('rust', 'web', 'lib/src/rust'):
        for root, dirs, files in os.walk(PACKAGE / directory):
            if Path(root) == PACKAGE / directory and 'target' in dirs:
                dirs.remove('target')
            inputs.extend((Path(root) / f).relative_to(PACKAGE).as_posix() for f in files)
    return hashlib.sha256(''.join(f'{digest(PACKAGE / p)}  {p}\n' for p in sorted(inputs)).encode()).hexdigest()


def dump(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes((json.dumps(value, indent=2, sort_keys=True) + '\n').encode())


def host_targets():
    system, arch = platform.system(), platform.machine().lower()
    if system == 'Darwin':
        return [t for t in TARGETS if 'apple' in t]
    if system == 'Windows':
        return ['x86_64-pc-windows-msvc']
    if system == 'Linux' and arch in ('aarch64', 'arm64'):
        return ['aarch64-unknown-linux-gnu']
    if system == 'Linux' and arch == 'x86_64':
        return ['x86_64-unknown-linux-gnu', *(t for t in TARGETS if 'android' in t), 'web']
    raise SystemExit(f'Unsupported producer {system}/{arch}')


def run(args, **kwargs):
    subprocess.run([str(arg) for arg in args], check=True, **kwargs)


def build(target, stage):
    if target not in host_targets():
        raise SystemExit(f'{target} must be refreshed by its designated producer')
    sdk_hash = fingerprint()
    out = stage / target
    out.mkdir(parents=True, exist_ok=True)
    # The upstream builder logs its environment. Pass build tools, never the
    # Actions runtime, checkout credentials, SSH agent or arbitrary user env.
    build_vars = {'PATH', 'HOME', 'USERPROFILE', 'SYSTEMDRIVE', 'SYSTEMROOT', 'WINDIR', 'PROGRAMDATA',
                  'LOCALAPPDATA', 'APPDATA', 'TEMP', 'TMP', 'TMPDIR', 'COMSPEC', 'PATHEXT', 'LANG',
                  'CARGO_HOME', 'RUSTUP_HOME', 'ANDROID_HOME', 'SDKROOT', 'DEVELOPER_DIR',
                  'PROGRAMFILES', 'PROGRAMFILES(X86)', 'PROGRAMW6432', 'INCLUDE', 'LIB', 'LIBPATH',
                  'VCTOOLSINSTALLDIR', 'VSINSTALLDIR', 'WINDOWSSDKDIR', 'GITHUB_ACTIONS', 'PUB_CACHE'}
    env = {k:v for k,v in os.environ.items() if k.upper() in build_vars}
    env.update(RUSTUP_TOOLCHAIN='1.96.0', ARX_SIGNAL_RUST_BUILD_FROM_SOURCE='1')
    cargo_home = Path(env.get('CARGO_HOME', Path.home() / '.cargo')).resolve()
    flags = [f'--remap-path-prefix={PACKAGE}=/arx', f'--remap-path-prefix={cargo_home}=/cargo']
    if target == 'web':
        run(['bash', 'tool/build_web.sh'], cwd=PACKAGE, env=env)
        for name in WEB_FILES:
            shutil.copyfile(PACKAGE / 'lib/src/web/pkg' / name, out / name)
        dump(out / 'entry.json', {'source_sha256': sdk_hash, 'web': {n: digest(out / n) for n in WEB_FILES}})
        return
    os_name, arch = TARGETS[target]
    config = {'target_os': os_name, 'target_architecture': arch, 'link_mode_preference': 'dynamic'}
    if os_name in ('ios', 'macos'):
        # The linker otherwise embeds the CI checkout and hook cache location.
        flags.extend(['-Clink-arg=-Wl,-install_name,@rpath/libarx_signal_rust.dylib',
                      '-Clink-arg=-Wl,-headerpad,1000'])
    if os_name == 'android':
        ndk = Path(env['ANDROID_HOME']) / 'ndk' / NDK
        tools = ndk / 'toolchains/llvm/prebuilt/linux-x86_64/bin'
        if not (tools / 'clang').is_file() or NDK not in (ndk / 'source.properties').read_text():
            raise SystemExit(f'Android NDK {NDK} required')
        config.update(android={'target_ndk_api': 24}, c_compiler={k: str(tools / v) for k, v in [('cc','clang'), ('ar','llvm-ar'), ('ld','ld.lld')]})
        flags.append('-Clink-arg=-Wl,-z,max-page-size=16384')
        env['ANDROID_PLATFORM'] = 'android-24'
    elif os_name == 'ios':
        config['ios'] = {'target_sdk': 'iphoneos' if target == 'aarch64-apple-ios' else 'iphonesimulator', 'target_version': 16}
        env['IPHONEOS_DEPLOYMENT_TARGET'] = FLOORS['ios']
    elif os_name == 'macos':
        config['macos'] = {'target_version': 12}
        env['MACOSX_DEPLOYMENT_TARGET'] = FLOORS['macos']
    elif os_name == 'windows':
        flags.extend(['-Clink-arg=/Brepro', '-Clink-arg=/PDBALTPATH:%_PDB%'])
    env['CARGO_ENCODED_RUSTFLAGS'] = '\x1f'.join(flags)
    dart = shutil.which('dart')
    if not dart:
        raise SystemExit('Dart 3.11.4 is required')
    if Path(dart).suffix.lower() == '.exe':
        dart = str(Path(dart).with_suffix('.exe'))
    work = PACKAGE / '.dart_tool/prebuilt-build' / target
    work.mkdir(parents=True, exist_ok=True)
    hook_output = work / 'output.json'
    hook_input = {'assets': {}, 'config': {'build_asset_types': ['code_assets/code'], 'extensions': {'code_assets': config}, 'linking_enabled': False},
                  'out_dir_shared': str(work / 'shared') + os.sep, 'out_file': str(hook_output),
                  'package_name': 'arx_signal_rust', 'package_root': str(PACKAGE) + os.sep, 'user_defines': {}}
    dump(work / 'input.json', hook_input)
    run([dart, f'--packages={PACKAGE.parents[1] / ".dart_tool/package_config.json"}', 'hook/build.dart', f'--config={work / "input.json"}'], cwd=PACKAGE, env=env)
    asset, = json.loads(hook_output.read_text())['assets']
    info = asset['encoding']
    if asset['type'] != 'code_assets/code' or info['id'] != ASSET:
        raise SystemExit(f'Unexpected builder output for {target}')
    binary = Path(info['file'])
    if binary.stat().st_size >= 100 * 1024 * 1024:
        raise SystemExit(f'{target}: artifact exceeds Git file budget')
    shutil.copyfile(binary, out / binary.name)
    if os_name == 'android':
        headers = subprocess.check_output([tools / 'llvm-readelf', '-lW', binary], text=True)
        alignments = [int(line.split()[-1], 0) for line in headers.splitlines() if line.lstrip().startswith('LOAD ')]
        if not alignments or min(alignments) < 16384:
            raise SystemExit(f'{target}: PT_LOAD is not 16 KiB aligned')
    elif os_name in ('ios', 'macos'):
        headers = subprocess.check_output(['xcrun', 'vtool', '-show-build', binary], text=True)
        expected = 'MACOS' if os_name == 'macos' else ('IOS' if target == 'aarch64-apple-ios' else 'IOSSIMULATOR')
        if not re.search(rf'^\s*platform {expected}$', headers, re.M) or not re.search(
                rf'^\s*minos {re.escape(FLOORS[os_name])}$', headers, re.M):
            raise SystemExit(f'{target}: unexpected Apple platform or deployment target: {headers}')
        identity = subprocess.check_output(['otool', '-D', binary], text=True).splitlines()[-1]
        if identity != '@rpath/libarx_signal_rust.dylib':
            raise SystemExit(f'{target}: non-portable install name {identity}')
        # Dart embeds an absolute build-cache path when materializing a dylib.
        # Exercise that loader operation on a disposable copy before staging it.
        with tempfile.TemporaryDirectory() as check:
            probe = Path(check) / binary.name
            shutil.copyfile(binary, probe)
            run(['install_name_tool', '-id', '/' + 'sdk-cache/' * 100 + binary.name, probe])
    elif os_name == 'linux':
        headers = subprocess.check_output(['readelf', '--version-info', binary], text=True)
        versions = [tuple(map(int, v.split('.'))) for v in re.findall(r'GLIBC_([0-9.]+)', headers)]
        if not versions or max(versions) > (2, 39):
            raise SystemExit(f'{target}: unsupported glibc symbol requirements')
    elif os_name == 'windows':
        pe = binary.read_bytes()
        offset, = struct.unpack_from('<I', pe, 0x3c)
        if pe[:2] != b'MZ' or pe[offset:offset + 6] != b'PE\x00\x00\x64\x86':
            raise SystemExit(f'{target}: expected an x64 PE DLL')
    entry = {'filename':binary.name, 'path':f'prebuilt/native/{target}/{binary.name}', 'link_mode':info['link_mode']['type'],
             'asset_name':ASSET.split('/',1)[1], 'sha256':digest(binary), 'minimum':FLOORS[os_name]}
    dump(out / 'entry.json', {'source_sha256':sdk_hash, 'target':target, 'entry':entry})


def assemble(stage):
    source = fingerprint()
    manifest = {'source_sha256':source, 'android_ndk':NDK, 'native':{}, 'web':{}}
    copies = []
    for target in [*TARGETS, 'web']:
        folder = stage / target
        part = json.loads((folder / 'entry.json').read_text())
        if part['source_sha256'] != source:
            raise SystemExit(f'{target}: artifact is from different sources')
        if target == 'web':
            for name in WEB_FILES:
                if (folder / name).stat().st_size >= 100 * 1024 * 1024:
                    raise SystemExit(f'{name}: artifact exceeds Git file budget')
                if digest(folder / name) != part['web'][name]:
                    raise SystemExit(f'{name}: incorrect digest')
                copies.append((folder / name, PACKAGE / 'lib/src/web/pkg' / name))
            manifest['web'] = part['web']
        else:
            entry = part['entry']
            filename = entry['filename']
            if part['target'] != target or Path(filename).name != filename or entry['path'] != f'prebuilt/native/{target}/{filename}':
                raise SystemExit(f'{target}: incorrect artifact path')
            if digest(folder / filename) != entry['sha256']:
                raise SystemExit(f'{target}: incorrect digest')
            copies.append((folder / filename, PACKAGE / entry['path']))
            manifest['native'][target] = entry
    for src, dst in copies:
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(src, dst)
    dump(PACKAGE / 'prebuilt/manifest.json', manifest)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--stage', type=Path, default=PACKAGE / '.dart_tool/prebuilt-shards')
    parser.add_argument('--assemble', action='store_true')
    parser.add_argument('targets', nargs='*')
    args = parser.parse_args()
    if args.assemble:
        assemble(args.stage.resolve())
    else:
        for triple in args.targets or host_targets():
            build(triple, args.stage.resolve())
