"""Exercise a private Git SHA from an empty Pub cache on a clean Linux consumer or a macOS simulator runner."""
import base64
import hashlib
import json
import os
import platform
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import zipfile
from urllib.parse import unquote, urljoin, urlparse

ROOT = Path(__file__).resolve().parents[3]
URL = 'https://github.com/unusnullus/arx-messaging-sdk.git'
TOOLS = ('cargo', 'rustup', 'rustc', 'protoc')
MARKER = 'SIGNAL_PREBUILT_SIGNATURE_VERIFIED'
MAIN = """
import 'dart:io';
import 'package:arx_signal_rust/arx_signal_rust.dart';
import 'package:flutter/widgets.dart';

Future<void> main() async {
  WidgetsFlutterBinding.ensureInitialized();
  await initArxSignalRust();
  final keys = generateIdentityKeyPair();
  final signature = identitySign(identityKeyPair: keys.keyPair, message: [1]);
  if (!identityVerify(publicKey: keys.publicKey, message: [1], signature: signature) ||
      identityVerify(publicKey: keys.publicKey, message: [2], signature: signature)) {
    throw StateError('Signal signature verification failed');
  }
  stdout.writeln('SIGNAL_PREBUILT_SIGNATURE_VERIFIED');
  await stdout.flush();
  exit(0);
}
"""


def run(args, cwd, env, capture=False, timeout=1200):
    result = subprocess.run(args, cwd=cwd, env=env, check=True, text=True,
                            stdout=subprocess.PIPE if capture else None, timeout=timeout)
    return result.stdout if capture else None


def checkout_and_platform_test(tmp, revision, token):
    flutter = Path(shutil.which('flutter')).resolve()
    linux = platform.system() == 'Linux'
    # Include the tools needed by a stock Flutter application. Omit the
    # runner's optional Rust and protobuf installations from its environment.
    optional = tmp / 'platform-tools'
    optional.mkdir()
    pod = shutil.which('pod')
    if pod:
        (optional / 'pod').symlink_to(pod)
    env = dict(os.environ, PATH=f'{flutter.parent}:{optional}:/usr/bin:/bin:/usr/sbin:/sbin',
               PUB_CACHE=str(tmp / 'pub-cache'), FLUTTER_SUPPRESS_ANALYTICS='true',
               CI='true')
    for key in ('GH_TOKEN', 'GITHUB_TOKEN', 'SDK_READ_TOKEN', 'ARX_SIGNAL_RUST_BUILD_FROM_SOURCE',
                'RUSTUP_HOME', 'CARGO_HOME', 'RUSTUP_TOOLCHAIN', 'PROTOC'):
        env.pop(key, None)
    for tool in TOOLS:
        if shutil.which(tool, path=env['PATH']):
            raise RuntimeError(f'{tool} unexpectedly available on consumer PATH')
    app = tmp / 'signal_consumer'
    # A new Flutter installation bootstraps flutter_tools even for create --no-pub.
    # Its own cache must be separate from the application's first resolution.
    bootstrap = dict(env, PUB_CACHE=str(tmp / 'flutter-tools-cache'))
    targets = 'linux,android' if linux else 'macos,ios'
    run([flutter, 'create', '--no-pub', f'--platforms={targets}', app], tmp, bootstrap)
    with (app / 'pubspec.yaml').open() as file:
        manifest = file.read()
    manifest = manifest.replace('dependencies:\n', 'dependencies:\n  arx_signal_rust:\n'
                                f'    git:\n      url: {URL}\n      ref: {revision}\n'
                                '      path: packages/arx_signal_rust\n', 1)
    (app / 'pubspec.yaml').write_text(manifest)
    (app / 'lib/main.dart').write_text(MAIN)
    # Standard deployment settings of this particular consumer.
    apple_targets = [] if linux else [('macos', 'MACOSX', '12.0'), ('ios', 'IPHONEOS', '16.4')]
    for os_name, key, minimum in apple_targets:
        xcode = app / os_name / 'Runner.xcodeproj/project.pbxproj'
        value, count = re.subn(rf'{key}_DEPLOYMENT_TARGET = [\d.]+;', f'{key}_DEPLOYMENT_TARGET = {minimum};', xcode.read_text())
        if not count:
            raise RuntimeError(f'Flutter template no longer specifies the {os_name} minimum')
        xcode.write_text(value)
    if any(Path(env['PUB_CACHE']).glob('*')):
        raise RuntimeError('Consumer cache was populated before flutter pub get')
    basic = base64.b64encode(f'x-access-token:{token}'.encode()).decode()
    auth = dict(env, GIT_CONFIG_COUNT='1', GIT_CONFIG_KEY_0=f'http.{URL}.extraheader',
                GIT_CONFIG_VALUE_0=f'Authorization: Basic {basic}', GIT_TERMINAL_PROMPT='0')
    run([flutter, 'pub', 'get'], app, auth)
    config = app / '.dart_tool/package_config.json'
    pkg = next(p for p in json.loads(config.read_text())['packages'] if p['name'] == 'arx_signal_rust')
    checkout = Path(unquote(urlparse(urljoin(config.as_uri(), pkg['rootUri'])).path))
    if not checkout.is_relative_to(Path(env['PUB_CACHE'])):
        raise RuntimeError('Consumer resolved a package outside its fresh Pub cache')
    actual = run(['git', 'rev-parse', 'HEAD'], checkout, env, capture=True).strip()
    if actual != revision:
        raise RuntimeError('Pub resolved the wrong revision')
    artifacts = json.loads((checkout / 'prebuilt/manifest.json').read_text())
    files = {e['path']: e['sha256'] for e in artifacts['native'].values()}
    files.update({f'lib/src/web/pkg/{p}': sha for p, sha in artifacts['web'].items()})
    if len(files) != 13:
        raise RuntimeError('Expected eleven native libraries and the JS/WASM pair')
    for path, sha in files.items():
        if hashlib.sha256((checkout / path).read_bytes()).hexdigest() != sha:
            raise RuntimeError(f'Pub did not materialize the artifact {path}')
    # Tests run in the SDK workspace; the consumer always links its git checkout.
    run([flutter.parent / 'dart', 'pub', 'get', '--no-example', '--enforce-lockfile'], ROOT, env)
    run([flutter.parent / 'dart', 'test'], ROOT / 'packages/arx_signal_rust', env)
    if linux:
        run([flutter, 'build', 'linux', '--debug', '--no-pub'], app, env)
        executable = app / 'build/linux/x64/debug/bundle/signal_consumer'
        if MARKER not in run(['xvfb-run', '-a', executable], app, env, capture=True, timeout=90):
            raise RuntimeError('Linux app did not complete the Signal operation')
        run([flutter, 'build', 'apk', '--debug', '--no-pub'], app, env)
        with zipfile.ZipFile(app / 'build/app/outputs/flutter-apk/app-debug.apk') as apk:
            for abi in ('arm64-v8a', 'armeabi-v7a', 'x86_64'):
                if not apk.read(f'lib/{abi}/libarx_signal_rust.so').startswith(b'\x7fELF'):
                    raise RuntimeError(f'Missing Signal library for Android {abi}')
        print(f'Clean Linux container verified {revision}, Linux execution and all three APK ABIs.')
        return
    run([flutter, 'build', 'macos', '--debug', '--no-pub'], app, env)
    executable, = app.glob('build/macos/Build/Products/Debug/*.app/Contents/MacOS/signal_consumer')
    if MARKER not in run([executable], app, env, capture=True, timeout=90):
        raise RuntimeError('Desktop app did not complete the Signal operation')
    run([flutter, 'build', 'ios', '--simulator', '--debug', '--no-pub'], app, env)
    simulator = ['xcrun', 'simctl']
    devices = json.loads(run([*simulator, 'list', 'devices', 'available', '-j'], app, env, capture=True))['devices']
    device = next(d['udid'] for runtime, items in sorted(devices.items(), reverse=True) if '.iOS-' in runtime
                  for d in items if d['name'].startswith('iPhone'))
    run([*simulator, 'bootstatus', device, '-b'], app, env)
    bundle = app / 'build/ios/iphonesimulator/Runner.app'
    bundle_id = run(['/usr/libexec/PlistBuddy', '-c', 'Print CFBundleIdentifier', bundle / 'Info.plist'], app, env, capture=True).strip()
    run([*simulator, 'install', device, bundle], app, env)
    if MARKER not in run([*simulator, 'launch', '--console', device, bundle_id], app, env, capture=True, timeout=120):
        raise RuntimeError('Mobile app did not complete the Signal operation')
    print(f'Cold private Git consumer verified {revision}, 13 files and a Signal signature on desktop and mobile.')


if __name__ == '__main__':
    revision = os.environ['SDK_REVISION']
    if not re.fullmatch('[0-9a-f]{40}', revision):
        raise SystemExit('A full commit SHA is required')
    with tempfile.TemporaryDirectory() as tmp:
        checkout_and_platform_test(Path(tmp).resolve(), revision, os.environ['SDK_READ_TOKEN'])
