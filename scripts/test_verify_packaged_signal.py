"""Exercise the release verifier with small archives, independently of mobile toolchains."""

import json
import os
import plistlib
import struct
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from zipfile import ZipFile

import verify_packaged_signal as signal


class PackagedSignalTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.args = SimpleNamespace(
            artifact=self.root / 'sample.apk',
            sdk=self.root,
            revision='f' * 40,
            app_revision='a' * 40,
            version='1.0.0+1',
            profile='standard-arm64',
            android_home=self.root,
        )
        self.source = b'fixture library'
        self.entry = {
            'asset_name': 'src/rust/frb_generated.io.dart',
            'sha256': signal.sha(self.source),
            'path': 'sample',
        }
        self.manifest = {
            'android_ndk': '28.2.13676358',
            'native': {k: self.entry for _, k in signal.ANDROID_TARGETS.values()},
        }
        self.manifest['native']['aarch64-apple-ios'] = self.entry
        self.key = 'package:arx_signal_rust/' + self.entry['asset_name']
        self.so = 'lib/arm64-v8a/' + signal.LIBRARY
        self.asset = 'assets/flutter_assets/NativeAssetsManifest.json'
        self.files = {
            self.so: self.source,
            self.asset: self.assets('android_arm64', signal.LIBRARY),
            'AndroidManifest.xml': b'fixture',
        }
        strip = self.root / 'ndk/28.2.13676358/toolchains/llvm/prebuilt/linux-x86_64/bin/llvm-strip'
        if os.name == 'nt':
            strip = strip.with_suffix('.exe')
        strip.parent.mkdir(parents=True)
        strip.touch()
        blob = patch.object(
            signal,
            'sdk_blob',
            side_effect=lambda repo, rev, path: (
                json.dumps(self.manifest).encode() if path.endswith('manifest.json') else self.source
            ),
        )
        self.addCleanup(blob.stop)
        blob.start()
        aapt = patch.object(
            signal.subprocess,
            'check_output',
            return_value="package: name='com.arx.pro' versionCode='1' versionName='1.0.0'",
        )
        self.addCleanup(aapt.stop)
        aapt.start()

    def assets(self, platform, path):
        return json.dumps({'native-assets': {platform: {self.key: ['absolute', path]}}})

    def verify(self):
        with ZipFile(self.args.artifact, 'w') as archive:
            for name, data in self.files.items():
                archive.writestr(name, data)
        return signal.verify(self.args)

    def test_android_records_both_digests_and_pin(self):
        report = self.verify()
        self.assertEqual(report['artifact_sha256'], signal.file_sha(self.args.artifact))
        self.assertEqual(report['sdk_revision'], self.args.revision)
        card = signal.release_summary(report)
        self.assertIn(report['sdk_source'], card)
        self.assertIn(report['artifact_sha256'], card)
        self.assertEqual(report['libraries'][0]['packaged_sha256'], self.entry['sha256'])

    def test_public_report_only_contains_reviewed_fields_and_values(self):
        report = self.verify()
        marker = 'private.fixture.invalid'
        report.update(artifact=marker, sdk_source=marker, extra=marker)
        report['libraries'][0].update(path=marker, sdk_path=marker, extra=marker, android_ndk=marker)
        directory = self.root / 'public'
        signal.write_public_report(report, directory)
        self.assertEqual({p.name for p in directory.iterdir()}, {'verification.md', 'report.json'})
        public = json.loads((directory / 'report.json').read_text())
        self.assertEqual(
            set(public),
            {
                'schema_version',
                'version',
                'profile',
                'sdk_revision',
                'sdk_source',
                'artifact_sha256',
                'component',
                'result',
                'libraries',
            },
        )
        self.assertEqual(set(public['libraries'][0]), {'target', 'method', 'sdk_sha256', 'packaged_sha256'})
        self.assertEqual(public['sdk_source'], signal.SOURCE_URL + self.args.revision)
        self.assertEqual(public['artifact_sha256'], signal.file_sha(self.args.artifact))
        self.assertEqual(public['result'], 'matched')
        for path in directory.iterdir():
            self.assertNotIn(marker, path.read_text())
            self.assertNotIn(self.args.app_revision, path.read_text())
        summary = (directory / 'verification.md').read_text()
        self.assertIn('ARX 1.0.0 (1)', summary)
        self.assertIn('download the JSON attachment for this distribution from Assets', summary)
        self.assertNotIn('](report.json)', summary)

    def test_public_report_rejects_unreviewed_values_before_writing(self):
        report = self.verify()
        directory = self.root / 'public'
        for obj, field in [
            (report, 'version'),
            (report, 'profile'),
            (report, 'sdk_revision'),
            (report, 'artifact_sha256'),
            (report['libraries'][0], 'method'),
            (report['libraries'][0], 'target'),
            (report['libraries'][0], 'sdk_sha256'),
            (report['libraries'][0], 'packaged_sha256'),
        ]:
            with self.subTest(field=field), patch.dict(obj, {field: 'private.fixture.invalid'}):
                with self.assertRaises(ValueError):
                    signal.write_public_report(report, directory)
                self.assertFalse(directory.exists())

    def test_public_report_preserves_existing_output(self):
        directory = self.root / 'public'
        directory.mkdir()
        previous = directory / 'verification.md'
        previous.write_text('previous release')
        with self.assertRaisesRegex(ValueError, 'new directory'):
            signal.write_public_report(self.verify(), directory)
        self.assertEqual(previous.read_text(), 'previous release')
        self.assertFalse((directory / 'report.json').exists())

    def test_android_rejects_changed_byte_even_after_stripping(self):
        self.files[self.so] += b'x'
        with patch.object(signal.subprocess, 'run'), self.assertRaisesRegex(ValueError, 'packaged bytes differ'):
            self.verify()

    def test_rejects_incomplete_universal_apk_and_unexpected_abi(self):
        self.args.profile = 'website-apk'
        with self.assertRaisesRegex(ValueError, 'Unexpected packaged'):
            self.verify()
        self.args.profile = 'standard-arm64'
        self.files[self.so.replace('arm64-v8a', 'x86')] = self.source
        with self.assertRaisesRegex(ValueError, 'Unexpected packaged'):
            self.verify()

    def test_rejects_wrong_loader_and_wrong_sdk_manifest(self):
        self.files[self.asset] = self.assets('android_arm64', 'other.so')
        with self.assertRaisesRegex(ValueError, 'does not select'):
            self.verify()
        self.entry['sha256'] = '0' * 64
        with self.assertRaisesRegex(ValueError, 'committed manifest'):
            self.verify()

    def test_rejects_wrong_version_and_package(self):
        self.args.version = '1.0.0+2'
        with self.assertRaisesRegex(ValueError, 'found com.arx.pro'):
            self.verify()
        self.args.version = '1.0.0+1'
        self.args.profile = 'graphene-arm64'
        with self.assertRaisesRegex(ValueError, 'Expected com.arx.pro.graphene'):
            self.verify()

    def test_web_checks_loader_and_wasm_at_the_served_paths(self):
        self.args.artifact = self.root / 'web.zip'
        self.args.version = '0.1.0'
        self.args.profile = 'web'
        names = ['arx_signal_web.js', 'arx_signal_web_bg.wasm']
        self.manifest['web'] = {name: signal.sha(self.source) for name in names}
        self.files = {'version.json': json.dumps({'package_name': 'arx_web', 'version': '0.1.0'})}
        self.files.update({'arx_signal/' + name: self.source for name in names})
        report = signal.public_report(self.verify())
        self.assertEqual([item['target'] for item in report['libraries']], names)
        for name in names:
            with (
                self.subTest(name=name),
                patch.dict(self.files, {'arx_signal/' + name: self.source + b'x'}),
                self.assertRaisesRegex(ValueError, 'differ'),
            ):
                self.verify()
        self.args.version = '1.0.0+1'
        with self.assertRaisesRegex(ValueError, 'Web build identity'):
            self.verify()

    def test_windows_checks_the_executable_version_loader_and_dll(self):
        self.args.artifact = self.root / 'windows.zip'
        self.args.profile = 'windows-zip'
        triple = 'x86_64-pc-windows-msvc'
        name = 'arx_signal_rust.dll'
        self.manifest['native'][triple] = dict(self.entry, filename=name)
        root = 'arx-messenger-windows-x64-1.0.0+1/'
        base = root + 'arx-messenger/'
        key = 'VS_VERSION_INFO\0'.encode('utf-16-le')
        fixed = struct.pack('<13I', 0xFEEF04BD, 0x10000, 1 << 16, 1, 1 << 16, 1, *([0] * 7))
        exe = struct.pack('<3H', 92, 52, 0) + key + bytes(2) + fixed
        self.files = {
            root + 'README.txt': 'ARX Messenger, version 1.0.0+1',
            base + 'arx_pro.exe': exe,
            base + name: self.source,
            base + 'data/flutter_assets/NativeAssetsManifest.json': self.assets('windows_x64', name),
        }
        self.assertEqual(signal.public_report(self.verify())['libraries'][0]['target'], triple)
        with (
            patch.dict(self.files, {base + 'arx_pro.exe': b'invalid'}),
            self.assertRaisesRegex(ValueError, 'version resource'),
        ):
            self.verify()
        with patch.dict(self.files, {base + name: b'bad'}), self.assertRaisesRegex(ValueError, 'differ'):
            self.verify()

    def test_graphene_and_both_android_bundle_profiles(self):
        self.args.profile = 'graphene-arm64'
        self.args.artifact = self.root / 'graphene.apk'
        with patch.object(signal, 'android_identity', return_value=('com.arx.pro.graphene', self.args.version)):
            self.assertEqual(len(self.verify()['libraries']), 1)
        self.args.artifact = self.root / 'bundle.aab'
        self.files = {'base/manifest/AndroidManifest.xml': b'fixture', 'base/resources.pb': b'fixture'}
        assets = {}
        for abi, (platform, _) in signal.ANDROID_TARGETS.items():
            self.files[f'base/lib/{abi}/{signal.LIBRARY}'] = self.source
            assets[platform] = {self.key: ['absolute', signal.LIBRARY]}
        self.files['base/' + self.asset] = json.dumps({'native-assets': assets})
        for self.args.profile in ('play-aab', 'website-aab'):
            self.assertEqual(len(signal.public_report(self.verify())['libraries']), 3)
        self.files['base/lib/x86_64/' + signal.LIBRARY] = b'changed'
        with patch.object(signal.subprocess, 'run'), self.assertRaisesRegex(ValueError, 'packaged bytes differ'):
            self.verify()

    def test_debian_architecture_and_corrupted_library(self):
        self.args.artifact = self.root / 'arx.deb'
        self.args.artifact.write_bytes(b'deb')
        self.args.linux_strip = 'strip'
        for arch, platform, cpu in [('x64', 'linux_x64', 'x86_64'), ('arm64', 'linux_arm64', 'aarch64')]:
            self.args.profile = 'linux-deb-' + arch
            triple = cpu + '-unknown-linux-gnu'
            self.manifest['native'][triple] = dict(self.entry, filename=signal.LIBRARY)
            metadata = f'Package: arx\nVersion: 1.0.0-1\nArchitecture: {"amd64" if arch == "x64" else arch}\n'
            binary = './opt/arx/lib/' + signal.LIBRARY
            contents = {
                'control.tar.zst': b'control',
                'data.tar.zst': b'payload',
                './control': metadata.encode(),
                binary: self.source,
                './opt/arx/data/flutter_assets/NativeAssetsManifest.json': self.assets(
                    platform, signal.LIBRARY
                ).encode(),
            }

            def extract(command, contents=contents, **kwargs):
                if command[1] == '-tf':
                    return '\n'.join(contents)
                return contents[command[-1]]

            with patch.object(signal.subprocess, 'check_output', side_effect=extract):
                self.assertEqual(signal.public_report(signal.verify(self.args))['libraries'][0]['target'], triple)
                with (
                    patch.dict(contents, {binary: b'changed'}),
                    patch.object(signal.subprocess, 'run'),
                    self.assertRaisesRegex(ValueError, 'differ'),
                ):
                    signal.verify(self.args)
                with (
                    patch.dict(contents, {'./control': b'Package: arx'}),
                    self.assertRaisesRegex(ValueError, 'Version'),
                ):
                    signal.verify(self.args)

    def test_macos_rejects_missing_slice_and_changed_framework(self):
        self.args.profile = 'macos-pkg'
        app = self.root / 'ARX.app'
        frameworks = app / 'Contents/Frameworks'
        loader = frameworks / 'App.framework/Resources/flutter_assets/NativeAssetsManifest.json'
        loader.parent.mkdir(parents=True)
        binary = frameworks / signal.FRAMEWORK
        binary.parent.mkdir()
        binary.write_bytes(self.source)
        (app / 'Contents/Info.plist').write_bytes(
            plistlib.dumps(
                {'CFBundleIdentifier': 'com.arx.pro', 'CFBundleShortVersionString': '1.0.0', 'CFBundleVersion': '1'}
            )
        )
        assets = {}
        for cpu, platform in [('aarch64', 'macos_arm64'), ('x86_64', 'macos_x64')]:
            self.manifest['native'][cpu + '-apple-darwin'] = self.entry
            assets[platform] = {self.key: ['absolute', signal.FRAMEWORK]}
        loader.write_text(json.dumps({'native-assets': assets}))

        def compare():
            return signal.verify_macos_app(self.args, self.manifest, self.root, app)

        with (
            patch.object(signal.subprocess, 'check_output', return_value='arm64'),
            self.assertRaisesRegex(ValueError, 'both macOS'),
        ):
            compare()
        with (
            patch.object(signal.subprocess, 'check_output', return_value='arm64 x86_64'),
            patch.object(
                signal.subprocess, 'run', side_effect=lambda command, **kw: command[-1].write_bytes(binary.read_bytes())
            ),
            patch.object(signal, 'normalized_framework', side_effect=lambda data, *args, **kw: signal.sha(data)),
        ):
            self.assertEqual(len(compare()), 2)
            binary.write_bytes(b'changed')
            with self.assertRaisesRegex(ValueError, 'normalized macOS'):
                compare()

    def test_apple_normalization_renames_only_the_reference_before_stripping(self):
        for reference in (True, False):
            path = self.root / ('sdk' if reference else 'shipped')
            with (
                self.subTest(reference=reference),
                patch.object(signal.subprocess, 'check_output', return_value='arm64'),
                patch.object(signal.subprocess, 'run') as run,
            ):
                signal.normalized_framework(self.source, path, reference, 'arm64')
                expected = (
                    [['xcrun', 'install_name_tool', '-id', '@rpath/' + signal.FRAMEWORK, path]] if reference else []
                )
                expected += [
                    ['codesign', '--remove-signature', path],
                    ['codesign', '--force', '--sign', '-', '-i', 'arx_signal_rust', '--timestamp=none', path],
                ]
                self.assertEqual([call.args[0] for call in run.call_args_list], expected)
                self.assertTrue(all(call.kwargs['check'] for call in run.call_args_list))

    def test_ios_reads_the_primary_framework_and_fails_on_a_mismatch(self):
        self.args.artifact = self.root / 'sample.ipa'
        self.args.profile = 'ios'
        app = 'Payload/Runner.app/'
        binary = app + 'Frameworks/' + signal.FRAMEWORK
        self.files = {
            app + 'Info.plist': plistlib.dumps(
                {'CFBundleIdentifier': 'com.arx.pro', 'CFBundleShortVersionString': '1.0.0', 'CFBundleVersion': '1'}
            ),
            app + 'Frameworks/App.framework/flutter_assets/NativeAssetsManifest.json': self.assets(
                'ios_arm64', signal.FRAMEWORK
            ),
            binary: self.source,
        }
        with patch.object(
            signal, 'normalized_framework', side_effect=lambda data, path, reference, arch: signal.sha(data)
        ):
            report = self.verify()
            self.assertEqual(report['libraries'][0]['path'], binary)
            library = signal.public_report(report)['libraries'][0]
            self.assertEqual(library['normalized_sha256'], signal.sha(self.source))
            self.assertNotIn('path', library)
            self.files[binary] += b'x'
            with self.assertRaisesRegex(ValueError, 'normalized arm64 framework differs'):
                self.verify()


if __name__ == '__main__':
    unittest.main()
