"""Public CLI, report compatibility and SDK source evidence tests. No network."""

import hashlib
import io
import json
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch
from zipfile import ZipFile

import sdk_sources as sources
import verify_packaged_signal as signal
import verify_release as cli

REVISION = 'a' * 40


class RepositoryTest(unittest.TestCase):
    def test_hashes_actual_git_objects_including_generated_code(self):
        repo = Path(__file__).resolve().parents[1]
        revision = sources.git(repo, 'rev-parse', 'HEAD').decode().strip()
        files = sources.committed_files(repo, revision)
        self.assertIn('packages/arx_signal_rust/rust/src/frb_generated.rs', files)
        self.assertIn('packages/arx_signal_rust/lib/src/rust/frb_generated.dart', files)
        self.assertIn('packages/arx_signal_rust/web/src/lib.rs', files)
        self.assertIn('packages/arx_signal_rust/hook/prebuilt.dart', files)
        self.assertFalse(any('/test/' in path or '/prebuilt/' in path for path in files))
        record = sources.source_record(repo, revision)
        self.assertEqual(set(record['packages']), set(sources.PACKAGES))
        for name in sources.PACKAGES:
            prefix = f'packages/{name}/'
            path = prefix + 'pubspec.yaml'
            expected = hashlib.sha256(sources.git(repo, 'show', f'{revision}:{path}')).digest()
            self.assertEqual(files[path], expected)


class SourceTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.config = self.root / 'package_config.json'
        self.entries = []
        for name in sources.PACKAGES:
            base = self.root / 'packages' / name
            (base / 'lib').mkdir(parents=True)
            (base / 'lib/main.dart').write_bytes(b'code')
            (base / 'pubspec.yaml').write_bytes(b'descriptor')
            self.entries.append({'name': name, 'rootUri': 'packages/' + name, 'packageUri': 'lib/'})
        self.config.write_text(json.dumps({'packages': self.entries}))
        self.committed = sources.checkout_files(self.root)
        for target, result in [('committed_files', self.committed), ('git', REVISION.encode())]:
            mock = patch.object(sources, target, return_value=result)
            mock.start()
            self.addCleanup(mock.stop)

    def capture(self):
        return sources.resolved_sources(self.config, self.root, REVISION)

    def test_digest_includes_sorted_names_and_raw_content_hashes(self):
        expected = hashlib.sha256(
            b'lib/main.dart\0'
            + hashlib.sha256(b'code').digest()
            + b'pubspec.yaml\0'
            + hashlib.sha256(b'descriptor').digest()
        ).hexdigest()
        self.assertEqual(self.capture()['packages'], dict.fromkeys(sources.PACKAGES, expected))
        root = self.root / 'packages/comm_pipe'
        (root / 'README.md').write_bytes(b'ignored')
        self.assertEqual(self.capture()['packages']['comm_pipe'], expected)
        (root / 'lib/main.dart').write_bytes(b'codf')
        with self.assertRaisesRegex(ValueError, 'comm_pipe'):
            self.capture()

    def test_added_generated_binding_and_deleted_input(self):
        base = self.root / 'packages/arx_signal_rust'
        added = base / 'lib/generated.dart'
        added.write_bytes(b'new')
        with self.assertRaisesRegex(ValueError, 'arx_signal_rust'):
            self.capture()
        added.unlink()
        (base / 'pubspec.yaml').unlink()
        with self.assertRaisesRegex(ValueError, 'arx_signal_rust'):
            self.capture()

    def test_reject_overrides_and_duplicate_or_missing_pub_entries(self):
        entry = self.entries[1]
        for replacement in (
            [],
            [entry, entry],
            [dict(entry, rootUri='other')],
            [dict(entry, packageUri='src/')],
            [dict(entry, rootUri='https://invalid.example')],
        ):
            self.config.write_text(json.dumps({'packages': self.entries[:1] + replacement + self.entries[2:]}))
            with self.assertRaisesRegex(ValueError, 'comm_pipe'):
                self.capture()

    def test_reject_wrong_checkout_and_extra_fields(self):
        record = self.capture()
        with patch.object(sources, 'git', return_value=b'b' * 40), self.assertRaisesRegex(ValueError, 'checkout'):
            self.capture()
        for bad in (
            dict(record, extra='unknown'),
            dict(record, scheme='unknown'),
            dict(record, packages={}),
            dict(record, sdk_revision='f' * 40),
            dict(record, packages=dict(record['packages'], comm_pipe='bad')),
        ):
            with self.assertRaises(ValueError):
                sources.check_record(bad, REVISION)


class ReleaseTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.archive = self.root / 'site.zip'
        self.report = self.root / 'web.json'
        self.site = self.root / 'site'
        self.files = {
            'version.json': b'{"version":"0.1.0","package_name":"arx_web"}',
            'arx_signal/arx_signal_web.js': b'js',
            'arx_signal/arx_signal_web_bg.wasm': b'wasm',
        }
        self.web = {path.split('/')[-1]: signal.sha(data) for path, data in self.files.items() if '/' in path}
        self.packages = dict.fromkeys(sources.PACKAGES, 'b' * 64)
        self.source = {'scheme': sources.SCHEME, 'sdk_revision': REVISION, 'packages': self.packages}
        self.make_archive()
        self.data = {
            'schema_version': 2,
            'profile': 'web',
            'sdk_revision': REVISION,
            'version': '0.1.0',
            'artifact_sha256': signal.file_sha(self.archive),
            'component': 'arx_signal_rust',
            'result': 'matched',
            'sdk_source': signal.SOURCE_URL + REVISION,
            'sources': self.source,
            'libraries': [
                {'target': name, 'method': 'byte-for-byte', 'sdk_sha256': digest, 'packaged_sha256': digest}
                for name, digest in self.web.items()
            ],
        }
        self.write_report()
        self.release = {
            'tag_name': 'verification-1.0.0-build.12',
            'draft': False,
            'prerelease': False,
            'body': f'Build\n\n## web\n\nArchive SHA-256: `{self.data["artifact_sha256"]}`\n',
            'assets': [{'name': 'web-0.1.0.json'}],
        }
        for target, result in [
            ('verify_release.git', REVISION.encode()),
            ('verify_release.subprocess.run', unittest.mock.Mock(returncode=0)),
            ('sdk_sources.source_record', dict(self.source, packages=self.packages.copy())),
        ]:
            mock = patch(target, return_value=result)
            mock.start()
            self.addCleanup(mock.stop)
        self.blobs = {'lib/src/web/pkg/' + name: self.files['arx_signal/' + name] for name in self.web}
        self.blobs['prebuilt/manifest.json'] = json.dumps({'web': self.web}).encode()
        for module in (cli, signal):
            mock = patch.object(module, 'sdk_blob', side_effect=lambda repo, rev, path: self.blobs[path])
            mock.start()
            self.addCleanup(mock.stop)

    def make_archive(self):
        with ZipFile(self.archive, 'w') as archive:
            for path, data in self.files.items():
                archive.writestr(path, data)
                file = self.site / path
                file.parent.mkdir(parents=True, exist_ok=True)
                file.write_bytes(data)

    def write_report(self):
        self.report.write_text(json.dumps(self.data))

    def command(self, *args, status=0):
        output = io.StringIO()
        with (
            patch('sys.argv', ['verify_release.py', *map(str, args)]),
            redirect_stdout(output),
            redirect_stderr(output),
        ):
            result = cli.main()
        self.assertEqual(result, status, output.getvalue())
        return output.getvalue()

    def test_generate_v2_from_measured_sources_and_reject_a_changed_digest_before_writing(self):
        record = self.root / 'input.json'
        directory = self.root / 'out'
        command = [
            'verify_packaged_signal.py',
            str(self.archive),
            '--profile',
            'web',
            '--version',
            '0.1.0',
            '--revision',
            REVISION,
            '--sdk',
            str(self.root),
            '--app-revision',
            'c' * 40,
            '--source-record',
            str(record),
            '--public-report-dir',
            str(directory),
        ]
        record.write_text(json.dumps(dict(self.source, packages=dict(self.packages, comm_pipe='0' * 64))))
        with patch('sys.argv', command), redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as failure:
            signal.main()
        self.assertEqual(failure.exception.code, 1)
        self.assertFalse(directory.exists())
        record.write_text(json.dumps(self.source))
        with patch('sys.argv', command), redirect_stdout(io.StringIO()) as output:
            signal.main()
        self.assertEqual(json.loads(output.getvalue()), self.data)
        self.assertEqual(json.loads((directory / 'report.json').read_bytes()), self.data)
        self.assertNotIn('c' * 40, (directory / 'verification.md').read_text(encoding='utf-8'))

    def test_private_output_is_opt_in_and_does_not_change_published_files(self):
        directory = self.root / 'out'
        command = [
            'verify_packaged_signal.py',
            str(self.archive),
            '--profile',
            'web',
            '--version',
            '0.1.0',
            '--revision',
            REVISION,
            '--sdk',
            str(self.root),
            '--internal-output',
        ]
        with patch('sys.argv', command), redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            signal.main()
        command.extend(['--app-revision', 'c' * 40, '--public-report-dir', str(directory)])
        with patch('sys.argv', command), redirect_stdout(io.StringIO()) as output:
            signal.main()
        internal = json.loads(output.getvalue())
        self.assertEqual(internal['app_revision'], 'c' * 40)
        self.assertEqual(internal['artifact'], self.archive.name)
        for path in directory.iterdir():
            text = path.read_text(encoding='utf-8')
            self.assertNotIn('c' * 40, text)
            self.assertNotIn(self.archive.name, text)

    def test_v2_offline_and_sources_only(self):
        with patch.object(cli, 'github_json', side_effect=AssertionError):
            text = self.command(self.archive, '--report', self.report)
            for name in sources.PACKAGES:
                self.assertIn(name, text)
            self.assertIn('No original release archive', self.command('--report', self.report, status=2))
            self.assertIn('No original release archive', self.command(self.site, '--report', self.report, status=2))

    def test_reject_changed_file_and_changed_component_even_if_archive_hash_is_updated(self):
        self.files['arx_signal/arx_signal_web.js'] = b'jt'
        self.make_archive()
        self.assertIn('Archive SHA-256 differs', self.command(self.archive, '--report', self.report, status=1))
        self.data['artifact_sha256'] = signal.file_sha(self.archive)
        self.write_report()
        self.assertIn('differ', self.command(self.archive, '--report', self.report, status=1))
        self.assertIn('differ', self.command(self.site, '--report', self.report, status=1))

    def test_reject_changed_source_and_component_evidence(self):
        self.packages['comm_pipe'] = 'f' * 64
        self.write_report()
        self.assertIn('mismatch for comm_pipe', self.command(self.archive, '--report', self.report, status=1))
        self.data['libraries'][0].update(sdk_sha256='1' * 64, packaged_sha256='1' * 64)
        self.write_report()
        self.assertIn('evidence differs', self.command(self.archive, '--report', self.report, status=1))

    def test_reject_wrong_identity_and_extra_metadata(self):
        for flag, value in [('--revision', 'f' * 40), ('--profile', 'windows-zip'), ('--version', '1.0.1')]:
            self.command(self.archive, '--report', self.report, flag, value, status=1)
        for key, value in [
            ('component', 'other'),
            ('schema_version', 1),
            ('result', 'failed'),
            ('sdk_source', 'https://invalid.example'),
            ('path', 'local'),
        ]:
            with patch.dict(self.data, {key: value}):
                self.write_report()
                self.command(self.archive, '--report', self.report, status=1)
        self.report.write_text('{"schema_version":1,"schema_version":2}')
        self.assertIn('Duplicate', self.command(self.archive, '--report', self.report, status=1))

    def test_legacy_and_component_only_do_not_claim_source_match(self):
        self.data.pop('sources')
        self.data['schema_version'] = 1
        self.write_report()
        for options in [
            ('--report', self.report),
            ('--component-only', '--version', '0.1.0', '--profile', 'web', '--revision', REVISION),
        ]:
            text = self.command(self.archive, *options, status=2)
            self.assertIn('PARTIAL', text)
            self.assertNotIn('comm_pipe', text)

    def test_live_web_reads_only_expected_urls_and_never_claims_an_archive_match(self):
        def read(request, timeout):
            url = request.full_url
            base = 'https://app.arx.pro/'
            self.assertTrue(url.startswith(base))
            response = io.BytesIO(self.files[url[len(base) :]])
            response.geturl = lambda: url
            return response

        with patch.object(cli, 'urlopen', side_effect=read) as request:
            text = self.command('--web', '--report', self.report, status=2)
            self.assertIn('MATCH  Signal', text)
            self.assertNotIn('MATCH  Archive', text)
            self.assertEqual(request.call_count, 3)
            self.files['arx_signal/arx_signal_web_bg.wasm'] = b'changed'
            self.command('--web', '--report', self.report, status=1)
            self.command('--web', self.archive, '--report', self.report, status=1)

    def test_find_by_hash_despite_repeated_version(self):
        prior = dict(self.release, tag_name='verification-1.0.0-build.11')
        prior['body'] = self.release['body'].replace(self.data['artifact_sha256'], '1' * 64)
        with (
            patch.object(cli, 'PAGE_SIZE', 1),
            patch.object(cli, 'github_json', side_effect=[[prior], [self.release], self.data]) as request,
        ):
            self.command(self.archive)
            self.assertEqual(
                request.call_args.args[0],
                f'https://github.com/{cli.REPO}/releases/download/{self.release["tag_name"]}/web-0.1.0.json',
            )
            for call in request.call_args_list:
                self.assertNotIn(self.data['artifact_sha256'], call.args[0])

    def test_missing_ambiguous_and_draft_reports(self):
        for release in [
            dict(self.release, draft=True),
            dict(self.release, prerelease=True),
            dict(self.release, assets=self.release['assets'] * 2),
            dict(self.release, body=''),
        ]:
            with patch.object(cli, 'github_json', return_value=[release]):
                self.assertIn('UNAVAILABLE', self.command(self.archive, status=2))

    def test_wrong_report_on_download(self):
        with patch.object(cli, 'github_json', side_effect=[[self.release], dict(self.data, profile='ios')]):
            self.command(self.archive, status=1)


if __name__ == '__main__':
    unittest.main()
