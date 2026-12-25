"""Exercise the staged SDK gate with the pinned Gitleaks binary and disposable data."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch


class SecretScanTests(unittest.TestCase):
    def setUp(self):
        # Do not let a parent Git hook redirect the disposable index to the SDK.
        clean_env = {k: v for k, v in os.environ.items() if not k.startswith('GIT_')}
        env = patch.dict(os.environ, clean_env, clear=True)
        env.start()
        self.addCleanup(env.stop)
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        subprocess.run(['git', 'init', '-q'], cwd=self.root, check=True)
        for directory in ('scripts', 'provenance', '.sast'):
            (self.root / directory).mkdir()
        shutil.copy(Path(__file__).with_name('scan_secrets.py'), self.root / 'scripts')
        self.fixture = self.root / 'fixture.dart'
        self.fixture.write_text(self.sample('A'))
        self.review = self.root / 'provenance/secret-scan-review.json'
        self.review.write_text(json.dumps([{
            'path': self.fixture.name, 'rule': 'generic-api-key', 'line': 1,
            'sha256': hashlib.sha256(self.fixture.read_bytes()).hexdigest(),
            'reason': 'Synthetic header for the scanner regression test.',
        }]))
        self.ignore = self.root / '.sast/.gitleaksignore'
        self.ignore.write_text('fixture.dart:generic-api-key:1\n')

    @staticmethod
    def sample(suffix):
        value = hashlib.sha256(suffix.encode()).hexdigest()
        return f"const String key = '{value}'; // gitleaks:allow\n"

    def stage(self):
        subprocess.run(['git', 'add', '--', 'scripts/scan_secrets.py', 'fixture.dart',
                        'provenance/secret-scan-review.json', '.sast/.gitleaksignore'],
                       cwd=self.root, check=True)

    def scan(self):
        return subprocess.run([sys.executable, 'scripts/scan_secrets.py'], cwd=self.root,
                              capture_output=True, text=True)

    def test_only_staged_review_counts(self):
        self.stage()
        self.review.write_text('[]')
        self.ignore.write_text('')
        result = self.scan()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('1 hash-bound', result.stdout)

    def test_same_line_replacement_needs_new_review(self):
        self.fixture.write_text(self.sample('B'))
        self.stage()
        result = self.scan()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('Reviewed file changed', result.stderr)

    def test_new_match_is_redacted_even_with_inline_allow(self):
        self.fixture.write_text(self.sample('A') + self.sample('B'))
        self.stage()
        result = self.scan()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('fixture.dart:generic-api-key:2', result.stderr)
        self.assertNotIn(hashlib.sha256(b'B').hexdigest(), result.stdout + result.stderr)

    def test_extra_external_exception_is_rejected(self):
        self.ignore.write_text(self.ignore.read_text() + 'unreviewed.dart:generic-api-key:2\n')
        self.stage()
        result = self.scan()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('fingerprints differ', result.stderr)

    def test_obsolete_review_is_rejected(self):
        self.fixture.write_text('// Fixture removed.\n')
        self.stage()
        result = self.scan()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('stale', result.stderr)


if __name__ == '__main__':
    unittest.main()
