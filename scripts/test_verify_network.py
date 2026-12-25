"""Exercise the actual urllib redirect policy without making network connections."""

import io
import os
import runpy
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch
from urllib.response import addinfourl

import verify_release as cli

QUEUE = Path(__file__).resolve().parents[1] / 'packages/comm_pipe/tools/ci/wait_for_earlier_feature_tests.py'
ASSET = cli.DOWNLOADS + 'verification-1.0.0-build.12/web-0.1.0.json'
CDN = 'https://release-assets.githubusercontent.com/download?signature=fixture'


def response(data=b'{}', location=None):
    headers = {'location': location} if location else {}
    result = addinfourl(io.BytesIO(data), headers, '', 302 if location else 200)
    result.msg = 'Found' if location else 'OK'
    return result


class NetworkTests(unittest.TestCase):
    def setUp(self):
        # Keep urllib's handlers, including redirect processing. Replace only the transport.
        transport = patch('urllib.request.AbstractHTTPHandler.do_open')
        self.http = transport.start()
        self.addCleanup(transport.stop)

    def test_only_sdk_urls_and_web_files(self):
        for url in ('file:///fixture', 'https://example.invalid/', cli.RELEASES + '.invalid/'):
            with self.assertRaises(ValueError):
                cli.github_json(url)
        for path in ('../other', '//example.invalid', 'version.json?other'):
            with self.assertRaises(ValueError):
                cli.live_web_file(path)
        self.http.assert_not_called()

    def test_asset_redirect_preserves_signed_url_without_authentication(self):
        self.http.side_effect = [response(location=CDN), response(b'{"version":"0.1.0"}')]
        self.assertEqual(cli.github_json(ASSET), {'version': '0.1.0'})
        requests = [call.args[1] for call in self.http.call_args_list]
        self.assertEqual([req.full_url for req in requests], [ASSET, CDN])
        self.assertTrue(all(not req.has_header('Authorization') for req in requests))

    def test_unexpected_redirects_are_blocked_before_following(self):
        for url in (
            'http://release-assets.githubusercontent.com/file',
            'https://release-assets.githubusercontent.com.invalid/file',
            'https://release-assets.githubusercontent.com@example.invalid/file',
            'file:///fixture',
        ):
            with self.subTest(url=url):
                self.http.reset_mock()
                self.http.side_effect = [response(location=url)]
                with self.assertRaises(cli.Unavailable):
                    cli.github_json(ASSET)
                self.http.assert_called_once()

    def test_no_second_hop(self):
        self.http.side_effect = [response(location=CDN), response(location=CDN + '2')]
        with self.assertRaises(cli.Unavailable) as error:
            cli.github_json(ASSET)
        self.assertEqual(self.http.call_count, 2)
        self.assertNotIn('signature', str(error.exception))

    def test_web_and_release_index_cannot_redirect_even_to_storage(self):
        self.http.side_effect = [response(location=CDN), response(location=CDN)]
        with self.assertRaises(cli.Unavailable):
            cli.live_web_file('version.json')
        with self.assertRaises(cli.Unavailable):
            cli.github_json(cli.RELEASES + '?page=1')
        self.assertEqual(self.http.call_count, 2)

    def queue(self, *args, **overrides):
        env = dict(GITHUB_REPOSITORY='example/sdk', GITHUB_RUN_ID='42', GITHUB_TOKEN='test-only')
        env.update(overrides)
        with patch.dict(os.environ, env, clear=True), patch('sys.argv', [str(QUEUE), *args]):
            with self.assertRaises(SystemExit) as result:
                runpy.run_path(str(QUEUE), run_name='__main__')
        return result.exception.code

    def test_queue_rejects_unexpected_environment_before_request(self):
        for url in ('file:///fixture', 'http://api.github.com', 'https://api.github.com.invalid'):
            self.assertNotEqual(self.queue(GITHUB_API_URL=url), 0)
        self.assertNotEqual(self.queue(GITHUB_REPOSITORY='owner/../other'), 0)
        self.http.assert_not_called()

    def test_queue_redirect_never_receives_token(self):
        redirect = response(location='https://example.invalid/')
        self.http.side_effect = [redirect]
        self.assertNotEqual(self.queue(), 0)
        self.assertTrue(redirect.closed)
        self.http.assert_called_once()
        req = self.http.call_args.args[1]
        self.assertEqual(req.full_url, 'https://api.github.com/repos/example/sdk/actions/runs/42')
        self.assertEqual(req.get_header('Authorization'), 'Bearer test-only')
        self.assertNotIn('Authorization', req.headers)

    def test_queue_retries_without_logging_sensitive_error_details(self):
        self.http.side_effect = [response(b'{"workflow_id":7}'), OSError('test-only')] + [
            response(b'{"workflow_runs":[]}') for _ in range(5)
        ]
        with patch('time.sleep') as sleep, redirect_stdout(io.StringIO()) as log:
            self.assertEqual(self.queue('--interval', '2', '--timeout', '5'), 0)
        sleep.assert_called_once_with(2)
        self.assertNotIn('test-only', log.getvalue())

    def test_failed_poll_cannot_bypass_queue(self):
        self.http.side_effect = [response(b'{"workflow_id":7}'), response(location=CDN)]
        with redirect_stdout(io.StringIO()):
            self.assertEqual(self.queue('--timeout', '0'), 1)
        self.assertEqual(self.http.call_count, 2)

    def test_running_feature_tests_block_the_next_job(self):
        self.http.side_effect = [
            response(b'{"workflow_id":7}'),
            response(b'{"workflow_runs":[{"id":41,"status":"in_progress"}]}'),
            *[response(b'{"workflow_runs":[]}') for _ in range(4)],
            response(b'{"jobs":[{"name":"feature-tests","status":"in_progress"}]}'),
        ]
        with redirect_stdout(io.StringIO()) as log:
            self.assertEqual(self.queue('--timeout', '0'), 1)
        self.assertIn('[41]', log.getvalue())
        self.assertEqual(
            self.http.call_args.args[1].full_url,
            'https://api.github.com/repos/example/sdk/actions/runs/41/jobs?per_page=100',
        )
