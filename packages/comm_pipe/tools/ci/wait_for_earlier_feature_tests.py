#!/usr/bin/env python3
"""AM-3361 -- one comm_pipe feature-tests job at a time, without cancelling any.

The live suites sign in to a fixed pool of production accounts, so two jobs
at once would re-key the same devices under each other. A job-level
`concurrency` group cannot be used: GitHub keeps one PENDING job per group and
CANCELS the one it evicts, and a cancelled check is not green (Guardian counts
only success, skipped and neutral).

Instead every job waits, in run-id order, until no EARLIER run of this workflow
still has a feature-tests job that has not completed. Run ids only grow, so the
order is total and nothing can deadlock: the earliest waits for no one.

Env: GITHUB_API_URL, GITHUB_REPOSITORY, GITHUB_RUN_ID, GITHUB_TOKEN (actions: read).
Exit 0 when it is this job's turn, 1 when --timeout passes first.
"""

import argparse
import datetime
import json
import os
import re
import sys
import time
from urllib.error import HTTPError
from urllib.request import HTTPRedirectHandler, Request, build_opener

JOB_NAME = 'feature-tests'
API = 'https://api.github.com'

# A run created longer ago than this is never waited for. GitHub can leave a
# run `queued` forever (two from 2026-08 still were when this shipped), and a
# lock that waits on one never opens. No real feature-tests job runs this long.
MAX_AGE = datetime.timedelta(hours=6)
NOT_FINISHED = ('queued', 'in_progress', 'waiting', 'pending', 'requested')


def _created(run):
    raw = run.get('created_at')
    return datetime.datetime.fromisoformat(raw.replace('Z', '+00:00')) if raw else None


def blocking_runs(runs, jobs_of, me, now=None):
    """Ids of runs earlier than `me` whose feature-tests job is not completed.

    `runs` is a list of run dicts ({id, status, created_at}); `jobs_of(run_id)`
    the run's job dicts ({name, status}). A run with no feature-tests job listed
    yet blocks, since it can still start one; a run older than MAX_AGE never does.
    """
    now = now or datetime.datetime.now(datetime.timezone.utc)
    blockers = []
    for run in runs:
        if run['id'] >= me or run.get('status') == 'completed':
            continue
        created = _created(run)
        if created is not None and now - created > MAX_AGE:
            continue
        jobs = [j for j in jobs_of(run['id']) if j.get('name') == JOB_NAME]
        if not jobs or any(j.get('status') != 'completed' for j in jobs):
            blockers.append(run['id'])
    return sorted(blockers)


class NoRedirects(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _get(repo, path, token):
    req = Request(f'{API}/repos/{repo}/actions/{path}', headers={'Accept': 'application/vnd.github+json'})
    req.add_unredirected_header('Authorization', f'Bearer {token}')
    try:
        with build_opener(NoRedirects).open(req, timeout=30) as resp:
            return json.load(resp)
    except HTTPError as error:
        error.close()
        raise


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--timeout', type=int, default=90 * 60, help='seconds to wait at most')
    parser.add_argument('--interval', type=int, default=30)
    parser.add_argument('--self-test', action='store_true')
    args = parser.parse_args()
    if args.self_test:
        return _self_test()

    repo = os.environ['GITHUB_REPOSITORY']
    if os.environ.get('GITHUB_API_URL', API).rstrip('/') != API:
        sys.exit('This queue requires the GitHub.com API.')
    if not re.fullmatch(r'[A-Za-z0-9-]+/[A-Za-z0-9_.-]+', repo) or repo.endswith(('/.', '/..')):
        sys.exit('Expected GITHUB_REPOSITORY in owner/repository form.')
    me = int(os.environ['GITHUB_RUN_ID'])
    token = os.environ['GITHUB_TOKEN']
    try:
        workflow_id = int(_get(repo, f'runs/{me}', token)['workflow_id'])
    except (OSError, ValueError, KeyError, TypeError):
        sys.exit('Cannot identify the current GitHub Actions workflow.')

    deadline = time.time() + args.timeout
    while True:
        try:
            runs = []
            for status in NOT_FINISHED:
                page = _get(repo, f'workflows/{workflow_id}/runs?status={status}&per_page=100', token)
                runs.extend(page.get('workflow_runs', []))
            blockers = blocking_runs(
                runs,
                lambda run_id: _get(repo, f'runs/{run_id}/jobs?per_page=100', token).get('jobs', []),
                me,
            )
        except Exception as e:  # noqa: BLE001 -- a flaky API read waits and retries, never skips the lock
            print(f'GitHub API read failed ({type(e).__name__}), retrying.', flush=True)
            blockers = None
        if blockers == []:
            print('No earlier feature-tests job is running: starting.', flush=True)
            return 0
        if time.time() >= deadline:
            print(f'Still waiting on earlier runs {blockers} after {args.timeout}s: giving up.', flush=True)
            return 1
        if blockers:
            print(f'Waiting for earlier feature-tests in runs {blockers}...', flush=True)
        time.sleep(args.interval)


def _self_test():
    jobs = {
        1: [{'name': JOB_NAME, 'status': 'completed'}],
        2: [{'name': JOB_NAME, 'status': 'in_progress'}],
        3: [{'name': 'unit-tests', 'status': 'in_progress'}],
        4: [{'name': JOB_NAME, 'status': 'queued'}],
    }
    now = datetime.datetime(2026, 10, 15, 16, 0, tzinfo=datetime.timezone.utc)
    recent = '2026-10-15T15:30:00Z'
    runs = [{'id': i, 'status': 'in_progress', 'created_at': recent} for i in (1, 2, 3, 4)]
    stale = [{'id': 2, 'status': 'queued', 'created_at': '2026-08-06T16:56:14Z'}]
    cases = [
        (blocking_runs(runs, jobs.get, 1, now), []),  # the earliest waits for no one
        (blocking_runs(runs, jobs.get, 4, now), [2, 3]),  # 1 finished its job; 3 has not started one yet
        (blocking_runs(runs, jobs.get, 3, now), [2]),  # a later run (4) never blocks
        (blocking_runs([{'id': 2, 'status': 'completed'}], jobs.get, 9), []),  # a finished run never blocks
        (blocking_runs(stale, jobs.get, 9, now), []),  # a run stuck queued for weeks never blocks
    ]
    failed = [i for i, (got, want) in enumerate(cases) if got != want]
    for i in failed:
        print(f'self-test case {i}: got {cases[i][0]}, want {cases[i][1]}')
    print('self-test', 'FAILED' if failed else 'passed')
    return 1 if failed else 0


if __name__ == '__main__':
    sys.exit(main())
