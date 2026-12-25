# Source and fixture checks

The examples and default tests use synthetic data. Developer tools default to loopback endpoints and empty credentials. Use dedicated test accounts for explicitly enabled live suites.

## Reviewing Gitleaks findings

Treat all published fixture identities as disposable. Never fund or reuse them.

External directory scans use exact `path:rule:line` fingerprints in
[`.sast/.gitleaksignore`](../.sast/.gitleaksignore). A fingerprint still matches
if the value on that line changes. The required `source-safety` job therefore
scans the staged snapshot with Gitleaks 8.30.1 and the default rules, ignoring
both the exception list and inline allowances. It checks every result against
[`provenance/secret-scan-review.json`](../provenance/secret-scan-review.json),
including the SHA-256 of the entire file. Both lists must match the scan.

When a reviewed file changes, inspect its complete diff and confirm the origin
of every finding before updating any hashes. Remove stale entries from both
lists. For a new exception, document the reason and issue above the fingerprint
and record the reviewed file hash in the JSON. Stage the files and both lists,
then run `python3 scripts/scan_secrets.py`. Run `python3 scripts/test_scan_secrets.py`
to exercise the gate with disposable data.

Dependency license texts are indexed under `provenance/` and retained in `third_party/licenses/`. See [NOTICE](../NOTICE) for attribution and [SECURITY.md](../SECURITY.md) for vulnerability reporting.
