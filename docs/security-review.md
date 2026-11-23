# Source and fixture checks

The examples and default tests use synthetic data. Developer tools default to loopback endpoints and empty credentials. Use dedicated test accounts for explicitly enabled live suites.

Run `python3 scripts/scan_secrets.py` on the staged snapshot with Gitleaks 8.30.1. Reviewed fixture and lockfile matches are bound to their file, line, rule and file hash in `provenance/secret-scan-review.json`. Changes to those files require review. Treat all published fixture identities as disposable.

Dependency license texts are indexed under `provenance/` and retained in `third_party/licenses/`. See [NOTICE](../NOTICE) for attribution and [SECURITY.md](../SECURITY.md) for vulnerability reporting.
