# Private candidate source review

The candidate starts with fresh Git history. Internal planning documents are
excluded explicitly in the source manifest. No application account stores, logs,
private signing files or application credentials are required by its CI.

Two developer CLI defaults contained application endpoints/credentials. Their
candidate versions use loopback endpoints and empty credentials. Production
library source and the host's injected configuration are unchanged. Live suites
remain opt-in and must only be configured with deliberately provisioned test data.

Gitleaks 8.30.1 found 21 matches in synthetic test fixtures and one public Cargo dependency-name match. Each reviewed exception
records exact file SHA-256, rule and line in `provenance/secret-scan-review.json`.
They are generated XEdDSA vectors, unit-test wallet inputs and fake literal keys.
No whole directory is exempted, and any edit to one of those files invalidates
its exception. Never fund or reuse fixture identities.

The dependency inventory covers runtime, tests, build hooks and the Flutter example.
Available license texts and nested notices are copied with content hashes. The supplemental registry evidence identifies upstream texts for crates missing a text in the original inventory. See [LICENSE](../LICENSE) for first-party terms. AM-4193 separately tracks the source scope of distributed applications. Technical scanning does not constitute that approval.
