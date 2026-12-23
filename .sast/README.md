# .sast/: SAST ignore files

Bypasses for the static security scans of this repository. Each file is in its scanner's own format and is read only by that scanner. Every entry is commented out: these files are examples until someone adds a real bypass.

**Fix the finding first.** Add an entry only for a false positive or an accepted risk, keep it as narrow as possible, and put the reason and issue reference in a comment above it.

| File | Scanner | Scope of one entry |
|---|---|---|
| `.gitleaksignore` | Gitleaks | one finding (`file:rule:line`) |
| `.trivyignore.yaml` | Trivy filesystem | one ID, optionally limited to paths; `expired_at` and `statement` required |
| `audit.toml` | cargo-audit | one RustSec advisory, every `Cargo.lock` |
| `.semgrepignore` | Semgrep | a whole path, every rule: only generated or vendored code, test fixtures, CI-only files |
| `zizmor.yml` | zizmor | one finding (`file:line`) per audit |

For one line of code, use `nosemgrep: <rule-id>` (Semgrep) on the flagged line instead.

Expiry exists only in Trivy (`expired_at`, required on every entry). After that date the finding is reported again. Review the other entries now and then.

Not checked by cargo-audit: `libsignal-protocol` is a git dependency (`signalapp/libsignal`), so watch its releases separately.
