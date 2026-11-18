# Candidate validation — 18 November 2026

Source package trees are unchanged from the AM-4189 frozen baseline
`a926b7f7e21d96f9e1c469ad0b557823b4bddd28`, exported from merged develop
`120be8e734dae17f81cf31f26d1416ff6a77775e`. Runtime and generated binding hashes
are checked separately from packaging adaptations.

| Check | Baseline | Candidate |
| --- | --- | --- |
| Default Dart suites | 1,923 pass, 5 skip | Same counts; no failures |
| Native Rust fixtures | 13 pass, 1 ignored generator | Same counts |
| Chrome interop/state/XEdDSA suite | 31 pass, 1 skipped generator | Same counts |
| Firefox 160.0.1 interop/state/XEdDSA suite | 31 pass, 1 skipped generator | Same counts |
| Fixture-only 0.106.2 compatibility project | 6 pass | 6 pass |
| Analyzer | 15 informational lints, no errors/warnings | Identical diagnostics; new example/support code clean |
| FFI regeneration | Committed source from FRB 2.13.0 | 7 generated files byte-identical after original 140-column formatting |
| Android arm64 example | Debug APK builds | Debug APK builds with the same resolved dependencies |
| iOS simulator example | Debug simulator app builds | Debug simulator app builds; Podfile.lock is identical |
| Local production-composition HTTP example | New extraction harness | Encrypted exchange, durable commit before ACK, duplicates, restart and reply pass |

A separate project resolved all five runtime packages and the test-support package
from one local Git SHA, without access to private ARX. Its encrypted HTTP example
passed, all 98 public EventStore contract cases passed, and shared hosted package
versions/sources/hashes matched the frozen baseline. `scripts/check_git_consumer.py`
reproduces this acceptance check.

The five Dart skips remain the original opt-in transcript/benchmark generator,
large AES-GCM vector and two stdout-interception cases. They were not added to
make extraction pass. A separate explicit `ARX_HOST_ROOT` run passed both SDK
and host wiring tests; the default standalone suite has no private host dependency.

The 0.106.2 fixture crate had no tracked Cargo.lock in ARX. Its lock was generated
in a separate unchanged baseline export, then copied to this candidate and tested
on both. This freezes a test-tool dependency resolution; it does not upgrade the
0.74.1 production engine.

The browser build uses wasm-bindgen 0.2.100 and produces JS/WASM locally. Native
and browser runs here used macOS arm64, Dart 3.11.4, Rust 1.96.0 and protoc 33.0.
The bridge regeneration also pins cargo-expand 1.0.127 and the Rust formatter.

The SDK now has a separate private GitHub repository.
[Hosted validation](https://github.com/unusnullus/arx-messaging-sdk/actions/workflows/validate.yml)
covers Linux/Windows/macOS, Chrome/Firefox, unsigned mobile example builds,
fixture compatibility, source scanning and reproducible bindings. Acceptance
requires every job to pass on the candidate revision; a local result alone does
not satisfy the hosted platform gate.
No app/device installation, real account, key, session or wallet was touched.
ARX integration, production browser storage, native extension lifecycle and
application upgrade acceptance remain later iterations.

## Clean checkout and final review

A separate clone at `fac423ce3a6a2040933057fb07f2dbb0e4c58908`, with an empty
Dart package cache, passed all 1,923 default tests (5 original skips), the local
HTTP example and the separate Git consumer's 98 public contract tests. Its Git
working tree remained clean. External hosted versions and Git revisions were
checked explicitly. Later candidate changes affect only CI/docs and a stronger
example assertion: both senders must actually reach `EventStatus.delivered`.
That assertion passed against both workspace and external Git dependencies.

Actionlint 1.7.12 accepted the CI workflow. Shell syntax and Python parsing passed.
Gitleaks 8.30.1 found no unreviewed findings in the staged snapshot; 22 exact,
hash-bound fixture/lock matches were reviewed. All 600 copied source files and
217 retained license/notice texts match their manifests.

See `provenance/validation-results.json` for counts and log digests. Results prove
package extraction and the exercised contracts, not a completed host cutover or
a guarantee covering unexecuted application scenarios. The hosted CI run and its
exact commit identify the accepted private candidate. Publication decisions remain
in AM-4193 and do not block private candidate preparation.

The initial three candidate commits were re-authored under the primary GitHub
account before acceptance. Their file trees did not change. Historical local
report hashes above remain evidence identifiers; subsequent hosted runs validate
the normalized history directly. ARX source history was not rewritten.

The [initial hosted run](https://github.com/unusnullus/arx-messaging-sdk/actions/runs/44296066577)
passed seven jobs, including Linux, macOS, Chrome/Firefox, Android/iOS builds,
fixture compatibility and binding regeneration. Windows exposed two existing DI
tests deleting open SQLite files during cleanup. Their teardown now awaits the
existing shutdown/close APIs before deleting test-owned temporary files; test
assertions and production implementations are unchanged. Python checks also
resolve Dart through PATH explicitly and normalize the Windows `.exe` suffix
so Dart's native-hook runner does not append a second extension. The
corrected candidate must pass the complete workflow before acceptance.
