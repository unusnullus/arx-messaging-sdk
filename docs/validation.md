# Extraction baseline validation — 18 November 2026

These results apply to the [extraction snapshot](extraction.md). For current checks, see the [build guide](building.md).

The source package trees used for this comparison came from the frozen baseline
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

[Hosted validation](https://github.com/unusnullus/arx-messaging-sdk/actions/workflows/validate.yml) runs desktop and browser tests, unsigned mobile example builds, fixture compatibility, source scanning and binding regeneration. Consult the run for the exact SDK revision under review.

The [validation record](../provenance/validation-results.json) includes the
test counts, log digests and Git tree ID of the checkout used for the tests.
The commit listed as `equivalent_sdk_commit` has the same files and different
commit metadata. To check the snapshot in a full clone, compare the output
of this command with `clean_checkout_tree` in the record.

```sh
git rev-parse '51f119de2418d9ccb1ceb592b5484bfbe90ae2fc^{tree}'
```

Test upgrades, notifications and other application-specific flows in the
consuming application.
