# Extraction provenance

This record describes the initial import from ARX. For current dependencies,
see the [workspace lockfile](../pubspec.lock) and the
[example lockfile](../packages/arx_signal_rust/example/pubspec.lock).

Source: `unusnullus/arx-messnenger`, commit
`120be8e734dae17f81cf31f26d1416ff6a77775e`.
At extraction, the five source package trees and the application lock matched the frozen
`a926b7f7e21d96f9e1c469ad0b557823b4bddd28` baseline.

`provenance/source-manifest.json` lists every exported source file, original and
current SDK SHA-256, and deliberate changes. The original digest and revision stay fixed after extraction. See the [contribution guide](../CONTRIBUTING.md) for changes made in the SDK. Verifying a shipped binary also requires the application artifact.

## Original snapshot

The extraction preserved the production Dart, Rust and WebAssembly sources,
generated bindings, fixtures and test assertions. Two dependency injection
tests closed their temporary databases before deletion for Windows compatibility.
Packaging changes covered workspace resolution, optional host checks, standalone
tooling, documentation and developer tools. The tools defaulted to loopback
endpoints and empty credentials.

The workspace lockfile retained 88 hosted packages for the runtime, build hooks
and default tests. The device example retained 59 external dependencies and
the baseline CocoaPods lockfile. The compatibility-only 0.106.2 crate used a
lockfile captured in an isolated baseline run. All six fixtures passed before
and after extraction. See the [baseline results](validation.md).

The extraction snapshot predates the current first-party license declaration.
See [LICENSE](../LICENSE) and [NOTICE](../NOTICE).
