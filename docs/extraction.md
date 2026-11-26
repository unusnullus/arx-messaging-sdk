# Extraction provenance

Source: `unusnullus/arx-messnenger`, commit
`120be8e734dae17f81cf31f26d1416ff6a77775e`.
At extraction, the five source package trees and the application lock matched the frozen
`a926b7f7e21d96f9e1c469ad0b557823b4bddd28` baseline.

`provenance/source-manifest.json` lists every exported source file, original and
current SDK SHA-256, and deliberate changes. The original digest and revision stay fixed after extraction. See the [contribution guide](../CONTRIBUTING.md) for changes made in the SDK. Verifying a shipped binary also requires the application artifact.

At the extraction baseline, production `lib/`, native Rust and WASM source, generated bindings, fixtures and
existing test assertions are retained unchanged. Two DI tests now close their
temporary databases before deletion, as Windows prohibits deleting open files.
Packaging changes are confined to workspace
resolution, optional host-path checks, standalone tooling/documentation and developer CLI defaults. Those
defaults use loopback endpoints and empty credentials rather than private backend
configuration. They are not the runtime configuration ARX injects.

The root lock retains the 88 hosted packages reachable by runtime, build hooks
and default package tests. Applicable application overrides are retained; unrelated
Flutter/application dependencies are excluded. Dependency role labels may change
in pubspec.lock, but version, source, content hash and package set are checked.

The extraction snapshot predates the current first-party license declaration.
See [LICENSE](../LICENSE) and the [third-party notices](../NOTICE).

The device-example lock preserves all 59 external dependencies from ARX. Its
CocoaPods lock matches the unchanged baseline build. The compatibility-only
0.106.2 crate now has a lock captured from an isolated baseline run; its six
fixtures pass before and after extraction. No runtime engine pin changed.
