# Building and testing

## Use the SDK from an application

Pin each SDK package to the same full 40-character Git commit and commit the application’s `pubspec.lock`. Pub resolves dependencies for the application. The SDK workspace lockfile records the versions used to develop and test the SDK.

Flutter 3.41.6 (Dart 3.11.4) compiles the Dart sources and uses the Signal artifact from that
same commit. A normal `flutter pub get` needs read access to the SDK. The
libraries and browser files are ordinary Git blobs. No LFS checkout, artifact
download, Rust, Cargo or protoc step belongs in a consumer build. Keep the
normal Flutter platform SDK and linker for the application itself.

| Consumer target | Native artifact producer | Minimum supported target |
| --- | --- | --- |
| Linux x64, arm64 | Ubuntu 24.04 x64 and ARM runners respectively | glibc 2.39 (Ubuntu 24.04, Debian 13) |
| Android arm64-v8a, armeabi-v7a, x86_64 | Ubuntu 24.04 x64, NDK 28.2.13676358 | API 24, ELF segments aligned to at least 16 KiB |
| iOS arm64 device, arm64 and x86_64 simulators | macOS with Xcode 26.6 | iOS 16.4 |
| macOS arm64 and x86_64 | macOS with Xcode 26.6 | macOS 12.0 |
| Windows x64 | Windows Server 2022, MSVC | Windows 10 1809 (17763) |
| Browser | Ubuntu 24.04 x64 | ES module and WebAssembly |

Serve `arx_signal_web.js` and `arx_signal_web_bg.wasm` together from the
package's `lib/src/web/pkg/` directory. Pass the served JS URL as
`webModuleUrl` to `initArxSignalRust`. The browser fetches the adjacent WASM.
Native Assets selects one binary per OS, architecture and Apple SDK, verifies
its SHA-256 and matches the Rust and generated bridge sources to the manifest
before registering the code asset. A missing or stale artifact fails the build.

## Maintain and rebuild Signal

The SDK producer uses Rust 1.96.0, protoc 33.0, the pinned Cargo locks and a
native compiler. `ARX_SIGNAL_RUST_BUILD_FROM_SOURCE=1` selects the original
FRB builder when invoking the hook directly. Flutter filters custom process
environment variables for build hooks. For a source build through Flutter or
Dart, also set this in the root pubspec of the workspace being built (CI sets it
in its temporary checkout):

```yaml
hooks:
  user_defines:
    arx_signal_rust:
      build_from_source: true
```

From the SDK root, run the producer on each host above. Install each requested
Rust target with `rustup target add --toolchain 1.96.0 TARGET` (use
`wasm32-unknown-unknown` for web). With no target argument the script builds
every supported target for that host.

```sh
bash packages/arx_signal_rust/tool/build_prebuilt.sh --stage /tmp/shards TARGET
# After collecting all eleven target directories and the web directory:
bash packages/arx_signal_rust/tool/build_prebuilt.sh --assemble --stage /tmp/shards
```

The [Signal prebuilt artifacts workflow](../.github/workflows/prebuilt.yml)
builds the same targets. A manual run
can open a refresh PR when artifacts change and repository settings allow
GitHub Actions to create pull requests. If that permission is disabled, a
maintainer can open the PR from the refresh branch pushed by the workflow.
Review the new hashes and
consumer checks before updating a downstream pin. A platform minimum is a
build and support contract; a successful test on a current runner alone does
not demonstrate execution on every historical OS version.

The browser files depend on the checkout's absolute path: the same sources give
other bytes in another directory. The committed files are built by the workflow
on GitHub's Ubuntu 24.04 runner, in `/home/runner/work/arx-messaging-sdk/arx-messaging-sdk`,
so refresh them through the workflow, not with a local build.

## Run the checks

From the repository root, install the Python dependencies in a virtual environment
and run the default checks.

```sh
python3 -m venv .venv
. .venv/bin/activate
pip install -r scripts/requirements.txt
dart pub get --no-example --enforce-lockfile
python3 scripts/verify_dependencies.py
python3 scripts/verify_source.py
bash scripts/test.sh
```

`--no-example` deliberately keeps the optional Flutter device app out of the
pure-Dart resolution. Run tests from each package directory: some preserved
contract tests inspect package-relative fixtures. No live server suites run by
default. Never enable `COMM_PIPE_RUN_LIVE_INTEGRATION` against production as a
substitute for local verification.

When rebuilding from source, the original
`scripts/ci/ensure_arx_signal_rust_toolchain.sh` is included with its checksum-
verified bootstrap downloads. It can install missing tools on GitHub Actions;
on developer machines it reports missing tools. Ensure `protoc --version` is
`libprotoc 33.0`. Honor both Cargo lockfiles with `--locked` when building directly.

For browser tests:

```sh
rustup target add --toolchain 1.96.0 wasm32-unknown-unknown
cargo +1.96.0 install wasm-bindgen-cli --version 0.2.100 --locked
bash scripts/test_web.sh
SDK_BROWSER=firefox bash scripts/test_web.sh
```

The generated JS/WASM goes to `packages/arx_signal_rust/lib/src/web/pkg/`.
The consuming web app must serve both files and configure the module URL;
the package test server's default is not an application deployment URL.

The native bridge is generated with `flutter_rust_bridge_codegen` 2.13.0 using
`packages/arx_signal_rust/flutter_rust_bridge.yaml`:

```sh
cargo +1.96.0 install flutter_rust_bridge_codegen --version 2.13.0 --locked
cargo +1.96.0 install cargo-expand --version 1.0.127 --locked
rustup component add rustfmt --toolchain 1.96.0
bash scripts/regenerate_bridge.sh
```

Do not accept changed bridge output or Cargo locks just to make a build pass.
Review and record differences; the extraction preserves the committed bridge.
The Rust crate contains its protobuf generation inputs and pinned upstream patch.

The [device example](../packages/arx_signal_rust/example/README.md) tests the
Signal bridge. Run `flutter pub get --enforce-lockfile` in its directory, then
run the integration tests on a dedicated test device. These tests do not cover
application lifecycle or database upgrades.

The [validation workflow](../.github/workflows/validate.yml) defines the
current CI jobs. Check the [workflow runs](https://github.com/unusnullus/arx-messaging-sdk/actions/workflows/validate.yml)
for results on a specific commit. The [extraction results](validation.md)
describe the initial import only.

Run `dart run bin/main.dart` from `examples/local_delivery` to try the
[local delivery example](../examples/local_delivery/README.md) with simulated
transport.

Run `python3 scripts/check_analysis.py` after resolving the workspace and
device example. The script compares diagnostics with the
[analyzer baseline](../provenance/analyzer-baseline.json) and fails on new
diagnostics, including unused imports.

`python3 scripts/collect_licenses.py` regenerates the inventory from the locked public
package metadata and the reviewed upstream documents indexed in
`provenance/registry-license-sources.json`. Keep the retained texts with NOTICE.
Stage the exact candidate and run `python3 scripts/scan_secrets.py` with gitleaks
8.30.1 on PATH. Only reviewed, file-hash-bound synthetic fixture findings pass.

After creating a local candidate commit, run `python3 scripts/check_git_consumer.py`.
It resolves the SDK through Git in a separate temporary consumer, verifies the pin
and dependency identities, then runs encrypted delivery and the public store contract.
