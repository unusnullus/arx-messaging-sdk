# Building and testing

Use Flutter 3.41.6's Dart 3.11.4, Rust 1.96.0, protoc 33.0 and a native C/C++
toolchain. Flutter is needed for the optional device example; the five core
packages themselves do not depend on Flutter. Do not use floating Dart stable.

Install Python build-check dependencies in a virtual environment:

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

Rust build hooks compile the native code asset when needed. The original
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

The existing Flutter device smoke app is in `packages/arx_signal_rust/example`.
Resolve it with `flutter pub get --enforce-lockfile` and run its `integration_test` only on explicitly selected
test devices. It is not ARX and cannot certify application lifecycle or migration.

Native Linux/Windows/macOS and browser CI definitions use hosted runners, public
dependencies and no application secrets. Cross-platform build definitions alone
are not test results; executed results and outstanding targets are recorded in
`docs/validation.md`.

The local delivery example runs from `examples/local_delivery` with
`dart run bin/main.dart`. Its README describes the production components and
the simulated transport port precisely.

Run `python3 scripts/check_analysis.py` after resolving both the root and device
example. The 15 informational diagnostics are verified against the unchanged
ARX baseline; new diagnostics, including unused imports, fail the check.

`python3 scripts/collect_licenses.py` regenerates the draft license inventory
from the locked public package metadata. Some crate archives declare a license
but omit its text; these gaps are listed and remain publication-review inputs.
Stage the exact candidate and run `python3 scripts/scan_secrets.py` with gitleaks
8.30.1 on PATH. Only reviewed, file-hash-bound synthetic fixture findings pass.

After creating a local candidate commit, run `python3 scripts/check_git_consumer.py`.
It resolves the SDK through Git in a separate temporary consumer, verifies the pin
and dependency identities, then runs encrypted delivery and the public store contract.
