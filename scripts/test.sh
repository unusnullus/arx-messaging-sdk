#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
dart pub get --no-example --enforce-lockfile
python3 scripts/verify_source.py
python3 scripts/verify_dependencies.py
for package in pipe_log comm_pipe arx_signal_rust signal_crypto signal_secure_messenger; do
  (cd "packages/$package" && dart test)
done
cargo test --locked --manifest-path packages/arx_signal_rust/rust/Cargo.toml
(cd examples/local_delivery && dart run bin/main.dart)
