#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../packages/arx_signal_rust"
[[ "$(flutter_rust_bridge_codegen --version)" == *"2.13.0"* ]]
[[ "$(cargo expand --version)" == "cargo-expand 1.0.127" ]]
rustfmt --version
flutter_rust_bridge_codegen generate
# Same post-generation formatting as the frozen ARX source.
dart format --line-length 140 lib/src/rust
python3 ../../scripts/verify_source.py
