#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
dart pub get --no-example --enforce-lockfile
test "$(wasm-bindgen --version)" = 'wasm-bindgen 0.2.100'
bash packages/arx_signal_rust/tool/build_web.sh
(cd packages/arx_signal_rust && dart test -p "${SDK_BROWSER:-chrome}" \
  test/round_trip_test.dart test/interop_matrix_test.dart \
  test/cross_runtime_test.dart test/state_migration_test.dart test/xeddsa_test.dart)
