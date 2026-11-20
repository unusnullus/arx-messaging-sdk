#!/usr/bin/env bash
# AM-1809 — builds the browser layer (web/, wasm-bindgen) into lib/src/web/pkg/.
# Needs: rustup (toolchain from web/rust-toolchain.toml, wasm32 target) and
#   cargo install wasm-bindgen-cli --version 0.2.100 --locked
#
# In GitHub Actions a runner without wasm-bindgen gets it installed at that
# version; on a developer machine a missing one fails with the command above.
set -euo pipefail
cd "$(dirname "$0")/.."
if [ -d "${HOME}/.cargo/bin" ]; then
  export PATH="${HOME}/.cargo/bin:${PATH}"
fi
if ! command -v wasm-bindgen >/dev/null 2>&1; then
  if [ "${GITHUB_ACTIONS:-}" = "true" ]; then
    # From web/, so cargo runs under the toolchain web/rust-toolchain.toml pins: a runner whose rustup was
    # installed without a default toolchain has no other.
    (cd web && cargo install wasm-bindgen-cli --version 0.2.100 --locked)
  else
    echo "FAIL  wasm-bindgen is not installed: cargo install wasm-bindgen-cli --version 0.2.100 --locked" >&2
    exit 1
  fi
fi
test "$(wasm-bindgen --version)" = 'wasm-bindgen 0.2.100'
# Use stable source paths in Rust diagnostics embedded in the module.
export CARGO_ENCODED_RUSTFLAGS="--remap-path-prefix=$(pwd -P)=/arx"$'\x1f'"--remap-path-prefix=${CARGO_HOME:-$HOME/.cargo}=/cargo"$'\x1f''--cfg'$'\x1f''getrandom_backend="wasm_js"'
(cd web && cargo build --locked --target wasm32-unknown-unknown --release)
wasm-bindgen --target web --out-dir lib/src/web/pkg \
  web/target/wasm32-unknown-unknown/release/arx_signal_web.wasm
gzip -9c lib/src/web/pkg/arx_signal_web_bg.wasm | wc -c | awk '{printf "arx_signal_web_bg.wasm: %d bytes gzipped\n", $1}'
