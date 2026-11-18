# arx_signal_web_bench — AM-1809 Phase 0 spike 2

The bridge crate (`../rust`, libsignal v0.74.1) in the browser through a plain
wasm-bindgen export: no flutter_rust_bridge, no threads, no cross-origin
isolation needed. Measures size and speed only; the Dart-facing web bridge is
still open (see the commit that added this).

```bash
rustup target add wasm32-unknown-unknown
cargo install wasm-bindgen-cli --version 0.2.100 --locked
cargo build --target wasm32-unknown-unknown --release
wasm-bindgen --target web --out-dir www target/wasm32-unknown-unknown/release/arx_signal_web_bench.wasm
python3 -I www/serve.py 8765 www   # open http://localhost:8765, result in window.benchResult
```

Needs `.cargo/config.toml` (getrandom 0.3 `wasm_js` backend).
