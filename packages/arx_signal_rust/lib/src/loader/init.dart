import 'dart:typed_data';

import '../rust/frb_generated.dart';
import 'init_native.dart' if (dart.library.js_interop) 'init_web.dart' as impl;

/// Default URL of the browser build (`tool/build_web.sh` writes it to
/// lib/src/web/pkg/). `dart test -p chrome` serves it from here; a Flutter web
/// app copies pkg/ into its web/ directory and passes its own URL.
const defaultWebModuleUrl = 'packages/arx_signal_rust/src/web/pkg/arx_signal_web.js';

/// Loads the Rust library and makes the API ready. Call once, before any other
/// arx_signal_rust call.
///
/// Native targets go through flutter_rust_bridge (FFI). In the browser the
/// wasm-bindgen module at [webModuleUrl] is loaded instead (relative URLs
/// resolve against the page); the Dart API is the same.
/// True once [initArxSignalRust] has completed in this isolate. Synchronous
/// calls (`identityVerifySync`) need it.
bool get isArxSignalRustLoaded => ArxSignalRust.instance.initialized;

///
/// [webWasmBytes] is for a browser-target runtime that cannot fetch the
/// module's `.wasm` from beside it (Node, in the web compile probes): the
/// bytes are handed to the module instead. Ignored on native targets.
Future<void> initArxSignalRust({String webModuleUrl = defaultWebModuleUrl, Uint8List? webWasmBytes}) =>
    impl.init(webModuleUrl: webModuleUrl, webWasmBytes: webWasmBytes);
