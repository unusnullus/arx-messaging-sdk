/// AM-1809 — Signal protocol on signalapp/libsignal v0.110.0 (Rust): through
/// flutter_rust_bridge on native targets, through the wasm-bindgen layer in
/// web/ in the browser (same Dart API). Call [initArxSignalRust] once before
/// any other call.
///
/// Every operation takes the records it needs ([StoreSnapshot]) and returns
/// the records to write ([StoreChanges]); the caller owns persistence.
library;

export 'src/rust/api/protocol.dart';
export 'src/rust/api/signing.dart';
export 'src/rust/api/types.dart';
export 'src/loader/init.dart' show initArxSignalRust, isArxSignalRustLoaded, defaultWebModuleUrl;
export 'src/rust/frb_generated.dart' show ArxSignalRust;
