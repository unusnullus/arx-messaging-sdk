import 'dart:typed_data';

import '../rust/frb_generated.dart';
import 'test_library_stub.dart' if (dart.library.io) 'test_library_io.dart';

/// In a Flutter app the build hook bundles the library where FRB's default
/// loader looks (`arx_signal_rust.framework`, `libarx_signal_rust.so`,
/// `arx_signal_rust.dll`). Under `dart test` the hook output lands in the
/// package's `.dart_tool/lib/` instead, which FRB does not search.
Future<void> init({required String webModuleUrl, Uint8List? webWasmBytes}) async {
  if (ArxSignalRust.instance.initialized) return;
  await ArxSignalRust.init(externalLibrary: dartTestLibrary());
}
