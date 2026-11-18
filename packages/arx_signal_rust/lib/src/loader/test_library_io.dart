import 'dart:io';

import 'package:flutter_rust_bridge/flutter_rust_bridge_for_generated.dart';

const _stem = 'arx_signal_rust';

/// The build hook's output when the code runs outside a packaged app, or null
/// when there is none (packaged apps, where FRB's default loader applies).
///
/// - `dart test` / `dart run`: `.dart_tool/lib/` of the package being run.
/// - `flutter test` (the host tester sets `FLUTTER_TEST`):
///   `build/native_assets/<os>/` of the project being tested.
///
/// Both are relative to the working directory, which those tools set to the
/// package root.
ExternalLibrary? dartTestLibrary() {
  if (Platform.isAndroid || Platform.isIOS) return null;
  final name = Platform.isWindows
      ? '$_stem.dll'
      : Platform.isMacOS
      ? 'lib$_stem.dylib'
      : 'lib$_stem.so';
  final candidates = [
    '.dart_tool/lib/$name',
    if (Platform.environment.containsKey('FLUTTER_TEST')) 'build/native_assets/${Platform.operatingSystem}/$name',
  ];
  for (final path in candidates) {
    final file = File(path);
    if (file.existsSync()) return ExternalLibrary.open(file.absolute.path);
  }
  return null;
}
