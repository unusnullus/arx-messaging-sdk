/// PRD-279F §4.2 — gzip for Signal message payloads, per platform. A
/// **conditional barrel**: the compiler selects exactly one arm per target, so
/// `dart:io` never enters a browser compile unit (a `kIsWeb` branch would not
/// remove the import).
///
/// - `gzip_platform_io.dart` — native. `dart:io`'s `gzip`, the codec every
///   native client has always used: the code `CompressionService` carried
///   before this seam, moved unchanged.
/// - `gzip_platform_web.dart` — browser. `package:archive`'s pure-Dart codec at
///   level 6, wrapped to fail closed where archive's inflater does not: header
///   and trailer checked, output bounded by the declared size. Any gzip decoder
///   reads either arm's output, so browser and native clients interoperate —
///   the compressed bytes differ; the tests cross-decode both ways.
library;

export 'gzip_platform_io.dart' if (dart.library.js_interop) 'gzip_platform_web.dart';
