/// PRD-279E E.1 — the built-in HTTP fallbacks the transports use when their
/// config injects no `post` / `get`. A **conditional barrel**: the compiler
/// selects exactly one arm per target, so `dart:io` never enters a browser
/// compile unit (a `kIsWeb` branch would not remove the import — PRD-279E D7).
///
/// - `default_http_io.dart` — native. `dart:io`'s `HttpClient`; the code the
///   two transports carried privately before this seam, moved unchanged.
/// - `default_http_web.dart` — browser. No built-in client: it throws, naming
///   the config field a browser composition root must inject.
///
/// Both arms declare the same public surface; the arm-parity test pins it.
library;

export 'default_http_io.dart' if (dart.library.js_interop) 'default_http_web.dart';
