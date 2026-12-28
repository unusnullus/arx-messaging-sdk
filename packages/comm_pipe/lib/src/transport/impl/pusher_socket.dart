/// The realtime socket `dart_pusher_channels` connects with.
///
/// A conditional barrel, same shape as [default_http.dart]: the compiler
/// selects one arm, so `dart:io` never enters a browser compile unit.
///
/// - `pusher_socket_io.dart` — native. A `dart:io` `WebSocket` whose close
///   does not wait on a dead peer and ends an unanswered upgrade.
/// - `pusher_socket_web.dart` — browser. The library's `WebSocketChannel`.
library;

export 'pusher_socket_io.dart' if (dart.library.js_interop) 'pusher_socket_web.dart';
