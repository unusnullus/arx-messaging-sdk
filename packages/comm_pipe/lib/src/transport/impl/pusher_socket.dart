/// The realtime socket `dart_pusher_channels` connects with.
///
/// A conditional barrel, same shape as [default_http.dart]: the compiler
/// selects one arm, so `dart:io` never enters a browser compile unit.
///
/// - `pusher_socket_io.dart` — native. Windows uses `dart:io` `WebSocket`
///   with a close that does not wait on a dead peer. Every other native
///   target keeps the library's `WebSocketChannel`.
/// - `pusher_socket_web.dart` — browser. The library's `WebSocketChannel`.
library;

export 'pusher_socket_io.dart' if (dart.library.js_interop) 'pusher_socket_web.dart';
