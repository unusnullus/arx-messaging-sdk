import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:math';

import 'package:crypto/crypto.dart';
import 'package:dart_pusher_channels/dart_pusher_channels.dart';

/// How long a close handshake may take before the underlying TCP socket is
/// destroyed. `WebSocket.close` completes only after the peer answers. A
/// half-open Windows socket never does, and waiting on that future is what
/// left the original connection in place while the channel was already
/// unsubscribed.
const Duration _windowsCloseTimeout = Duration(seconds: 2);

const String _webSocketGuid = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';

/// Native arm. Not the library's connection: closing that one leaves an upgrade
/// the server never answers open for good.
PusherChannelsConnection openPusherConnection(Uri uri) {
  if (Platform.isWindows) return WindowsPusherConnection(uri: uri);
  return NativePusherConnection(uri: uri);
}

/// Every system but Windows: `dart:io` makes the upgrade, as it did for the
/// library's connection, so the server is asked for the same (compression too).
class NativePusherConnection extends _IoPusherConnection {
  NativePusherConnection({required super.uri});

  @override
  Future<_Opened> _upgrade() async => (webSocket: await WebSocket.connect('$uri', customClient: _client), raw: null);
}

/// `dart:io` socket for the Windows realtime connection.
///
/// The library's `WebSocketChannel` close waits on the peer. On Windows that
/// wait does not finish, so a reconnect keeps the old socket and never
/// reaches a new subscription. The call then arrives only on the HTTP drain
/// that follows the heartbeat warning. This close returns without waiting,
/// and destroys the TCP socket when the peer does not answer.
///
/// No WebSocket `pingInterval`. Dart closes the socket when a protocol pong
/// does not arrive within a second interval, and channel traffic does not
/// reset that timer, so a live subscription was torn down on the same clock
/// as the heartbeat. The server already sends protocol pings; this socket
/// answers them. `pusher:ping` is the library's keepalive.
class WindowsPusherConnection extends _IoPusherConnection {
  WindowsPusherConnection({required super.uri});

  @override
  Future<_Opened> _upgrade() => _upgradeWithRawSocket(uri, _client);
}

/// [raw] where the TCP socket has to be destroyed by hand.
typedef _Opened = ({WebSocket webSocket, Socket? raw});

abstract class _IoPusherConnection implements PusherChannelsConnection {
  _IoPusherConnection({required this.uri});

  final Uri uri;

  bool _closed = false;
  bool _opening = false;

  Future<_Opened> _upgrade();

  /// Makes the upgrade, of this connection alone: ending it ends the request.
  final HttpClient _client = HttpClient()..connectionTimeout = const Duration(seconds: 20);

  /// The TCP sockets of the attempt under way, more than one after a redirect. [_client] doesn't end one that waits for the server's
  /// TLS answer, nor one that was only just asked for.
  final Set<RawSocket> _connecting = Set<RawSocket>.identity();

  /// The upgrade is through: what the zone sees from now on isn't this attempt's.
  bool _handedOver = false;

  /// [HttpClient] hands no socket out before TLS is through. A zone sees it pass by as soon as it is connected, and leaves the
  /// certificate check alone. This rests on how `dart:io` is built inside; given_up_attempt_test.dart fails if that changes.
  late final ZoneSpecification _seesSocket = ZoneSpecification(
    runUnary: <R, T>(Zone _, ZoneDelegate parent, Zone zone, R Function(T) callback, T argument) {
      if (!_handedOver && argument is RawSocket && argument is! RawSecureSocket) {
        _connecting.add(argument);
        if (_closed || !_opening) _giveUp();
      }
      return parent.runUnary(zone, callback, argument);
    },
  );

  void _giveUp() {
    for (final RawSocket socket in _connecting) {
      unawaited(socket.close());
    }
    _connecting.clear();
  }

  WebSocket? _socket;
  Socket? _raw;
  StreamSubscription<dynamic>? _subscription;
  final List<String> _pending = <String>[];

  @override
  void connect({
    required PusherChannelsConnectionOnDoneCallback onDoneCallback,
    required PusherChannelsConnectionOnErrorCallback onErrorCallback,
    required PusherChannelsConnectionOnEventCallback onEventCallback,
  }) {
    if (_closed) {
      throw const PusherChannelsWebSocketConnectionWasClosedException();
    }
    if (_socket != null || _opening) return;
    _opening = true;
    unawaited(_open(onDoneCallback: onDoneCallback, onErrorCallback: onErrorCallback, onEventCallback: onEventCallback));
  }

  Future<void> _open({
    required PusherChannelsConnectionOnDoneCallback onDoneCallback,
    required PusherChannelsConnectionOnErrorCallback onErrorCallback,
    required PusherChannelsConnectionOnEventCallback onEventCallback,
  }) async {
    try {
      final _Opened opened = await runZoned(_upgrade, zoneSpecification: _seesSocket);
      _handedOver = true;
      _connecting.clear();
      if (_closed) {
        _abandon(opened.webSocket, opened.raw);
        return;
      }
      _socket = opened.webSocket;
      _raw = opened.raw;
      _opening = false;
      for (final String pending in _pending) {
        opened.webSocket.add(pending);
      }
      _pending.clear();
      _subscription = opened.webSocket.listen(
        (dynamic event) {
          if (_closed) return;
          if (event is String) {
            onEventCallback(event);
          } else if (event is List<int>) {
            onEventCallback(utf8.decode(event));
          }
        },
        onDone: () {
          if (_closed) return;
          onDoneCallback();
        },
        onError: (Object error, StackTrace trace) {
          if (_closed) return;
          onErrorCallback(error, trace);
        },
        cancelOnError: true,
      );
    } catch (error, trace) {
      _opening = false;
      _giveUp();
      _pending.clear();
      if (_closed) return;
      onErrorCallback(error, trace);
    }
  }

  @override
  void sendEvent(String eventEncoded) {
    if (_closed) {
      throw const PusherChannelsWebSocketConnectionWasClosedException();
    }
    final WebSocket? socket = _socket;
    if (socket == null) {
      _pending.add(eventEncoded);
      return;
    }
    socket.add(eventEncoded);
  }

  @override
  void ping() => sendEvent('{"event":"pusher:ping","data":{}}');

  @override
  Future<void> close() async {
    if (_closed) return;
    _closed = true;
    _pending.clear();
    if (_opening) {
      _client.close(force: true);
      _giveUp();
    }
    await _subscription?.cancel();
    final WebSocket? socket = _socket;
    final Socket? raw = _raw;
    _socket = null;
    _raw = null;
    if (socket == null) return;
    _abandon(socket, raw);
  }

  /// Returns as soon as the close is *started*. The handshake itself is not
  /// awaited: a peer that never answers must not keep this connection, or the
  /// next connect stays on the same fd. If the close future fails or is still
  /// pending when [_windowsCloseTimeout] elapses, the TCP socket is destroyed
  /// so the fd cannot stay Established.
  void _abandon(WebSocket socket, Socket? raw) {
    var released = false;
    void abort() {
      if (released) return;
      released = true;
      raw?.destroy();
    }

    final Future<dynamic> closing = socket.close().then<dynamic>((dynamic value) {
      released = true;
      return value;
    }, onError: (Object _) => abort());
    unawaited(
      closing.timeout(
        _windowsCloseTimeout,
        onTimeout: () {
          abort();
          return null;
        },
      ),
    );
  }
}

/// Client handshake, kept here so the TCP socket stays reachable.
/// `WebSocket.connect` does not return the socket, and without it a timed-out
/// close cannot abort the fd.
Future<_Opened> _upgradeWithRawSocket(Uri uri, HttpClient client) async {
  if (!uri.isScheme('ws') && !uri.isScheme('wss')) {
    throw WebSocketException("Unsupported URL scheme '${uri.scheme}'");
  }
  final Uri httpUri = uri.replace(scheme: uri.isScheme('wss') ? 'https' : 'http');
  try {
    final String key = base64Encode(List<int>.generate(16, (_) => Random.secure().nextInt(256)));
    final HttpClientRequest request = await client.openUrl('GET', httpUri);
    if (httpUri.userInfo.isNotEmpty) {
      request.headers.set(HttpHeaders.authorizationHeader, 'Basic ${base64Encode(utf8.encode(httpUri.userInfo))}');
    }
    request.headers
      ..set(HttpHeaders.connectionHeader, 'Upgrade')
      ..set(HttpHeaders.upgradeHeader, 'websocket')
      ..set('Sec-WebSocket-Key', key)
      ..set(HttpHeaders.cacheControlHeader, 'no-cache')
      ..set('Sec-WebSocket-Version', '13');
    final HttpClientResponse response = await request.close();
    final List<String>? connection = response.headers[HttpHeaders.connectionHeader];
    final bool upgraded =
        connection != null &&
        connection.any((String value) => value.toLowerCase().split(',').any((String part) => part.trim() == 'upgrade'));
    final String? accept = response.headers.value('Sec-WebSocket-Accept');
    final String expected = base64Encode(sha1.convert(utf8.encode('$key$_webSocketGuid')).bytes);
    if (response.statusCode != HttpStatus.switchingProtocols ||
        !upgraded ||
        response.headers.value(HttpHeaders.upgradeHeader)?.toLowerCase() != 'websocket' ||
        accept != expected) {
      final Socket raw = await response.detachSocket();
      raw.destroy();
      throw WebSocketException('Connection to $uri was not upgraded to websocket', response.statusCode);
    }
    final Socket raw = await response.detachSocket();
    return (webSocket: WebSocket.fromUpgradedSocket(raw, serverSide: false), raw: raw);
  } finally {
    // The upgraded socket was detached, so closing the client does not close it.
    // close() is synchronous in dart:io; it does not return a future.
    client.close();
  }
}
