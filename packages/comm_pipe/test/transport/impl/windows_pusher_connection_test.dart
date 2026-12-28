import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:comm_pipe/src/transport/impl/pusher_socket_io.dart';
import 'package:crypto/crypto.dart';
import 'package:test/test.dart';

void main() {
  test('a frame sent on the Windows socket arrives, and close returns without the peer', () async {
    final HttpServer server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
    final Completer<WebSocket> accepted = Completer<WebSocket>();
    final Completer<String> frame = Completer<String>();
    server.listen((HttpRequest request) async {
      final WebSocket socket = await WebSocketTransformer.upgrade(request);
      if (!accepted.isCompleted) accepted.complete(socket);
      socket.listen((dynamic event) {
        if (!frame.isCompleted) frame.complete('$event');
      });
    });

    final WindowsPusherConnection connection = WindowsPusherConnection(uri: Uri.parse('ws://127.0.0.1:${server.port}/app/test'));
    final Completer<Object> failed = Completer<Object>();
    final Completer<String> incoming = Completer<String>();
    connection.connect(
      onDoneCallback: () {},
      onErrorCallback: (dynamic error, StackTrace _) {
        if (!failed.isCompleted) failed.complete(error);
      },
      onEventCallback: (String event) {
        if (!incoming.isCompleted) incoming.complete(event);
      },
    );

    final WebSocket peer = await accepted.future.timeout(const Duration(seconds: 2));
    connection.sendEvent('{"event":"client-ping","data":{}}');
    expect(await frame.future.timeout(const Duration(seconds: 2)), '{"event":"client-ping","data":{}}');

    // A frame the server sends after the handshake must arrive. The opening
    // exchange is not enough: that is the part that was already working while
    // later channel publishes never reached the pipe.
    peer.add('{"event":"heartbeat","data":{}}');
    expect(await incoming.future.timeout(const Duration(seconds: 2)), '{"event":"heartbeat","data":{}}');

    final Future<void> closed = connection.close();
    await closed.timeout(const Duration(milliseconds: 500));
    expect(failed.isCompleted, isFalse);
    await peer.close();
    await server.close(force: true);
  });

  test('close ends the socket when the peer never answers the close frame', () async {
    final ServerSocket server = await ServerSocket.bind(InternetAddress.loopbackIPv4, 0);
    final Completer<({Future<void> ready, Future<void> readEnded})> accepted = Completer<({Future<void> ready, Future<void> readEnded})>();
    server.listen((Socket socket) {
      if (!accepted.isCompleted) accepted.complete(_holdOpen(socket));
    });

    final WindowsPusherConnection connection = WindowsPusherConnection(uri: Uri.parse('ws://127.0.0.1:${server.port}/app/test'));
    Object? failure;
    connection.connect(onDoneCallback: () {}, onErrorCallback: (dynamic error, StackTrace _) => failure = error, onEventCallback: (_) {});

    final ({Future<void> ready, Future<void> readEnded}) peer = await accepted.future.timeout(const Duration(seconds: 2));
    await peer.ready.timeout(const Duration(seconds: 2));
    await Future<void>.delayed(const Duration(milliseconds: 100));
    expect(failure, isNull);

    // The peer never writes a close frame. close() must return now, and the
    // client must end its side of the TCP connection rather than leave the
    // fd Established.
    await connection.close().timeout(const Duration(milliseconds: 500));
    await peer.readEnded.timeout(const Duration(seconds: 3));
    await server.close();
  });

  test('AM-5290: closing a connection whose upgrade is never answered ends it, so attempts do not pile up', () async {
    final ServerSocket server = await ServerSocket.bind(InternetAddress.loopbackIPv4, 0);
    int accepted = 0;
    int open = 0;
    server.listen((Socket socket) {
      accepted++;
      open++;
      socket.listen((_) {}, onDone: () => open--, onError: (Object _) => open--, cancelOnError: true);
    });
    final List<Object> reported = <Object>[];
    for (int i = 1; i <= 3; i++) {
      final WindowsPusherConnection connection = WindowsPusherConnection(uri: Uri.parse('ws://127.0.0.1:${server.port}/app/test'));
      connection.connect(
        onDoneCallback: () {},
        onErrorCallback: (dynamic error, StackTrace _) => reported.add('$error'),
        onEventCallback: (_) {},
      );
      while (accepted < i) {
        await Future<void>.delayed(const Duration(milliseconds: 10));
      }
      await connection.close().timeout(const Duration(milliseconds: 500));
    }
    await Future<void>.delayed(const Duration(milliseconds: 200));
    expect((accepted, open), (3, 0));
    expect(reported, isEmpty, reason: 'a close is not an error');
    await server.close();
  });
}

/// Completes the opening handshake, then keeps reading without answering a
/// close frame. [readEnded] completes when the client shuts its side.
({Future<void> ready, Future<void> readEnded}) _holdOpen(Socket socket) {
  final Completer<void> handshake = Completer<void>();
  final Completer<void> readEnded = Completer<void>();
  final List<int> bytes = <int>[];
  socket.listen(
    (List<int> chunk) {
      if (handshake.isCompleted) return;
      bytes.addAll(chunk);
      final String head = utf8.decode(bytes, allowMalformed: true);
      final int end = head.indexOf('\r\n\r\n');
      if (end < 0) return;
      final RegExpMatch? key = RegExp(
        r'^sec-websocket-key:\s*(\S+)',
        caseSensitive: false,
        multiLine: true,
      ).firstMatch(head.substring(0, end));
      if (key == null) {
        socket.destroy();
        handshake.completeError(StateError('no websocket key'));
        return;
      }
      final String accept = base64Encode(sha1.convert(utf8.encode('${key.group(1)}$_guid')).bytes);
      socket.add(
        utf8.encode(
          'HTTP/1.1 101 Switching Protocols\r\n'
          'Connection: upgrade\r\n'
          'Upgrade: websocket\r\n'
          'Sec-WebSocket-Accept: $accept\r\n'
          '\r\n',
        ),
      );
      handshake.complete();
    },
    onDone: () {
      if (!readEnded.isCompleted) readEnded.complete();
    },
    onError: (Object error) {
      if (!handshake.isCompleted) handshake.completeError(error);
      if (!readEnded.isCompleted) readEnded.complete();
    },
  );
  return (ready: handshake.future, readEnded: readEnded.future);
}

const String _guid = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
