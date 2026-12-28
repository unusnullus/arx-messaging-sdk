import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:comm_pipe/src/transport/impl/pusher_socket_io.dart';
import 'package:dart_pusher_channels/dart_pusher_channels.dart' show PusherChannelsConnection, PusherChannelsWebSocketConnection;
import 'package:test/test.dart';

import '../../fixtures/test_event_types.dart';

/// The connection of Android, iOS, macOS and Linux.
void main() {
  /// Accepts and never answers.
  Future<({ServerSocket socket, List<String> requests, int Function() open})> silent() async {
    final ServerSocket socket = await ServerSocket.bind(InternetAddress.loopbackIPv4, 0);
    final List<String> requests = <String>[];
    int open = 0;
    socket.listen((Socket peer) {
      open++;
      peer.listen(
        (List<int> bytes) => requests.add(utf8.decode(bytes)),
        onDone: () => open--,
        onError: (Object _) => open--,
        cancelOnError: true,
      );
    });
    addTearDown(socket.close);
    return (socket: socket, requests: requests, open: () => open);
  }

  Future<void> until(bool Function() done) async {
    for (int waited = 0; waited < 5000 && !done(); waited += 10) {
      await Future<void>.delayed(const Duration(milliseconds: 10));
    }
    expect(done(), isTrue);
  }

  /// What it reports, in order.
  List<String> connect(PusherChannelsConnection connection) {
    final List<String> reported = <String>[];
    runZonedGuarded(
      () => connection.connect(
        onDoneCallback: () => reported.add('done'),
        onErrorCallback: (dynamic error, StackTrace _) => reported.add('error'),
        onEventCallback: reported.add,
      ),
      (Object _, StackTrace _) {},
    );
    return reported;
  }

  test('the upgrade asks for the same as the connection of the library, compression included', () async {
    final server = await silent();
    final Uri uri = Uri.parse('ws://127.0.0.1:${server.socket.port}/app/key?client=dart&version=1.0&protocol=7');
    for (final PusherChannelsConnection connection in <PusherChannelsConnection>[
      PusherChannelsWebSocketConnection(uri: uri),
      NativePusherConnection(uri: uri),
    ]) {
      final int before = server.requests.length;
      connect(connection);
      await until(() => server.requests.length > before);
      unawaited(Future<void>.sync(connection.close));
    }
    List<String> lines(String request) =>
        const LineSplitter().convert(request).where((String line) => !line.toLowerCase().startsWith('sec-websocket-key:')).toList()..sort();
    expect(lines(server.requests.last), lines(server.requests.first));
    expect(lines(server.requests.last), contains(startsWith('sec-websocket-extensions: permessage-deflate')));
  }, testOn: '!windows');

  test('closing one whose upgrade is never answered ends it, and leaves the next one alone', () async {
    final server = await silent();
    final HttpServer answering = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
    addTearDown(() => answering.close(force: true));
    answering.listen((HttpRequest request) async {
      final WebSocket socket = await WebSocketTransformer.upgrade(request);
      socket.listen((dynamic frame) => socket.add('echo $frame'));
    });
    final PusherChannelsConnection hanging = openPusherConnection(Uri.parse('ws://127.0.0.1:${server.socket.port}/'));
    final List<String> ofHanging = connect(hanging);
    await until(() => server.requests.length == 1);

    final PusherChannelsConnection next = openPusherConnection(Uri.parse('ws://127.0.0.1:${answering.port}/'));
    final List<String> ofNext = connect(next);
    // One in its upgrade as well, one that is up.
    final PusherChannelsConnection alsoHanging = openPusherConnection(Uri.parse('ws://127.0.0.1:${server.socket.port}/'));
    final List<String> ofAlsoHanging = connect(alsoHanging);
    next.sendEvent('1');
    await until(() => ofNext.length == 1 && server.requests.length == 2);

    await Future<void>.sync(hanging.close).timeout(const Duration(milliseconds: 500));
    await until(() => server.open() == 1);
    next.sendEvent('2');
    await until(() => ofNext.length == 2);
    expect(ofNext, <String>['echo 1', 'echo 2']);
    expect(server.open(), 1);
    expect(ofHanging, isEmpty, reason: 'a close is not an error');
    expect(ofAlsoHanging, isEmpty);
    await alsoHanging.close();
    await until(() => server.open() == 0);
    await next.close();
  });

  test('attempts at a server that never answers do not pile up', () async {
    final server = await silent();
    final PusherProtocolInboundTransport transport = PusherProtocolInboundTransport.fromPusherChannels(
      runtimeConfig: PusherChannelsRuntimeConfig(
        scheme: 'ws',
        host: '127.0.0.1',
        port: server.socket.port,
        key: 'k',
        channelName: 'private-t',
        authEndpoint: Uri.parse('http://127.0.0.1:${server.socket.port}/auth'),
        connectTimeout: const Duration(milliseconds: 100),
        disconnectTimeout: const Duration(milliseconds: 50),
        healthLogInterval: Duration.zero,
        reconnectPolicy: const PusherInboundReconnectPolicy(initialDelay: Duration(milliseconds: 10), maxDelay: Duration(milliseconds: 10)),
      ),
      config: PusherInboundTransportConfig(registry: kTestEventTypeRegistry),
    );
    unawaited(transport.connect());
    int most = 0;
    await until(() {
      if (server.open() > most) most = server.open();
      return server.requests.length >= 8;
    });
    expect(most, lessThanOrEqualTo(2));
    await transport.dispose();
    await until(() => server.open() == 0);
  });
}
