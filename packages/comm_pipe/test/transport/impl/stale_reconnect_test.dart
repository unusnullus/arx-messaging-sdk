import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:test/test.dart';

import '../../fixtures/test_event_types.dart';
import '../../helpers.dart';

/// A loopback Pusher server that counts sockets and subscriptions.
class _Server {
  HttpServer? _server;
  int port = 0;
  int connections = 0;
  final Map<WebSocket, int> subscriptions = <WebSocket, int>{};
  void Function()? onUpgrade;
  bool greets = true;
  Duration upgradeTakes = Duration.zero;

  int get live => subscriptions.length;
  int get liveSubscriptions => subscriptions.values.fold(0, (int all, int one) => all + one);

  Future<void> up() async {
    _server = await HttpServer.bind(InternetAddress.loopbackIPv4, port);
    port = _server!.port;
    _server!.listen(_handle);
  }

  Future<void> _handle(HttpRequest request) async {
    if (request.uri.path.startsWith('/app/') && WebSocketTransformer.isUpgradeRequest(request)) {
      connections++;
      onUpgrade?.call();
      if (upgradeTakes > Duration.zero) await _wait(upgradeTakes.inMilliseconds);
      final WebSocket socket = await WebSocketTransformer.upgrade(request);
      if (!greets) return unawaited(socket.close());
      subscriptions[socket] = 0;
      socket.add(
        jsonEncode(<String, dynamic>{
          'event': 'pusher:connection_established',
          'data': jsonEncode(<String, dynamic>{'socket_id': '1.$connections', 'activity_timeout': 120}),
        }),
      );
      socket.listen(
        (dynamic raw) {
          final Map<String, dynamic> frame = jsonDecode(raw as String) as Map<String, dynamic>;
          if (frame['event'] != 'pusher:subscribe') return;
          subscriptions[socket] = (subscriptions[socket] ?? 0) + 1;
          final Map<String, dynamic> data = (frame['data'] as Map<dynamic, dynamic>).cast<String, dynamic>();
          socket.add(
            jsonEncode(<String, dynamic>{'event': 'pusher_internal:subscription_succeeded', 'channel': data['channel'], 'data': '{}'}),
          );
        },
        onError: (_) => subscriptions.remove(socket),
        onDone: () => subscriptions.remove(socket),
      );
      return;
    }
    if (request.method == 'POST') {
      await utf8.decoder.bind(request).join();
      request.response
        ..statusCode = HttpStatus.ok
        ..headers.contentType = ContentType.json
        ..write(jsonEncode(<String, String>{'auth': 'k:s'}));
      await request.response.close();
      return;
    }
    request.response.statusCode = HttpStatus.notFound;
    await request.response.close();
  }

  void send(String id) {
    for (final WebSocket socket in subscriptions.keys) {
      socket.add(
        jsonEncode(<String, dynamic>{
          'event': 'direct_message',
          'channel': 'private-t',
          'data': jsonEncode(<String, dynamic>{'uuid': id, 'registration_id': 's1', 'timestamp': 123, 'payload': b64('{"text":"hi"}')}),
        }),
      );
    }
  }

  /// The sockets die, the way a lost network kills them.
  void dropSockets() {
    for (final WebSocket socket in subscriptions.keys.toList()) {
      unawaited(socket.close().catchError((Object _) {}));
    }
  }

  Future<void> close() async {
    dropSockets();
    await _server?.close(force: true);
    _server = null;
  }
}

class _Store extends InMemoryEventStore {
  int startWaitsMs = 0;

  @override
  Future<int> requeueInFlight() async {
    if (startWaitsMs > 0) await _wait(startWaitsMs);
    return super.requeueInFlight();
  }
}

Future<void> _wait(int ms) => Future<void>.delayed(Duration(milliseconds: ms));

Future<void> _until(bool Function() done, {int ms = 15000}) async {
  for (int waited = 0; waited < ms && !done(); waited += 5) {
    await _wait(5);
  }
  expect(done(), isTrue);
}

/// `dart_pusher_channels` does not cancel a reconnect it started when it is
/// told to disconnect: about a second after a dropped socket it would still
/// open a new one, so a stop discards that client. These run the real client and the real pipe against
/// a real socket, because the defect lives in how that client orders its work.
void main() {
  // The client's delay before its own reconnect, plus room to act on it.
  const int pastStaleReconnect = 1800;
  late _Server server;
  late CommPipe pipe;
  late PusherProtocolInboundTransport transport;
  late MockOutboundTransport outbound;
  late _Store store;
  late List<CommPipeConnectionState> states;
  late List<String> frames;
  late StreamSubscription<CommPipeConnectionState> watching;

  setUp(() async {
    server = _Server();
    await server.up();
    frames = <String>[];
    states = <CommPipeConnectionState>[];
    transport = PusherProtocolInboundTransport.fromPusherChannels(
      runtimeConfig: PusherChannelsRuntimeConfig(
        scheme: 'ws',
        host: '127.0.0.1',
        port: server.port,
        key: 'k',
        channelName: 'private-t',
        authEndpoint: Uri.parse('http://127.0.0.1:${server.port}/auth'),
        authBearerTokenProvider: () => 't',
        healthLogInterval: Duration.zero,
      ),
      config: PusherInboundTransportConfig(registry: kTestEventTypeRegistry),
    );
    transport.events.listen((RawInboundEvent event) => frames.add(event.id));
    outbound = MockOutboundTransport();
    store = _Store();
    pipe = CommPipe(
      config: const CommPipeConfig(batchIntervalMs: 50, processInterval: Duration(milliseconds: 100)),
      store: store,
      transports: TransportBundle(inbound: transport, outbound: outbound),
      registry: kTestEventTypeRegistry,
    );
    watching = pipe.onConnectionState().listen(states.add);
    await pipe.start();
    await pipe.waitForConnection();
  });

  tearDown(() async {
    await watching.cancel();
    pipe.stop();
    await server.close();
  });

  /// Exactly one live socket, subscribed once, delivering a frame once.
  Future<void> expectOneLiveSocket(String frame) async {
    await _until(() => pipe.connectionState == CommPipeConnectionState.connected && server.live == 1 && server.liveSubscriptions == 1);
    await _wait(pastStaleReconnect);
    expect(pipe.connectionState, CommPipeConnectionState.connected);
    expect(server.live, 1, reason: 'one socket');
    expect(server.liveSubscriptions, 1, reason: 'one subscription');
    server.send(frame);
    await _until(() => frames.contains(frame));
    await _wait(100);
    expect(frames.where((String id) => id == frame), hasLength(1), reason: 'one delivery');
  }

  /// The socket drops, and the pipe stops while the client's reconnect waits.
  Future<void> stopDuringStaleReconnect({bool networkGone = false}) async {
    server.dropSockets();
    if (networkGone) await server.close();
    await _wait(100);
    pipe.stop();
    expect(pipe.connectionState, CommPipeConnectionState.disconnected);
    await _wait(0); // The stop's own event.
    states.clear();
  }

  test('a stale reconnect that fails leaves the stopped pipe disconnected, and start() recovers it', () async {
    await stopDuringStaleReconnect(networkGone: true);
    await _wait(pastStaleReconnect);
    expect(states, isEmpty, reason: 'it used to read connecting, for good');
    expect(pipe.connectionState, CommPipeConnectionState.disconnected);

    await server.up();
    await pipe.start();
    await expectOneLiveSocket('after-failed');
  });

  test('stop() ends the stale reconnect', () async {
    await stopDuringStaleReconnect();
    await _wait(pastStaleReconnect);
    expect(states, isEmpty, reason: 'it used to read connected, with its inbound side off');
    expect(pipe.connectionState, CommPipeConnectionState.disconnected);
    expect(server.live, 0);
    expect(server.connections, 1, reason: 'the client used to open one more');

    await pipe.start();
    await expectOneLiveSocket('after-succeeded');
  });

  test('stop() and start() as the stale socket reaches the server ends with one live socket', () async {
    server.dropSockets();
    server.onUpgrade = () {
      server.onUpgrade = null;
      pipe.stop();
      unawaited(pipe.start());
    };
    await _until(() => server.connections >= 2);
    await expectOneLiveSocket('at-upgrade');
  });

  for (final int delay in <int>[0, 2, 5, 10, 25, 50]) {
    test('start() ${delay}ms after a stop as the stale socket was opened ends with one live socket', () async {
      server.dropSockets();
      server.onUpgrade = () {
        server.onUpgrade = null;
        pipe.stop();
      };
      await _until(() => server.connections == 2);
      if (delay > 0) await _wait(delay);
      await pipe.start();
      await expectOneLiveSocket('after-$delay');
    });
  }

  test('start() before the stale reconnect fires cancels it', () async {
    await stopDuringStaleReconnect();
    await pipe.start();
    await expectOneLiveSocket('before-stale');
    expect(server.connections, 2, reason: 'the first socket and the new one, no third');
  });

  test('a server that closes every socket before its greeting is not asked again after a stop', () async {
    server.greets = false;
    server.dropSockets();
    await _until(() => server.connections == 2);
    pipe.stop();
    await _wait(50);
    final int before = server.connections;
    await _wait(2 * pastStaleReconnect);
    expect(server.connections, before);

    server.greets = true;
    await pipe.start();
    await expectOneLiveSocket('after-closing');
  });

  test('start() in the same turn as stop() ends with one live socket', () async {
    pipe.stop();
    await pipe.start();
    await expectOneLiveSocket('same-turn');
  });

  /// As a call does for a pipe that is down: a start, then the wait.
  Future<void> startAndWait() async {
    await pipe.start();
    await pipe.waitForConnection();
  }

  /// As the host's start on return to the app: nothing to do for a pipe that reads connected.
  Future<void> expectStartReceivesAndSends() async {
    final List<String> received = <String>[];
    final StreamSubscription<Envelope> listening = pipe.on(EventChannel.message).listen((Envelope e) => received.add(e.id));
    addTearDown(listening.cancel);
    if (pipe.connectionState != CommPipeConnectionState.connected) await pipe.start();
    await expectOneLiveSocket('after-return');
    await pipe.send(type: TestEventTypes.directMessage, payload: <String, dynamic>{'text': 'hi'}, recipients: <String>['r1']);
    await _wait(500);
    final Iterable<OutboundEnvelope> sent = outbound.sentBatches
        .expand((List<OutboundEnvelope> batch) => batch)
        .where((OutboundEnvelope e) => e.type == TestEventTypes.directMessage.wireValue);
    expect((received.length, sent.length), (1, 1));
  }

  test('a stop while a start connects, before its wait: the next start receives and sends', () async {
    pipe.stop();
    server.upgradeTakes = const Duration(milliseconds: 300);
    final Future<Object?> failure = startAndWait().then<Object?>((_) => null, onError: (Object error) => error);
    await _until(() => server.connections == 2);
    pipe.stop();
    final Object? error = await failure;
    await expectStartReceivesAndSends();
    expect(error, isStateError);
  });

  test('a stop once the wait is over: the next start receives and sends', () async {
    pipe.stop();
    server.upgradeTakes = const Duration(milliseconds: 300);
    await startAndWait();
    pipe.stop();
    await expectStartReceivesAndSends();
  });

  test('a stop while a start waits for the store: the next start receives and sends', () async {
    pipe.stop();
    store.startWaitsMs = 200;
    final Future<void> starting = pipe.start();
    await _wait(50);
    pipe.stop();
    await starting;
    await _wait(300);
    await expectStartReceivesAndSends();
  });

  test('a stop and a start while the first start waits for the store: one socket, and every message once', () async {
    pipe.stop();
    store.startWaitsMs = 200;
    unawaited(pipe.start());
    await _wait(50);
    pipe.stop();
    unawaited(pipe.start());
    await _wait(1000);
    await expectStartReceivesAndSends();
    expect(server.connections, 2, reason: 'the first socket and the last start\'s');
  });

  test('a wait on a stopped pipe fails at once and connects nothing', () async {
    pipe.stop();
    await expectLater(pipe.waitForConnection(), throwsStateError);
    await _wait(pastStaleReconnect);
    expect((server.connections, server.live, pipe.connectionState), (1, 0, CommPipeConnectionState.failed));
  });

  test('a stopped transport reads disconnected at once, and a start in the same turn ends connected', () async {
    pipe.stop();
    await transport.connect();
    final Future<void> stopping = transport.disconnect();
    expect(transport.isConnected, isFalse);
    await transport.connect();
    await stopping;
    await _until(() => transport.isConnected && server.live == 1);
    await _wait(pastStaleReconnect);
    expect((transport.isConnected, server.live, server.liveSubscriptions), (true, 1, 1));
    await transport.disconnect();
    expect(transport.isConnected, isFalse);
    await _until(() => server.live == 0);
  });

  test('a rebuild under way brings nothing back after a stop', () async {
    final Future<void> rebuild = transport.rebuild();
    pipe.stop();
    await rebuild;
    await _wait(pastStaleReconnect);
    expect((transport.isConnected, server.live, pipe.connectionState), (false, 0, CommPipeConnectionState.disconnected));
    await pipe.start();
    await expectOneLiveSocket('after-rebuild');
  });

  test('stop() during a forced reconnect stays stopped', () async {
    // Its connect leg is bounded by a 20 s timeout; nothing here waits for that.
    unawaited(pipe.forceRealtimeReconnect(reason: 'test'));
    await _wait(0);
    pipe.stop();
    await _wait(0); // The stop's own event.
    states.clear();
    await _wait(pastStaleReconnect);
    expect(states, isEmpty);
    expect(pipe.connectionState, CommPipeConnectionState.disconnected);
    expect(server.live, 0);
  });

  test('stop() in the same turn as a forced reconnect request stays stopped', () async {
    unawaited(pipe.forceRealtimeReconnect(reason: 'test'));
    pipe.stop();
    await _wait(0); // The stop's own event.
    states.clear();
    await _wait(pastStaleReconnect);
    expect(states, isEmpty);
    expect(pipe.connectionState, CommPipeConnectionState.disconnected);
    expect(server.live, 0);
  });

  test('a dropped socket with no stop still reconnects by itself, without a state change to read', () async {
    server.dropSockets();
    await _until(() => server.connections == 2);
    await expectOneLiveSocket('self-healed');
  });

  test('repeated stop and start never stack sockets, subscriptions or frames', () async {
    for (int i = 0; i < 4; i++) {
      server.dropSockets();
      await _wait(100 + 300 * i);
      pipe.stop();
      await _wait(50);
      await pipe.start();
    }
    await expectOneLiveSocket('after-cycles');
  });
}
