import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart' as cp;
import 'package:test/test.dart';

import '../../tools/pipe_factory.dart';
import '../../tools/test/config/live_integration_config.dart';
import '../../tools/utils/tool_event_types.dart';

const Duration _timeout = Duration(seconds: 5);

/// A synthetic Pusher/auth/batch/fetch server exercises the real tools factory.
/// A helper-only test cannot detect a missing resolver on either ingress.
class _Server {
  _Server(this.http);

  final HttpServer http;
  final List<WebSocket> sockets = <WebSocket>[];
  final List<Map<String, dynamic>> pending = <Map<String, dynamic>>[];
  final StreamController<Map<String, dynamic>> batches = StreamController<Map<String, dynamic>>.broadcast();
  final Completer<String> subscribed = Completer<String>();
  final Completer<Map<String, String>> authorized = Completer<Map<String, String>>();
  final Completer<void> secondFetch = Completer<void>();
  int fetches = 0;
  Duration secondFetchDelay = Duration.zero;
  bool rejectAuth = false;

  String get base => 'http://127.0.0.1:${http.port}/api';

  static Future<_Server> start() async {
    final _Server server = _Server(await HttpServer.bind(InternetAddress.loopbackIPv4, 0));
    server.http.listen(server.handle);
    return server;
  }

  Future<void> handle(HttpRequest request) async {
    if (WebSocketTransformer.isUpgradeRequest(request)) {
      final WebSocket socket = await WebSocketTransformer.upgrade(request);
      sockets.add(socket);
      socket.add(
        jsonEncode(<String, dynamic>{
          'event': 'pusher:connection_established',
          'data': jsonEncode(<String, dynamic>{'socket_id': '1234.${sockets.length}', 'activity_timeout': 120}),
        }),
      );
      socket.listen((dynamic raw) {
        final Map<String, dynamic> frame = jsonDecode(raw as String) as Map<String, dynamic>;
        if (frame['event'] == 'pusher:subscribe') {
          final Map<String, dynamic> data = frame['data'] as Map<String, dynamic>;
          final String channel = data['channel'] as String;
          socket.add(jsonEncode(<String, dynamic>{'event': 'pusher_internal:subscription_succeeded', 'channel': channel, 'data': '{}'}));
          if (!subscribed.isCompleted) subscribed.complete(channel);
        } else if (frame['event'] == 'pusher:ping') {
          socket.add(jsonEncode(<String, dynamic>{'event': 'pusher:pong', 'data': '{}'}));
        }
      });
      return;
    }
    request.response.headers.contentType = ContentType.json;
    if (request.uri.path == '/api/v3/pusher-auth') {
      final Map<String, String> form = Uri.splitQueryString(await utf8.decoder.bind(request).join());
      expect(request.headers.value(HttpHeaders.authorizationHeader), 'Bearer synthetic-bearer');
      if (!authorized.isCompleted) authorized.complete(form);
      request.response.statusCode = rejectAuth ? HttpStatus.unauthorized : HttpStatus.ok;
      request.response.write(jsonEncode(<String, String>{'auth': 'synthetic-key:signature'}));
    } else if (request.uri.path == '/api/v3/events') {
      final List<Map<String, dynamic>> events = List<Map<String, dynamic>>.of(pending);
      pending.clear();
      if (++fetches == 2) {
        secondFetch.complete();
        if (secondFetchDelay > Duration.zero) await Future<void>.delayed(secondFetchDelay);
      }
      request.response.write(
        jsonEncode(<String, dynamic>{
          'data': <String, dynamic>{'events': events},
        }),
      );
    } else if (request.uri.path == '/api/v3/batch') {
      batches.add(jsonDecode(await utf8.decoder.bind(request).join()) as Map<String, dynamic>);
      request.response.write(jsonEncode(<String, dynamic>{'success': true, 'timestamp': 1}));
    } else {
      request.response.statusCode = HttpStatus.notFound;
    }
    await request.response.close();
  }

  Map<String, dynamic> event(String id, {required bool device, required bool fetch}) => <String, dynamic>{
    'uuid': id,
    if (fetch) 'type': 'direct_message',
    fetch ? 'sender' : 'registration_id': 'sender',
    if (device) 'installation_token': 'sender-device',
    'payload': base64Encode(utf8.encode(jsonEncode(<String, dynamic>{'marker': id}))),
    'timestamp': 1,
  };

  void emit(String channel, Map<String, dynamic> event) {
    sockets.last.add(jsonEncode(<String, dynamic>{'event': 'direct_message', 'channel': channel, 'data': jsonEncode(event)}));
  }

  Future<Map<String, dynamic>> nextMessage(String node) => batches.stream
      .map((Map<String, dynamic> batch) => (batch['messages'] as Map<String, dynamic>?)?[node])
      .where((dynamic entries) => entries is List<dynamic> && entries.isNotEmpty)
      .map((dynamic entries) => (entries as List<dynamic>).single as Map<String, dynamic>)
      .first
      .timeout(_timeout);

  Future<void> close() async {
    for (final WebSocket socket in sockets) {
      await socket.close();
    }
    await http.close(force: true);
    await batches.close();
  }
}

LiveIntegrationConfig _config(_Server server, {required bool device}) => LiveIntegrationConfig(
  enabled: true,
  verboseLogs: false,
  multiDeviceSendEnabled: device,
  baseUrl: server.base,
  outboundEndpoint: '${server.base}/v3/batch',
  pusherHost: '127.0.0.1',
  pusherScheme: 'ws',
  pusherPort: server.http.port,
  pusherKey: 'synthetic-key',
  pusherAuthEndpoint: '${server.base}/v3/pusher-auth',
  apiUserAgentPrefix: 'fixture',
  appVersion: '1',
  buildNumber: '1',
  mtlsSecret: 'synthetic',
  activityTimeoutMs: 120000,
  pongTimeoutMs: 30000,
  connectionTimeoutSeconds: 5,
  ackTimeoutSeconds: 5,
  receiveTimeoutSeconds: 5,
);

void main() {
  late _Server server;
  late Directory directory;
  PipeBootstrap? bootstrap;

  setUp(() async {
    server = await _Server.start();
    directory = await Directory.systemTemp.createTemp('tools_device_routing_');
  });
  tearDown(() async {
    final PipeBootstrap? active = bootstrap;
    bootstrap = null;
    if (active != null) {
      await active.pipe.shutdown();
      active.pipe.dispose();
      await active.onDispose?.call();
    }
    await server.close();
    await directory.delete(recursive: true);
  });

  Future<PipeBootstrap> start({required bool device}) async {
    final PipeBootstrap result = await bootstrapPipe(
      buildPipeConfig(
        logTag: 'fixture',
        dbPath: '${directory.path}/pipe.sqlite',
        walletpub: 'self',
        authBearerToken: 'synthetic-bearer',
        installationToken: 'self-device',
        config: _config(server, device: device),
      ),
    );
    bootstrap = result;
    await result.pipe.start();
    return result;
  }

  for (final bool device in <bool>[true, false]) {
    test('actual bootstrap subscribes and routes realtime/fetch ACKs (${device ? 'device' : 'legacy'})', () async {
      final PipeBootstrap active = await start(device: device);
      final String channel = device ? 'private-messages.self.self-device' : 'private-messages.self';
      await active.waitForSubscription!(_timeout);
      expect(await server.subscribed.future.timeout(_timeout), channel);
      expect((await server.authorized.future.timeout(_timeout))['channel_name'], channel);

      for (final bool fetch in <bool>[false, true]) {
        final String id = fetch ? 'fetch-event' : 'realtime-event';
        final Future<cp.Envelope> received = active.pipe.on(cp.EventChannel.message).first.timeout(_timeout);
        final Future<Map<String, dynamic>> ack = server.nextMessage('acknowledge');
        final Map<String, dynamic> event = server.event(id, device: device, fetch: fetch);
        if (fetch) {
          server.pending.add(event);
          await active.pipe.drainPending();
        } else {
          server.emit(channel, event);
        }
        final cp.Envelope envelope = await received;
        final String sender = device ? 'sender::sender-device' : 'sender';
        expect(envelope.id, id);
        expect(envelope.sender, sender);
        expect(envelope.payload, <String, dynamic>{'marker': id});
        final Map<String, dynamic> acknowledgement = await ack;
        expect(acknowledgement['to'], sender);
        expect(jsonDecode(acknowledgement['payload'] as String), <String, dynamic>{
          'acknowledgedEventUuids': <String>[id],
        });
      }

      final String recipient = device ? 'receiver::receiver-device' : 'receiver';
      final Future<Map<String, dynamic>> sent = server.nextMessage('send');
      final Map<String, cp.SendTicket> tickets = await active.pipe.send(
        type: ToolEventTypes.directMessage,
        payload: <String, dynamic>{'message': 'fixture'},
        recipients: <String>[recipient],
      );
      await active.pipe.flush();
      await tickets[recipient]!.waitFor(cp.EventStatus.sent, timeout: _timeout);
      expect((await sent)['to'], recipient);
    });

    test('actual bootstrap fetches after a delayed answer (${device ? 'device' : 'legacy'})', () async {
      server.secondFetchDelay = const Duration(milliseconds: 1000);
      final PipeBootstrap active = await start(device: device);
      await server.secondFetch.future.timeout(_timeout);

      final Completer<cp.Envelope> received = Completer<cp.Envelope>();
      final StreamSubscription<cp.Envelope> subscription = active.pipe.on(cp.EventChannel.message).take(1).listen(received.complete);
      addTearDown(subscription.cancel);
      server.pending.add(server.event('later', device: device, fetch: true));

      expect(await active.pipe.drainPending(), 1);
      final cp.Envelope envelope = await received.future.timeout(_timeout);
      expect(envelope.id, 'later');
      expect(envelope.sender, device ? 'sender::sender-device' : 'sender');
      expect(server.fetches, 3);
    });
  }

  test('strict bootstrap readiness fails after auth rejection with an open socket', () async {
    server.rejectAuth = true;
    final PipeBootstrap active = await start(device: true);
    await server.authorized.future.timeout(_timeout);
    expect(server.sockets.single.readyState, WebSocket.open);
    await expectLater(
      active.waitForSubscription!(const Duration(milliseconds: 200)),
      throwsA(anyOf(isA<StateError>(), isA<TimeoutException>())),
    );
    expect(server.subscribed.isCompleted, isFalse);
    // Fetch may still work; it must not turn rejected realtime auth into
    // successful subscription readiness. Also settle the startup fetch.
    expect(await active.pipe.drainPending(), 0);
  });
}
