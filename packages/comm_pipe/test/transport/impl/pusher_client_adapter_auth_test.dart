import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:dart_pusher_channels/dart_pusher_channels.dart'
    show EndpointAuthorizableChannelTokenAuthorizationException, PusherChannelsClientLifeCycleState;
import 'package:test/test.dart';

import '../../fixtures/test_event_types.dart';

/// One captured `POST <authPath>`.
class _AuthCall {
  _AuthCall(this.authorization, this.contentType, this.form);
  final String? authorization;
  final String? contentType;
  final Map<String, String> form;
}

/// A loopback Pusher server: `/app/<key>` speaks the Pusher protocol 7 subset
/// `dart_pusher_channels` 1.3.x needs, and [authPath] answers the channel auth
/// POST.
///
/// Every WebSocket gets its own `socket_id` (`1234.1`, `1234.2`, …) so a test
/// can tell which connection an auth request was made for.
class _FakePusherServer {
  _FakePusherServer._(this._server);

  static const String authPath = '/api/v3/pusher-auth';
  static const String authSignature = 'test-key:fake-signature';

  final HttpServer _server;
  final List<_AuthCall> authCalls = <_AuthCall>[];
  final List<Map<String, dynamic>> subscribeFrames = <Map<String, dynamic>>[];
  final StreamController<void> _subscribed = StreamController<void>.broadcast();
  final List<WebSocket> _sockets = <WebSocket>[];
  int _connections = 0;

  /// An auth request carrying exactly this `Authorization` value is answered
  /// with 401, the way the backend answers an expired access token.
  String? rejectedAuthorization;

  Stream<void> get onSubscribe => _subscribed.stream;
  int get port => _server.port;

  static String socketIdFor(int connection) => '1234.$connection';

  static Future<_FakePusherServer> start() async {
    final _FakePusherServer fake = _FakePusherServer._(await HttpServer.bind(InternetAddress.loopbackIPv4, 0));
    fake._server.listen(fake._handle);
    return fake;
  }

  Future<void> _handle(HttpRequest request) async {
    if (request.uri.path.startsWith('/app/') && WebSocketTransformer.isUpgradeRequest(request)) {
      final WebSocket socket = await WebSocketTransformer.upgrade(request);
      _sockets.add(socket);
      socket.add(
        jsonEncode(<String, dynamic>{
          'event': 'pusher:connection_established',
          'data': jsonEncode(<String, dynamic>{'socket_id': socketIdFor(++_connections), 'activity_timeout': 120}),
        }),
      );
      socket.listen((dynamic raw) {
        final Map<String, dynamic> frame = jsonDecode(raw as String) as Map<String, dynamic>;
        switch (frame['event']) {
          case 'pusher:subscribe':
            final Map<String, dynamic> data = (frame['data'] as Map<dynamic, dynamic>).cast<String, dynamic>();
            subscribeFrames.add(data);
            socket.add(
              jsonEncode(<String, dynamic>{'event': 'pusher_internal:subscription_succeeded', 'channel': data['channel'], 'data': '{}'}),
            );
            _subscribed.add(null);
          case 'pusher:ping':
            socket.add(jsonEncode(<String, dynamic>{'event': 'pusher:pong', 'data': '{}'}));
        }
      });
      return;
    }
    if (request.method == 'POST' && request.uri.path == authPath) {
      final String body = await utf8.decoder.bind(request).join();
      final String? authorization = request.headers.value(HttpHeaders.authorizationHeader);
      authCalls.add(_AuthCall(authorization, request.headers.value(HttpHeaders.contentTypeHeader), Uri.splitQueryString(body)));
      if (authorization == rejectedAuthorization) {
        request.response.statusCode = HttpStatus.unauthorized;
      } else {
        request.response
          ..statusCode = HttpStatus.ok
          ..headers.contentType = ContentType.json
          ..write(jsonEncode(<String, String>{'auth': authSignature}));
      }
      await request.response.close();
      return;
    }
    request.response.statusCode = HttpStatus.notFound;
    await request.response.close();
  }

  /// Drops every live socket from the server side, as a network blip or a
  /// server restart would.
  Future<void> dropSockets() async {
    for (final WebSocket s in List<WebSocket>.of(_sockets)) {
      await s.close();
    }
    _sockets.clear();
  }

  Future<void> close() async {
    await dropSockets();
    await _subscribed.close();
    await _server.close(force: true);
  }
}

/// AM-2622 — the private-channel auth POST must carry the bearer token the
/// provider returns **when the channel authorizes**, not the one it returned
/// when the channel was first bound.
///
/// `dart_pusher_channels` caches a channel by name for the life of the client,
/// together with the authorization delegate it was created with. A headers map
/// built at bind time therefore froze the first token: every re-subscription
/// after a reconnect — and every later `bindChannel` on the same client —
/// re-authorized with it, even after the app had rotated its access token.
///
/// These tests run the real adapter against a real loopback socket and auth
/// endpoint, because the defect lives in how the library holds the delegate; a
/// fake client adapter cannot see it.
void main() {
  const String channel = 'private-test.0xabc.tok';
  const Duration timeout = Duration(seconds: 10);
  late _FakePusherServer server;

  setUp(() async => server = await _FakePusherServer.start());
  tearDown(() => server.close());

  PusherChannelsRuntimeConfig config(
    FutureOr<String> Function() token, {
    PusherChannelAuthPost? authPost,
    Duration subscriptionAckTimeout = const Duration(seconds: 30),
    LogFn? onLog,
  }) => PusherChannelsRuntimeConfig(
    scheme: 'ws',
    host: '127.0.0.1',
    port: server.port,
    key: 'test-key',
    channelName: channel,
    authEndpoint: Uri.parse('http://127.0.0.1:${server.port}${_FakePusherServer.authPath}'),
    authBearerTokenProvider: token,
    authPost: authPost,
    subscriptionAckTimeout: subscriptionAckTimeout,
    onLog: onLog,
    healthLogInterval: Duration.zero,
  );

  bool isEstablished(PusherChannelsClientLifeCycleState s) => s == PusherChannelsClientLifeCycleState.establishedConnection;

  Future<DartPusherChannelsClientAdapter> connectedAdapter(
    FutureOr<String> Function() token, {
    PusherChannelAuthPost? authPost,
    Duration subscriptionAckTimeout = const Duration(seconds: 30),
  }) async {
    final DartPusherChannelsClientAdapter adapter = DartPusherChannelsClientAdapter(
      config: config(token, authPost: authPost, subscriptionAckTimeout: subscriptionAckTimeout),
    );
    adapter.registerConnectionErrorHandler((Object? e, void Function() refresh) {});
    addTearDown(adapter.recycle);
    final Future<PusherChannelsClientLifeCycleState> established = adapter.lifecycleStream.firstWhere(isEstablished);
    await adapter.connect();
    await established.timeout(timeout);
    return adapter;
  }

  /// Subscribes the way the runner does, and waits for the server's ack.
  Future<String> subscribe(PusherChannelBinding binding) {
    final Future<String> succeeded = binding.subscriptionSucceeded.first;
    binding.subscribe();
    return succeeded.timeout(timeout);
  }

  group('DartPusherChannelsClientAdapter channel auth (AM-2622)', () {
    test('the auth POST carries exactly Bearer <provider token>, and its signature reaches pusher:subscribe', () async {
      final DartPusherChannelsClientAdapter adapter = await connectedAdapter(() => 'tok-1');
      final List<Object?> authFailures = <Object?>[];
      final PusherChannelBinding binding = adapter.bindChannel(onAuthFailed: authFailures.add);

      expect(await subscribe(binding), channel);

      expect(authFailures, isEmpty);
      final _AuthCall call = server.authCalls.single;
      expect(call.authorization, 'Bearer tok-1');
      expect(call.contentType, startsWith('application/x-www-form-urlencoded'));
      expect(call.form, <String, String>{'socket_id': _FakePusherServer.socketIdFor(1), 'channel_name': channel});
      expect(server.subscribeFrames.single, <String, dynamic>{'channel': channel, 'auth': _FakePusherServer.authSignature});
    });

    test('after the provider rotates, the re-subscription on a reconnected socket sends the NEW token', () async {
      String token = 'tok-1';
      final DartPusherChannelsClientAdapter adapter = await connectedAdapter(() => token);
      final PusherChannelBinding binding = adapter.bindChannel(onAuthFailed: (Object? error) {});
      await subscribe(binding);

      token = 'tok-2';
      // The library reconnects by itself when the server closes the socket.
      final Future<PusherChannelsClientLifeCycleState> reestablished = adapter.lifecycleStream.firstWhere(isEstablished);
      await server.dropSockets();
      await reestablished.timeout(timeout);
      await subscribe(binding);

      expect(server.authCalls.map((_AuthCall c) => c.authorization), <String>['Bearer tok-1', 'Bearer tok-2']);
      expect(server.authCalls.last.form['socket_id'], _FakePusherServer.socketIdFor(2));
    });

    test('a second bindChannel on the same client (the library-cached channel) authorizes with the current token', () async {
      String token = 'tok-1';
      final DartPusherChannelsClientAdapter adapter = await connectedAdapter(() => token);
      await subscribe(adapter.bindChannel(onAuthFailed: (Object? error) {}));

      token = 'tok-2';
      await subscribe(adapter.bindChannel(onAuthFailed: (Object? error) {}));

      expect(server.authCalls.map((_AuthCall c) => c.authorization), <String>['Bearer tok-1', 'Bearer tok-2']);
    });

    test('an async provider is awaited before the auth POST (AM-2611): the token it resolves to is sent', () async {
      final Completer<String> resolved = Completer<String>();
      final DartPusherChannelsClientAdapter adapter = await connectedAdapter(() => resolved.future);
      final PusherChannelBinding binding = adapter.bindChannel(onAuthFailed: (Object? error) {});
      final Future<String> subscribed = subscribe(binding);
      await Future<void>.delayed(const Duration(milliseconds: 100));
      expect(server.authCalls, isEmpty, reason: 'nothing is sent while the provider has not answered');

      resolved.complete('tok-async');
      expect(await subscribed, channel);
      expect(server.authCalls.single.authorization, 'Bearer tok-async');
    });

    test('a provider that throws refuses the authorization: onAuthFailed, and no auth POST at all', () async {
      final DartPusherChannelsClientAdapter adapter = await connectedAdapter(() async => throw StateError('refused before auth'));
      final Completer<Object?> authFailed = Completer<Object?>();
      final PusherChannelBinding binding = adapter.bindChannel(onAuthFailed: authFailed.complete);

      binding.subscribe();

      expect(await authFailed.future.timeout(timeout), isNotNull);
      await Future<void>.delayed(const Duration(milliseconds: 100));
      expect(server.authCalls, isEmpty, reason: 'no credential left');
      expect(server.subscribeFrames, isEmpty);
    });

    // The library keeps a channel's last authorization and, when a later one
    // fails, still subscribes with it: the previous signature went out again,
    // over a new socket, to whatever the endpoint now is (AM-2611).
    for (final ({String name, bool throws}) refusal in <({String name, bool throws})>[
      (name: 'a provider that throws', throws: true),
      (name: 'a rejected token', throws: false),
    ]) {
      test('after ${refusal.name} on a reconnected socket, the previous signature is not sent again', () async {
        String token = 'tok-1';
        bool refuse = false;
        final DartPusherChannelsClientAdapter adapter = await connectedAdapter(() {
          if (refuse && refusal.throws) {
            throw StateError('refused before auth');
          }
          return token;
        });
        final List<Object?> authFailures = <Object?>[];
        final PusherChannelBinding binding = adapter.bindChannel(onAuthFailed: authFailures.add);
        await subscribe(binding);
        expect(server.subscribeFrames, hasLength(1));

        refuse = true;
        token = 'expired';
        server.rejectedAuthorization = 'Bearer expired';
        final Future<PusherChannelsClientLifeCycleState> reestablished = adapter.lifecycleStream.firstWhere(isEstablished);
        await server.dropSockets();
        await reestablished.timeout(timeout);
        // As the runner does on every established connection.
        binding.subscribe();
        await Future<void>.delayed(const Duration(milliseconds: 300));

        expect(authFailures, hasLength(1));
        expect(server.subscribeFrames, hasLength(1), reason: 'no pusher:subscribe after the refusal: the old signature stays unused');
      });
    }

    test('a failure a newer authorization superseded is dropped, as the library drops it: the newer subscription stands', () async {
      final Completer<String> first = Completer<String>();
      int calls = 0;
      final DartPusherChannelsClientAdapter adapter = await connectedAdapter(() => ++calls == 1 ? first.future : 'tok-2');
      final List<Object?> authFailures = <Object?>[];
      final PusherChannelBinding binding = adapter.bindChannel(onAuthFailed: authFailures.add);
      binding.subscribe();
      await Future<void>.delayed(const Duration(milliseconds: 50));

      expect(await subscribe(binding), channel, reason: 'the second authorization');
      first.completeError(StateError('late refusal'));
      await Future<void>.delayed(const Duration(milliseconds: 200));

      expect(authFailures, isEmpty);
      expect(server.subscribeFrames, hasLength(1));
      expect(server.authCalls.single.authorization, 'Bearer tok-2');
    });

    test('a failure after the channel was unsubscribed is dropped, as the library drops it', () async {
      final Completer<String> held = Completer<String>();
      final DartPusherChannelsClientAdapter adapter = await connectedAdapter(() => held.future);
      final List<Object?> authFailures = <Object?>[];
      final PusherChannelBinding binding = adapter.bindChannel(onAuthFailed: authFailures.add);
      binding.subscribe();
      await Future<void>.delayed(const Duration(milliseconds: 50));

      binding.unsubscribe();
      held.completeError(StateError('refused after unsubscribe'));
      await Future<void>.delayed(const Duration(milliseconds: 200));

      expect(authFailures, isEmpty);
      expect(server.subscribeFrames, isEmpty);
    });

    test('a rejected token still reaches onAuthFailed and the subscription-error stream', () async {
      server.rejectedAuthorization = 'Bearer expired';
      final DartPusherChannelsClientAdapter adapter = await connectedAdapter(() => 'expired');
      final Completer<Object?> authFailed = Completer<Object?>();
      final PusherChannelBinding binding = adapter.bindChannel(onAuthFailed: authFailed.complete);
      final Future<String> subscriptionError = binding.subscriptionErrors.first;

      binding.subscribe();

      expect(await authFailed.future.timeout(timeout), isA<EndpointAuthorizableChannelTokenAuthorizationException>());
      expect(await subscriptionError.timeout(timeout), isNotEmpty);
      expect(server.authCalls.single.authorization, 'Bearer expired');
      expect(server.subscribeFrames, isEmpty);
    });
  });

  // AM-2611 — a host whose authorized requests must all go through its own
  // HTTP client (the web binds each one to its dev proxy's identity) sends the
  // authorization POST itself. The library must then post nothing, and only a
  // signature the host's answer carries may authorize the channel.
  group('DartPusherChannelsClientAdapter channel auth through the host POST (AM-2611 authPost)', () {
    /// A host POST that records each call and answers with [answer].
    ({PusherChannelAuthPost post, List<({Uri uri, Map<String, String> headers, String body, Duration timeout})> calls}) host(
      FutureOr<HttpBatchPostResponse> Function() answer,
    ) {
      final List<({Uri uri, Map<String, String> headers, String body, Duration timeout})> calls =
          <({Uri uri, Map<String, String> headers, String body, Duration timeout})>[];
      Future<HttpBatchPostResponse> post({
        required Uri uri,
        required Map<String, String> headers,
        required String body,
        required Duration timeout,
      }) async {
        calls.add((uri: uri, headers: headers, body: body, timeout: timeout));
        return answer();
      }

      return (post: post, calls: calls);
    }

    const HttpBatchPostResponse signed = HttpBatchPostResponse(statusCode: 200, body: '{"auth":"host-key:host-signature"}');

    test('the host sends exactly the request the library would, the library posts nothing, and the host\'s signature subscribes', () async {
      final (:PusherChannelAuthPost post, :List<({Uri uri, Map<String, String> headers, String body, Duration timeout})> calls) = host(
        () => signed,
      );
      final DartPusherChannelsClientAdapter adapter = await connectedAdapter(() => 'tok-1', authPost: post);
      final List<Object?> authFailures = <Object?>[];

      expect(await subscribe(adapter.bindChannel(onAuthFailed: authFailures.add)), channel);

      expect(authFailures, isEmpty);
      expect(server.authCalls, isEmpty, reason: 'the bearer never left through the library\'s own HTTP client');
      final ({Uri uri, Map<String, String> headers, String body, Duration timeout}) call = calls.single;
      expect(call.uri, Uri.parse('http://127.0.0.1:${server.port}${_FakePusherServer.authPath}'));
      expect(call.headers, <String, String>{'Authorization': 'Bearer tok-1', 'content-type': 'application/x-www-form-urlencoded'});
      // What `package:http` encodes the library's form fields to.
      expect(call.body, 'socket_id=${_FakePusherServer.socketIdFor(1)}&channel_name=$channel');
      expect(
        call.timeout,
        const Duration(seconds: 60),
        reason: 'twice the 30 s ack deadline: the ladder tears a hung attempt down first, so the bound never refuses a live one',
      );
      expect(server.subscribeFrames.single, <String, dynamic>{'channel': channel, 'auth': 'host-key:host-signature'});
    });

    test('a host POST that throws (another proxy answered) refuses: onAuthFailed with its error, and no pusher:subscribe', () async {
      final StateError refusal = StateError('another proxy answered');
      final (:PusherChannelAuthPost post, calls: _) = host(() => throw refusal);
      final DartPusherChannelsClientAdapter adapter = await connectedAdapter(() => 'tok-1', authPost: post);
      final Completer<Object?> authFailed = Completer<Object?>();
      final PusherChannelBinding binding = adapter.bindChannel(onAuthFailed: authFailed.complete);

      binding.subscribe();

      expect(await authFailed.future.timeout(timeout), same(refusal));
      await Future<void>.delayed(const Duration(milliseconds: 100));
      expect(server.authCalls, isEmpty);
      expect(server.subscribeFrames, isEmpty);
    });

    test('a host refusal on a reconnected socket does not send the previous signature again', () async {
      bool refuse = false;
      final (:PusherChannelAuthPost post, :List<({Uri uri, Map<String, String> headers, String body, Duration timeout})> calls) = host(() {
        if (refuse) {
          throw StateError('another proxy answered');
        }
        return signed;
      });
      final DartPusherChannelsClientAdapter adapter = await connectedAdapter(() => 'tok-1', authPost: post);
      final List<Object?> authFailures = <Object?>[];
      final PusherChannelBinding binding = adapter.bindChannel(onAuthFailed: authFailures.add);
      await subscribe(binding);

      refuse = true;
      final Future<PusherChannelsClientLifeCycleState> reestablished = adapter.lifecycleStream.firstWhere(isEstablished);
      await server.dropSockets();
      await reestablished.timeout(timeout);
      binding.subscribe();
      await Future<void>.delayed(const Duration(milliseconds: 300));

      expect(calls, hasLength(2));
      expect(authFailures, hasLength(1));
      expect(server.subscribeFrames, hasLength(1), reason: 'the first socket\'s signature is not presented on the new one');
      expect(server.authCalls, isEmpty);
    });

    test('with the ack deadline disabled the host POST still gets a positive bound (60 s), so an answer can authorize', () async {
      final List<Duration> bounds = <Duration>[];
      Future<HttpBatchPostResponse> post({
        required Uri uri,
        required Map<String, String> headers,
        required String body,
        required Duration timeout,
      }) {
        bounds.add(timeout);
        // As WebHttp does: the bound applies to an answer that takes a moment.
        return Future<HttpBatchPostResponse>.delayed(const Duration(milliseconds: 20), () => signed).timeout(timeout);
      }

      final DartPusherChannelsClientAdapter adapter = await connectedAdapter(
        () => 'tok-1',
        authPost: post,
        subscriptionAckTimeout: Duration.zero,
      );
      final List<Object?> authFailures = <Object?>[];
      final PusherChannelBinding binding = adapter.bindChannel(onAuthFailed: authFailures.add);
      final Future<String> succeeded = binding.subscriptionSucceeded.first;

      binding.subscribe();
      await Future.any(<Future<Object?>>[succeeded, Future<void>.delayed(const Duration(seconds: 2))]);

      expect(authFailures, isEmpty, reason: 'a zero bound times every authorization out before it is answered');
      expect(bounds.single, const Duration(seconds: 60));
      expect(server.subscribeFrames.single, <String, dynamic>{'channel': channel, 'auth': 'host-key:host-signature'});
    });

    for (final ({String name, HttpBatchPostResponse answer}) bad in <({String name, HttpBatchPostResponse answer})>[
      (name: 'HTTP 401', answer: const HttpBatchPostResponse(statusCode: 401, body: '{"auth":"stale-key:stale-signature"}')),
      (name: 'HTTP 200 without auth', answer: const HttpBatchPostResponse(statusCode: 200, body: '{"channel":"private-test.0xabc.tok"}')),
      (name: 'HTTP 200 that is not JSON', answer: const HttpBatchPostResponse(statusCode: 200, body: 'private-test.0xabc.tok')),
      (name: 'HTTP 200 with a non-string auth', answer: const HttpBatchPostResponse(statusCode: 200, body: '{"auth":7}')),
    ]) {
      test('an answer with ${bad.name} is rejected as the library rejects it, naming no body', () async {
        final (:PusherChannelAuthPost post, calls: _) = host(() => bad.answer);
        final DartPusherChannelsClientAdapter adapter = await connectedAdapter(() => 'tok-1', authPost: post);
        final Completer<Object?> authFailed = Completer<Object?>();
        final PusherChannelBinding binding = adapter.bindChannel(onAuthFailed: authFailed.complete);

        binding.subscribe();

        final Object? error = await authFailed.future.timeout(timeout);
        expect(
          error,
          isA<PusherChannelAuthRejected>().having((PusherChannelAuthRejected e) => e.statusCode, 'statusCode', bad.answer.statusCode),
        );
        expect('$error', isNot(contains('0xabc')));
        expect('$error', isNot(contains('stale')));
        await Future<void>.delayed(const Duration(milliseconds: 100));
        expect(server.subscribeFrames, isEmpty);
      });
    }
  });

  // AM-2611 — a host POST's bound must not expire before the reconnect ladder
  // has torn a hung authorization down. The library's own POST (native) has no
  // timeout at all: the ack deadline notices a hung one, the ladder
  // hard-resets about half a second later, and whatever the POST ends in is
  // dropped as superseded. A bound equal to the ack deadline expired inside
  // that half second, while the attempt was still the latest, so it counted as
  // an auth refusal: `markAuthFailure` cancelled the hard reset and halted the
  // ladder, and realtime stayed unsubscribed until the heartbeat watchdog.
  group('PusherProtocolInboundTransport.fromPusherChannels with a host POST nobody answers (AM-2611 authPost)', () {
    test('the ladder hard-resets and authorizes again, and the late timeout of the first POST does not halt it', () async {
      const Duration ackDeadline = Duration(seconds: 1);
      const String halted = 'reconnect halted: auth failure';
      final List<String> logs = <String>[];
      final List<Duration> bounds = <Duration>[];
      final List<Timer> pending = <Timer>[];
      // A proxy that never answers, and a client that bounds the request the
      // way WebHttp does: a TimeoutException once `timeout` has passed.
      Future<HttpBatchPostResponse> hung({
        required Uri uri,
        required Map<String, String> headers,
        required String body,
        required Duration timeout,
      }) {
        bounds.add(timeout);
        final Completer<HttpBatchPostResponse> answer = Completer<HttpBatchPostResponse>();
        pending.add(Timer(timeout, () => answer.completeError(TimeoutException('pusher-auth', timeout))));
        return answer.future;
      }

      final PusherProtocolInboundTransport transport = PusherProtocolInboundTransport.fromPusherChannels(
        runtimeConfig: config(
          () => 'tok-1',
          authPost: hung,
          subscriptionAckTimeout: ackDeadline,
          onLog: (LogLevel level, String message) => logs.add(message),
        ),
        config: PusherInboundTransportConfig(registry: kTestEventTypeRegistry),
      );
      addTearDown(transport.dispose);
      // Runs first (LIFO): no bound fires into a disposed transport.
      addTearDown(() {
        for (final Timer timer in pending) {
          timer.cancel();
        }
      });

      await transport.connect();
      // Each cycle is the ack deadline plus the ladder's >= 400 ms delay, so a
      // third authorization starts after the first POST's bound has expired.
      final DateTime giveUp = DateTime.now().add(const Duration(seconds: 8));
      while (bounds.length < 3 && !logs.contains(halted) && DateTime.now().isBefore(giveUp)) {
        await Future<void>.delayed(const Duration(milliseconds: 50));
      }

      expect(logs, isNot(contains(halted)), reason: 'a timed-out POST the ladder already replaced is not an auth refusal');
      expect(bounds.length, greaterThanOrEqualTo(3), reason: 'the ladder keeps re-authorizing a hung channel, as native does');
      expect(bounds.first, ackDeadline * 2);
      expect(logs, contains('reconnect: performing hard reset (disconnect + connect)'));
      expect(server.authCalls, isEmpty, reason: 'every authorization went through the host POST');
      expect(server.subscribeFrames, isEmpty);
    });
  });

  test('AM-5290: a 401 to the request the library sends itself halts the ladder', () async {
    final List<String> logs = <String>[];
    server.rejectedAuthorization = 'Bearer stale';
    final PusherProtocolInboundTransport transport = PusherProtocolInboundTransport.fromPusherChannels(
      runtimeConfig: config(() => 'stale', onLog: (LogLevel level, String message) => logs.add(message)),
      config: PusherInboundTransportConfig(registry: kTestEventTypeRegistry),
    );
    addTearDown(transport.dispose);
    await transport.connect();
    final DateTime giveUp = DateTime.now().add(const Duration(seconds: 5));
    while (!logs.contains('reconnect halted: auth failure') && DateTime.now().isBefore(giveUp)) {
      await Future<void>.delayed(const Duration(milliseconds: 20));
    }
    expect(logs, contains('reconnect halted: auth failure'));
    expect(server.authCalls, hasLength(1));
  });

  test('AM-5290: a POST that times out before the attempt that replaces it has begun does not halt the ladder', () async {
    final List<String> logs = <String>[];
    int posts = 0;
    final PusherProtocolInboundTransport transport = PusherProtocolInboundTransport.fromPusherChannels(
      runtimeConfig: PusherChannelsRuntimeConfig(
        host: '127.0.0.1',
        port: server.port,
        scheme: 'ws',
        key: 'test-key',
        channelName: 'private-messages.0xabc',
        authEndpoint: Uri.parse('http://127.0.0.1:${server.port}/auth'),
        subscriptionAckTimeout: const Duration(milliseconds: 300),
        // Later than the POST's bound of twice the deadline.
        reconnectPolicy: const PusherInboundReconnectPolicy(initialDelay: Duration(milliseconds: 500), jitterFraction: 0),
        authPost: ({required Uri uri, required Map<String, String> headers, required String body, required Duration timeout}) {
          posts++;
          return Future<HttpBatchPostResponse>.delayed(timeout, () => throw TimeoutException('pusher-auth', timeout));
        },
        onLog: (LogLevel level, String message) => logs.add(message),
      ),
      config: PusherInboundTransportConfig(registry: kTestEventTypeRegistry),
    );
    addTearDown(transport.dispose);
    await transport.connect();
    final DateTime giveUp = DateTime.now().add(const Duration(seconds: 8));
    while (posts < 3 && DateTime.now().isBefore(giveUp)) {
      await Future<void>.delayed(const Duration(milliseconds: 50));
    }
    expect(posts, greaterThanOrEqualTo(3));
    expect(logs, isNot(contains('reconnect halted: auth failure')));
  });

  group('PusherProtocolInboundTransport.fromPusherChannels channel auth (AM-2622)', () {
    PusherProtocolInboundTransport transportFor(String Function() token) {
      final PusherProtocolInboundTransport transport = PusherProtocolInboundTransport.fromPusherChannels(
        runtimeConfig: config(token),
        config: PusherInboundTransportConfig(registry: kTestEventTypeRegistry),
      );
      addTearDown(transport.dispose);
      return transport;
    }

    Future<void> connect(PusherProtocolInboundTransport transport) async {
      final Future<void> subscribed = server.onSubscribe.first;
      await transport.connect();
      await subscribed.timeout(timeout);
    }

    test('a server-side drop is re-subscribed by the runner with the rotated token', () async {
      String token = 'tok-1';
      final PusherProtocolInboundTransport transport = transportFor(() => token);
      await connect(transport);

      token = 'tok-2';
      final Future<void> resubscribed = server.onSubscribe.first;
      await server.dropSockets();
      await resubscribed.timeout(timeout);

      final List<String?> seen = server.authCalls.map((_AuthCall c) => c.authorization).toList();
      expect(seen.first, 'Bearer tok-1');
      expect(seen.skip(1), isNotEmpty);
      expect(seen.skip(1), everyElement('Bearer tok-2'));
    });

    test('disconnect + connect re-binds the cached channel and authorizes with the rotated token', () async {
      String token = 'tok-1';
      final PusherProtocolInboundTransport transport = transportFor(() => token);
      await connect(transport);

      token = 'tok-2';
      await transport.disconnect();
      await connect(transport);

      expect(server.authCalls.map((_AuthCall c) => c.authorization), <String>['Bearer tok-1', 'Bearer tok-2']);
    });
  });
}
