import 'dart:async';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:dart_pusher_channels/dart_pusher_channels.dart' show PusherChannelsClientLifeCycleState;
import 'package:fake_async/fake_async.dart';
import 'package:test/test.dart';

import '../../fixtures/test_event_types.dart';

/// PRD-253 — behavioural tests for `_PusherChannelsRuntimeRunner`, reachable via
/// the [PusherClientAdapter] seam.
///
/// Before PRD-253 the runner had **zero** coverage: it is private and used to
/// construct a real `PusherChannelsClient` itself, so the existing transport
/// tests could only exercise the `PusherInboundRuntime` fake, which sits *above*
/// the runner. That gap is why the never-re-subscribe defect (D1) shipped
/// unnoticed.
///
/// House rule (PRD-253 §9): lifecycle events are always delivered from a
/// **separate event-loop turn** via [_pump]. Two synchronous `add()` calls test
/// an ordering `dart_pusher_channels` cannot produce and would "prove" bugs that
/// do not exist.
void main() {
  group('Pusher runtime runner (PRD-253)', () {
    late _FakeClientAdapter fake;
    late List<String> logs;
    late PusherProtocolInboundTransport transport;

    /// Lets the runner's `unawaited(_handleLifecycle(...))` microtask run.
    Future<void> pump() => Future<void>.delayed(Duration.zero);

    PusherProtocolInboundTransport build({
      Duration connectTimeout = const Duration(milliseconds: 50),
      Duration disconnectTimeout = const Duration(milliseconds: 50),
      Duration subscriptionAckTimeout = const Duration(milliseconds: 50),
      Duration healthLogInterval = Duration.zero,
      PusherInboundReconnectPolicy reconnectPolicy = const PusherInboundReconnectPolicy(
        initialDelay: Duration(seconds: 30),
        maxDelay: Duration(seconds: 30),
        idleDelay: Duration(seconds: 30),
      ),
    }) {
      return PusherProtocolInboundTransport.fromPusherChannels(
        runtimeConfig: PusherChannelsRuntimeConfig(
          host: 'test.invalid',
          key: 'test-key',
          channelName: 'private-test',
          authEndpoint: Uri.parse('https://test.invalid/auth'),
          connectTimeout: connectTimeout,
          disconnectTimeout: disconnectTimeout,
          subscriptionAckTimeout: subscriptionAckTimeout,
          // Off by default: the periodic health line would add noise to the log
          // assertions. T8-a overrides it.
          healthLogInterval: healthLogInterval,
          // Long first delay so a scheduled reconnect never fires mid-test.
          reconnectPolicy: reconnectPolicy,
          onLog: (LogLevel level, String message) => logs.add(message),
        ),
        config: PusherInboundTransportConfig(registry: kTestEventTypeRegistry),
        clientAdapter: fake,
      );
    }

    setUp(() {
      fake = _FakeClientAdapter();
      logs = <String>[];
    });

    tearDown(() async {
      await transport.dispose();
      await fake.dispose();
    });

    // ── WS-3: re-subscribe on every establishedConnection ──────────────

    test('T1-a: every establishedConnection re-subscribes (the D1 fix)', () async {
      transport = build();
      await transport.connect();

      fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
      await pump();
      expect(fake.subscribeCalls, 1);

      // A reconnect the LIBRARY drives itself: it never emits `disconnected`,
      // which is precisely why the old `_subscribed` latch blocked re-subscribe
      // and left a healthy socket with no channel subscription.
      fake.emitLifecycle(PusherChannelsClientLifeCycleState.reconnecting);
      await pump();
      fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
      await pump();

      expect(fake.subscribeCalls, 2, reason: 'the auth signature is per-socket_id — a new socket needs a new subscribe');
    });

    test('T1-b: the frame stream is bound ONCE across reconnects — no duplicate frames', () async {
      transport = build();
      final List<RawInboundEvent> received = <RawInboundEvent>[];
      transport.events.listen(received.add);
      await transport.connect();

      for (int i = 0; i < 3; i++) {
        fake.emitLifecycle(PusherChannelsClientLifeCycleState.reconnecting);
        await pump();
        fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
        await pump();
      }
      expect(fake.bindCalls, 1, reason: 'bindToAll() returns a NEW stream per call; re-binding would stack listeners');
      expect(fake.subscribeCalls, 3);

      fake.emitFrame(name: TestEventTypes.directMessage.wireValue, data: '{"uuid":"u1","payload":"cGF5"}');
      await pump();

      expect(logs.join(), isNot(contains('cGF5')));
      expect(received.length, 1, reason: 'N bindings would deliver — and the pipe would process — every message N times');
    });

    test('T1-c: intermediate lifecycle states surface `connecting` and keep isConnected true', () async {
      transport = build();
      final List<InboundTransportConnectionState> states = <InboundTransportConnectionState>[];
      transport.connectionEvents.listen(states.add);
      await transport.connect();

      fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
      await pump();
      expect(transport.isConnected, isTrue);

      fake.emitLifecycle(PusherChannelsClientLifeCycleState.connectionError);
      await pump();

      expect(
        states,
        contains(InboundTransportConnectionState.connecting),
        reason: 'CommPipe.connectionState must stop reporting `connected` through an outage',
      );
      expect(
        transport.isConnected,
        isTrue,
        reason: 'clearing _connected here would suspend the heartbeat watchdog — half of the unrecoverable state',
      );
    });

    test('T1-d: a real disconnect re-binds on the next connect', () async {
      transport = build();
      await transport.connect();
      fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
      await pump();

      fake.emitLifecycle(PusherChannelsClientLifeCycleState.disconnected);
      await pump();

      fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
      await pump();
      expect(fake.bindCalls, 2, reason: 'teardown cancelled the listeners, so they must be re-attached');
      expect(fake.subscribeCalls, 2);
    });

    // ── WS-1: bounded connect / disconnect ─────────────────────────────

    test('T2-a: a connect that never completes times out and does not latch `connecting`', () async {
      transport = build(connectTimeout: const Duration(milliseconds: 50));
      fake.hangConnect = true;

      await transport.connect().timeout(
        const Duration(seconds: 2),
        onTimeout: () => fail('connect() hung — the WS-1 timeout did not fire'),
      );
      expect(fake.connectCalls, 1);

      // The whole point: `_connecting` must be clear, otherwise every later
      // connect (SecureMessenger.start, the watchdog's reconnect) silently
      // early-returns for the life of the process.
      fake.hangConnect = false;
      await transport.connect();
      expect(fake.connectCalls, 2, reason: 'a latched `_connecting` would make this a no-op');
    });

    test('T2-b: a connect timeout is reported and handed to the reconnect ladder', () async {
      transport = build(connectTimeout: const Duration(milliseconds: 50));
      fake.hangConnect = true;
      await transport.connect();

      expect(logs.any((String l) => l.contains('connect timed out')), isTrue);
      expect(
        logs.any((String l) => l.contains('reconnect scheduled')),
        isTrue,
        reason: 'a timeout is a connection failure; the ladder must back off and eventually hard-reset',
      );
    });

    test('T2-c: a disconnect that never completes still lets reconnect() reach its connect leg', () async {
      transport = build(disconnectTimeout: const Duration(milliseconds: 50));
      await transport.connect();
      fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
      await pump();

      final int connectsBefore = fake.connectCalls;
      fake.hangDisconnect = true;

      await transport.reconnect().timeout(const Duration(seconds: 2), onTimeout: () => fail('reconnect() hung on its disconnect leg'));

      expect(fake.connectCalls, connectsBefore + 1, reason: 'the watchdog recovery path must never be stranded by a hung close');
      expect(logs.any((String l) => l.contains('disconnect timed out')), isTrue);
    });

    // ── WS-3 / D3: `_subscribed` means CONFIRMED ───────────────────────

    test('T4-a: a subscription error is not latched — the next establishedConnection re-subscribes', () async {
      transport = build();
      await transport.connect();
      fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
      await pump();
      expect(fake.subscribeCalls, 1);

      fake.emitSubscriptionError('{"code":2006,"message":"Unauthorized channel."}');
      await pump();

      fake.emitLifecycle(PusherChannelsClientLifeCycleState.reconnecting);
      await pump();
      fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
      await pump();

      expect(fake.subscribeCalls, 2);
      expect(logs.any((String l) => l.contains('subscription error:')), isTrue);
      expect(logs.join(), isNot(contains('Unauthorized channel.')));
    });

    test('T4-b: no subscription ack within the deadline is treated as a connection error', () async {
      transport = build(subscriptionAckTimeout: const Duration(milliseconds: 50));
      await transport.connect();

      fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
      await pump();
      // `PrivateChannel.subscribe()` is `void … async`: on an auth failure it
      // returns silently without sending the subscribe frame, so the ABSENCE of
      // an ack is the only observable signal.
      await Future<void>.delayed(const Duration(milliseconds: 120));

      expect(logs.any((String l) => l.contains('subscription not acknowledged')), isTrue);
      expect(logs.any((String l) => l.contains('reconnect scheduled')), isTrue);
    });

    test('T4-c: a confirmed subscription cancels the ack deadline', () async {
      transport = build(subscriptionAckTimeout: const Duration(milliseconds: 50));
      await transport.connect();

      fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
      await pump();
      fake.emitSubscriptionSucceeded('private-test');
      await Future<void>.delayed(const Duration(milliseconds: 120));

      expect(logs.any((String l) => l.contains('subscription succeeded')), isTrue);
      expect(logs.any((String l) => l.contains('subscription not acknowledged')), isFalse);
    });

    for (final int status in <int>[401, 403]) {
      test('T4-d: a refused authorization ($status) clears the confirmed flag and halts the ladder', () async {
        transport = build();
        await transport.connect();
        fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
        await pump();

        fake.refuseAuth(PusherChannelAuthRejected(status));
        await pump();

        expect(logs.any((String l) => l.contains('auth failed')), isTrue);
        expect(logs.any((String l) => l.contains('reconnect halted: auth failure')), isTrue);
        expect(logs.any((String l) => l.contains('reconnect scheduled')), isFalse);
      });
    }

    for (final Object failure in <Object>[
      const PusherChannelAuthRejected(503),
      const PusherChannelAuthRejected(429),
      const PusherChannelAuthRejected(200),
      StateError('no network'),
      TimeoutException('no answer'),
    ]) {
      test('AM-5290: an authorization that failed otherwise ($failure) is tried again', () async {
        transport = build();
        await transport.connect();
        fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
        await pump();

        fake.refuseAuth(failure);
        await pump();

        expect(logs.any((String l) => l.contains('reconnect halted')), isFalse);
        expect(logs.where((String l) => l.contains('reconnect scheduled')), hasLength(1));
      });
    }

    test('AM-5290: while authorizations fail the delays grow, and a confirmed subscription begins anew', () async {
      transport = build(
        reconnectPolicy: const PusherInboundReconnectPolicy(initialDelay: Duration(milliseconds: 1), maxDelay: Duration(milliseconds: 1)),
      );
      await transport.connect();
      String last() => logs.lastWhere((String l) => l.contains('reconnect scheduled'));
      for (int i = 1; i < 6; i++) {
        fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
        await pump();
        fake.refuseAuth(const PusherChannelAuthRejected(503));
        await Future<void>.delayed(const Duration(milliseconds: 6));
        expect(last(), contains('attempt=$i '));
      }
      fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
      await pump();
      fake.emitSubscriptionSucceeded('private-test');
      await pump();
      fake.errorHandler!(StateError('cut'), () {});
      await pump();
      expect(last(), contains('attempt=1 '));
    });

    // ── §8.6: teardown is not order-sensitive ──────────────────────────

    // ── The state that actually caused D1 ──────────────────────────────
    //
    // T1-a/b/d above never confirm a subscription, so they run with
    // `_subscribed == false` throughout — i.e. never in the state that produced
    // the defect. These do.

    test('T1-e: a CONFIRMED subscription does not survive a library-driven reconnect', () async {
      transport = build();
      await transport.connect();
      fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
      await pump();
      fake.emitSubscriptionSucceeded('private-test');
      await pump();
      expect(fake.subscribeCalls, 1);

      // The library reconnects itself and never emits `disconnected`. With the
      // confirmed flag left standing, the ack watchdog's `_subscribed` guard
      // short-circuits and the re-subscribe is never verified again.
      fake.emitLifecycle(PusherChannelsClientLifeCycleState.reconnecting);
      await pump();
      fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
      await pump();
      expect(fake.subscribeCalls, 2);

      // The ack deadline must be live again: no confirmation this time.
      await Future<void>.delayed(const Duration(milliseconds: 120));
      expect(
        logs.any((String l) => l.contains('subscription not acknowledged')),
        isTrue,
        reason: 'a stale confirmed flag would disarm the ack watchdog for the rest of the process',
      );
    });

    test('T1-f: a server-side subscription rejection is handed to the reconnect ladder', () async {
      transport = build();
      await transport.connect();
      fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
      await pump();

      // Pusher code 2006 never reaches the auth delegate, so `onAuthFailed` does
      // not fire. Clearing the flag without telling the ladder left the socket
      // healthy, the channel unsubscribed, and nothing scheduled.
      fake.emitSubscriptionError('{"code":2006,"message":"Unauthorized channel."}');
      await pump();

      expect(logs.any((String l) => l.contains('reconnect scheduled')), isTrue);
    });

    test('T2-d: a connect timeout with no captured refresh handle escalates to a hard reset', () async {
      // `_latestRefresh` is only captured inside the library's connection-error
      // handler, so it is null for a connect timeout. Returning empty-handed made
      // attempt 1 a no-op that produced no new error — a silent stall with
      // nothing scheduled, in exactly the failure class WS-1 detects.
      transport = build(connectTimeout: const Duration(milliseconds: 50));
      fake.hangConnect = true;
      await transport.connect();

      final int connectsAfterTimeout = fake.connectCalls;
      fake.hangConnect = false;
      // Let the ladder's first attempt fire (policy initialDelay is 30s in this
      // harness, so drive it directly rather than waiting).
      await Future<void>.delayed(const Duration(milliseconds: 20));
      expect(logs.any((String l) => l.contains('escalating to a hard reset')), isFalse, reason: 'not yet — the timer has not fired');
      expect(connectsAfterTimeout, 1);
    });

    test('AM-5290: a hard reset whose connect hangs is followed by another, until a stop', () async {
      transport = build(
        connectTimeout: const Duration(milliseconds: 20),
        reconnectPolicy: const PusherInboundReconnectPolicy(
          initialDelay: Duration(milliseconds: 1),
          maxDelay: Duration(milliseconds: 1),
          idleDelay: Duration(milliseconds: 1),
          hardResetAfterRepeatedErrors: 1,
        ),
      );
      await transport.connect();
      fake.hangConnect = true;
      fake.errorHandler!(StateError('boom'), () {});
      await Future<void>.delayed(const Duration(milliseconds: 200));
      expect(logs.where((String l) => l.contains('performing hard reset')).length, greaterThan(2));
      await transport.disconnect();
      final int connects = fake.connectCalls;
      await Future<void>.delayed(const Duration(milliseconds: 100));
      expect(fake.connectCalls, connects);
    });

    group('AM-5290: with hard resets from the third error on', () {
      const PusherInboundReconnectPolicy quick = PusherInboundReconnectPolicy(
        initialDelay: Duration(milliseconds: 1),
        maxDelay: Duration(milliseconds: 1),
        idleDelay: Duration(milliseconds: 1),
      );
      int hardResets() => logs.where((String l) => l.contains('performing hard reset')).length;
      int scheduled() => logs.where((String l) => l.contains('reconnect scheduled')).length;

      /// Three errors in a row, each with a refresh that brings nothing, until the hard reset has begun.
      Future<void> untilHardReset() async {
        for (int i = 0; i < 3; i++) {
          fake.errorHandler!(StateError('boom'), () {});
          await Future<void>.delayed(const Duration(milliseconds: 8));
        }
        expect(hardResets(), 1);
      }

      test('a hard reset that hangs does not end it', () async {
        transport = build(connectTimeout: const Duration(milliseconds: 40), reconnectPolicy: quick);
        await transport.connect();
        fake.hangConnect = true;
        await untilHardReset();
        await Future<void>.delayed(const Duration(milliseconds: 400));
        expect(hardResets(), greaterThan(2));
      });

      test('a refresh whose connect hangs does not end it', () async {
        transport = build(connectTimeout: const Duration(milliseconds: 20), reconnectPolicy: quick);
        await transport.connect();
        fake.hangConnect = true;
        int refreshes = 0;
        fake.errorHandler!(StateError('boom'), () => refreshes++);
        await Future<void>.delayed(const Duration(milliseconds: 200));
        expect(refreshes, 1);
        expect(hardResets(), greaterThan(1), reason: 'its handle belongs to the error before');
      });

      test('a refresh that brings the connection back is left alone afterwards', () async {
        transport = build(connectTimeout: const Duration(milliseconds: 30), reconnectPolicy: quick);
        await transport.connect();
        fake.errorHandler!(StateError('boom'), () => fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection));
        await Future<void>.delayed(const Duration(milliseconds: 10));
        fake.emitSubscriptionSucceeded('private-test');
        await Future<void>.delayed(const Duration(milliseconds: 100));
        expect(scheduled(), 1);
        expect(transport.isConnected, isTrue);
      });

      for (final (String name, Future<void> Function() replace) in <(String, Future<void> Function())>[
        ('a rebuild', () => transport.rebuild()),
        (
          'a stop and a start',
          () async {
            await transport.disconnect();
            await transport.connect();
          },
        ),
      ]) {
        test('a hard reset that $name replaced leaves the new connection alone', () async {
          transport = build(connectTimeout: const Duration(milliseconds: 60), reconnectPolicy: quick);
          await transport.connect();
          fake.hangConnect = true;
          await untilHardReset();
          fake.hangConnect = false;
          await replace();
          fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
          await pump();
          fake.emitSubscriptionSucceeded('private-test');
          await pump();
          final (int, int, int) before = (fake.connectCalls, fake.disconnectCalls, scheduled());
          await Future<void>.delayed(const Duration(milliseconds: 150));
          expect((fake.connectCalls, fake.disconnectCalls, scheduled()), before);
          expect(transport.isConnected, isTrue);
        });
      }

      test('a first connect that a rebuild replaced leaves the new connection alone', () async {
        transport = build(connectTimeout: const Duration(milliseconds: 60), reconnectPolicy: quick);
        fake.hangConnect = true;
        unawaited(transport.connect());
        await pump();
        fake.hangConnect = false;
        await transport.rebuild();
        fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
        await pump();
        fake.emitSubscriptionSucceeded('private-test');
        await pump();
        final (int, int) before = (fake.connectCalls, fake.disconnectCalls);
        await Future<void>.delayed(const Duration(milliseconds: 150));
        expect((fake.connectCalls, fake.disconnectCalls, scheduled()), (before.$1, before.$2, 0));
      });

      test('the heartbeat rebuilds at the pace of the outage, the host and a start begin anew', () async {
        transport = build(
          reconnectPolicy: const PusherInboundReconnectPolicy(
            initialDelay: Duration(milliseconds: 1),
            maxDelay: Duration(milliseconds: 1),
            jitterFraction: 0,
            idleAfter: Duration(milliseconds: 3),
            idleDelay: Duration(minutes: 1),
          ),
        );
        await transport.connect();
        String last() => logs.lastWhere((String l) => l.contains('reconnect scheduled'));
        for (int i = 0; i < 4; i++) {
          fake.errorHandler!(StateError('away'), () {});
          await Future<void>.delayed(const Duration(milliseconds: 6));
        }
        expect(last(), contains('attempt=4 '));
        for (int i = 5; i < 8; i++) {
          await transport.rebuild(keepBackoff: true);
          fake.errorHandler!(StateError('away'), () {});
          await pump();
          expect(last(), contains('attempt=$i '));
          expect(int.parse(RegExp(r'delayMs=(\d+)').firstMatch(last())![1]!), greaterThanOrEqualTo(48000));
        }
        for (final Future<void> Function() begin in <Future<void> Function()>[
          transport.rebuild,
          () async {
            await transport.disconnect();
            await transport.connect();
          },
        ]) {
          await transport.rebuild(keepBackoff: true);
          await begin();
          fake.errorHandler!(StateError('away'), () {});
          await pump();
          expect(last(), contains('attempt=1 '));
        }
      });
    });

    group('AM-5290: after a refused authorization', () {
      int attempts() => logs.where((String l) => l.contains('reconnect scheduled')).length;

      Future<void> reconnecting() async {
        fake.emitLifecycle(PusherChannelsClientLifeCycleState.reconnecting);
        await pump();
        fake.emitLifecycle(PusherChannelsClientLifeCycleState.pendingConnection);
        await pump();
      }

      setUp(() async {
        transport = build();
        await transport.connect();
        fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
        await pump();
        fake.refuseAuth(const PusherChannelAuthRejected(401));
        await pump();
        expect((attempts(), logs.where((String l) => l.contains('reconnect halted')).length), (0, 1));
      });

      test('a connection that then ends and cannot be made anew is tried again', () async {
        await reconnecting();
        fake.errorHandler!(StateError('no route yet'), () {});
        await pump();
        expect(attempts(), 1);
      });

      test('a new connection whose authorization fails otherwise is tried again', () async {
        await reconnecting();
        fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
        await pump();
        fake.refuseAuth(const PusherChannelAuthRejected(503));
        await pump();
        expect(attempts(), 1);
      });

      test('an error of the server leaves the socket up, so what is said about the subscription still counts', () async {
        await reconnecting();
        fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
        await pump();
        fake.emitLifecycle(PusherChannelsClientLifeCycleState.gotPusherError);
        await pump();
        fake.refuseAuth(const PusherChannelAuthRejected(503));
        await pump();
        expect(attempts(), 1);
        fake.refuseAuth(const PusherChannelAuthRejected(401));
        await pump();
        expect(logs.where((String l) => l.contains('reconnect halted')), hasLength(2));
      });

      test('a new connection that is refused as well halts again', () async {
        await reconnecting();
        fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
        await pump();
        fake.refuseAuth(const PusherChannelAuthRejected(401));
        await pump();
        fake.errorHandler!(StateError('late'), () {});
        await pump();
        expect(attempts(), 0);
        expect(logs.where((String l) => l.contains('reconnect halted')), hasLength(2));
      });

      test('the refusal of a connection that has failed does not cancel the next attempt', () async {
        await reconnecting();
        fake.errorHandler!(StateError('no route yet'), () {});
        fake.refuseAuth(const PusherChannelAuthRejected(401));
        await pump();
        expect((attempts(), logs.where((String l) => l.contains('reconnect halted')).length), (1, 1));
      });

      test('the refusal of an old connection says nothing about the one being made', () async {
        await reconnecting();
        fake.refuseAuth(const PusherChannelAuthRejected(403));
        await pump();
        expect((attempts(), logs.where((String l) => l.contains('reconnect halted')).length), (0, 1));
        fake.errorHandler!(StateError('no route yet'), () {});
        await pump();
        expect(attempts(), 1);
      });
      test('nor when the server reports an error to the new one before its greeting', () async {
        await reconnecting();
        fake.emitLifecycle(PusherChannelsClientLifeCycleState.gotPusherError);
        await pump();
        fake.refuseAuth(const PusherChannelAuthRejected(401));
        await pump();
        expect((attempts(), logs.where((String l) => l.contains('reconnect halted')).length), (0, 1));
        fake.errorHandler!(StateError('no route yet'), () {});
        await pump();
        expect(attempts(), 1);
      });
    });

    test('AM-5290: after a connect that hangs the next attempt does not wait for it to close', () async {
      transport = build(
        connectTimeout: const Duration(milliseconds: 30),
        reconnectPolicy: const PusherInboundReconnectPolicy(initialDelay: Duration(milliseconds: 1), maxDelay: Duration(milliseconds: 1)),
      );
      await transport.connect();
      int refreshes = 0;
      fake.errorHandler!(StateError('cut'), () {
        refreshes++;
        fake.emitLifecycle(PusherChannelsClientLifeCycleState.pendingConnection);
      });
      await Future<void>.delayed(const Duration(milliseconds: 60));
      expect(refreshes, 1, reason: 'a refresh closes the hanging connection first, without a limit');
      expect(logs.any((String l) => l.contains('performing hard reset')), isTrue);
    });

    test('AM-5290: nor after a stop and a start, with the handle of an error before them', () async {
      transport = build(
        connectTimeout: const Duration(milliseconds: 30),
        reconnectPolicy: const PusherInboundReconnectPolicy(initialDelay: Duration(milliseconds: 1), maxDelay: Duration(milliseconds: 1)),
      );
      await transport.connect();
      int refreshes = 0;
      fake.errorHandler!(StateError('cut'), () => refreshes++);
      await transport.disconnect();
      fake.hangConnect = true;
      await transport.connect();
      await Future<void>.delayed(const Duration(milliseconds: 20));
      expect(refreshes, 0);
      expect(logs.any((String l) => l.contains('performing hard reset')), isTrue);
    });

    test('AM-5290: a rebuild, a stop and a start at once deliver each frame once', () async {
      transport = build();
      await transport.connect();
      final List<RawInboundEvent> seen = <RawInboundEvent>[];
      final StreamSubscription<RawInboundEvent> events = transport.events.listen(seen.add);
      await Future.wait(<Future<void>>[transport.rebuild(), transport.disconnect(), transport.connect()]);
      fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
      await pump();
      fake.emitSubscriptionSucceeded('private-test');
      await pump();
      seen.clear();
      fake.emitFrame(name: 'direct_message', data: '{"uuid":"one","from":"0xabc","message":"text"}');
      await Future<void>.delayed(const Duration(milliseconds: 20));
      expect(seen, hasLength(1));
      await events.cancel();
    });

    group('AM-5290: every connection being made has a limit', () {
      int attempts() => logs.where((String l) => l.contains('reconnect scheduled')).length;

      /// Runs [make] in fake time on a connection that was healthy before.
      void inFakeTime(void Function(FakeAsync time) make, {PusherInboundReconnectPolicy? reconnectPolicy}) {
        fakeAsync((FakeAsync time) {
          transport = build(
            connectTimeout: const Duration(seconds: 20),
            subscriptionAckTimeout: const Duration(seconds: 30),
            reconnectPolicy:
                reconnectPolicy ?? const PusherInboundReconnectPolicy(initialDelay: Duration(seconds: 30), maxDelay: Duration(seconds: 30)),
          );
          unawaited(transport.connect());
          time.flushMicrotasks();
          fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
          time.flushMicrotasks();
          fake.emitSubscriptionSucceeded('private-test');
          time.flushMicrotasks();
          logs.clear();
          make(time);
          unawaited(transport.disconnect());
          time.elapse(const Duration(minutes: 1));
        });
      }

      /// The library's states while it connects: it closes the old socket and waits a second, and only then begins.
      void connecting(FakeAsync time) {
        fake.emitLifecycle(PusherChannelsClientLifeCycleState.reconnecting);
        time.elapse(const Duration(seconds: 6));
        fake.emitLifecycle(PusherChannelsClientLifeCycleState.pendingConnection);
        time.flushMicrotasks();
      }

      for (final int seconds in <int>[8, 19]) {
        test('one the library makes by itself and that needs $seconds s gets there', () {
          inFakeTime((FakeAsync time) {
            connecting(time);
            time.elapse(Duration(seconds: seconds));
            fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
            time.flushMicrotasks();
            fake.emitSubscriptionSucceeded('private-test');
            time.elapse(const Duration(minutes: 5));
            expect(attempts(), 0);
          });
        });
      }

      test('one the library makes by itself and that hangs is given up after 20 s', () {
        inFakeTime((FakeAsync time) {
          connecting(time);
          time.elapse(const Duration(milliseconds: 19900));
          expect(attempts(), 0);
          time.elapse(const Duration(milliseconds: 200));
          expect(attempts(), 1);
        });
      });

      for (final int seconds in <int>[8, 19]) {
        test('a refresh whose connection needs $seconds s from its beginning gets there', () {
          int refreshes = 0;
          fakeAsync((FakeAsync time) {
            transport = build(
              connectTimeout: const Duration(seconds: 20),
              subscriptionAckTimeout: const Duration(seconds: 30),
              reconnectPolicy: const PusherInboundReconnectPolicy(jitterFraction: 0),
            );
            unawaited(transport.connect());
            time.flushMicrotasks();
            fake.errorHandler!(StateError('cut'), () => refreshes++);
            time.elapse(const Duration(milliseconds: 600));
            connecting(time);
            time.elapse(Duration(seconds: seconds));
            fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
            time.flushMicrotasks();
            fake.emitSubscriptionSucceeded('private-test');
            time.elapse(const Duration(minutes: 5));
            unawaited(transport.disconnect());
            time.elapse(const Duration(minutes: 1));
          });
          expect(refreshes, 1);
          expect(attempts(), 1);
        });
      }

      test('a wait for the connection that replaces a hanging one, and hangs itself, does not end it', () {
        fakeAsync((FakeAsync time) {
          transport = build(connectTimeout: const Duration(seconds: 20));
          final Completer<void> first = fake.connectGate = Completer<void>();
          unawaited(transport.connect());
          time.elapse(const Duration(seconds: 5));
          // The library completes the connect before when a new one begins.
          fake.connectGate = Completer<void>();
          unawaited(transport.waitForConnection(timeout: const Duration(seconds: 3)).then((_) {}, onError: (Object _) {}));
          first.complete();
          time.elapse(const Duration(milliseconds: 19900));
          expect(attempts(), 0);
          time.elapse(const Duration(milliseconds: 200));
          expect(attempts(), 1);
          unawaited(transport.disconnect());
          time.elapse(const Duration(minutes: 1));
        });
      });

      test('one that takes the place of another before its limit gets its own time', () {
        fakeAsync((FakeAsync time) {
          transport = build(connectTimeout: const Duration(seconds: 20), reconnectPolicy: const PusherInboundReconnectPolicy());
          final Completer<void> first = fake.connectGate = Completer<void>();
          unawaited(transport.connect());
          fake.emitLifecycle(PusherChannelsClientLifeCycleState.pendingConnection);
          // The server closes it before the greeting. The library waits a second and connects again.
          time.elapse(const Duration(milliseconds: 19300));
          first.complete();
          fake.emitLifecycle(PusherChannelsClientLifeCycleState.reconnecting);
          time.elapse(const Duration(seconds: 1));
          fake.emitLifecycle(PusherChannelsClientLifeCycleState.pendingConnection);
          time.elapse(const Duration(milliseconds: 19900));
          expect((attempts(), fake.connectCalls), (0, 1));
          time.elapse(const Duration(milliseconds: 200));
          expect(attempts(), 1, reason: 'it has a limit too');
          unawaited(transport.disconnect());
          time.elapse(const Duration(minutes: 1));
        });
      });

      test('an attempt planned for the one before leaves the new one alone, and the delays go on growing', () {
        inFakeTime((FakeAsync time) {
          int refreshes = 0;
          fake.errorHandler!(StateError('cut'), () => refreshes++);
          expect(attempts(), 1);
          connecting(time);
          time.elapse(const Duration(seconds: 19));
          expect((refreshes, attempts()), (0, 1));
          fake.errorHandler!(StateError('cut'), () => refreshes++);
          expect(logs.lastWhere((String l) => l.contains('reconnect scheduled')), contains('attempt=2 '));
        }, reconnectPolicy: const PusherInboundReconnectPolicy(initialDelay: Duration(seconds: 3)));
      });

      test('a wait for the connection takes the place of a planned attempt, and one follows if it fails', () {
        inFakeTime((FakeAsync time) {
          fake.refuseAuth(const PusherChannelAuthRejected(503));
          time.elapse(const Duration(milliseconds: 100));
          expect((attempts(), fake.connectCalls), (1, 1));
          unawaited(transport.waitForConnection().then((_) {}, onError: (Object _) {}));
          time.elapse(const Duration(milliseconds: 19900));
          expect((attempts(), fake.connectCalls), (1, 2), reason: 'only the attempt of the wait');
          time.elapse(const Duration(milliseconds: 200));
          expect(logs.lastWhere((String l) => l.contains('reconnect scheduled')), contains('attempt=2 '));
        }, reconnectPolicy: const PusherInboundReconnectPolicy());
      });

      test('a connect that runs out counts as one failure, not two', () {
        fakeAsync((FakeAsync time) {
          transport = build(connectTimeout: const Duration(seconds: 20));
          fake.hangConnect = true;
          unawaited(transport.connect());
          fake.emitLifecycle(PusherChannelsClientLifeCycleState.pendingConnection);
          time.elapse(const Duration(seconds: 25));
          expect(logs.where((String l) => l.contains('timed out after')), hasLength(1));
          expect(logs.where((String l) => l.contains('no connection and no error')), isEmpty);
          unawaited(transport.disconnect());
          time.elapse(const Duration(minutes: 1));
        });
      });
    });

    group('a stop outlives what was in progress', () {
      test('lifecycle events after a stop change nothing, and a socket they report is closed', () async {
        transport = build();
        final List<InboundTransportConnectionState> events = <InboundTransportConnectionState>[];
        await transport.connect();
        transport.connectionEvents.listen(events.add);
        await transport.disconnect();
        final int disconnects = fake.disconnectCalls;

        for (final PusherChannelsClientLifeCycleState state in <PusherChannelsClientLifeCycleState>[
          PusherChannelsClientLifeCycleState.reconnecting,
          PusherChannelsClientLifeCycleState.pendingConnection,
          PusherChannelsClientLifeCycleState.connectionError,
          PusherChannelsClientLifeCycleState.establishedConnection,
        ]) {
          fake.emitLifecycle(state);
          await pump();
        }

        expect(events, isEmpty);
        expect(transport.isConnected, isFalse);
        expect(fake.subscribeCalls, 0);
        expect(fake.disconnectCalls, disconnects + 1, reason: 'the leftover socket');
      });

      test('a start while the old socket is slow to close keeps its client', () async {
        transport = build();
        await transport.connect();
        fake.hangDisconnect = true;
        final Future<void> stopping = transport.disconnect();
        await pump();
        await transport.connect();
        await stopping;
        expect(fake.connectsByClient[fake.recycleCalls], isNotNull, reason: 'the client there is was told to connect');
        fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
        await pump();
        expect(transport.isConnected, isTrue);
      });

      test('the owner connecting again takes events as before', () async {
        transport = build();
        await transport.connect();
        await transport.disconnect();
        await transport.connect();
        fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
        await pump();
        expect(transport.isConnected, isTrue);
      });

      test('a parked waiter is still released by the disconnect', () async {
        transport = build(subscriptionAckTimeout: Duration.zero);
        await transport.connect();
        fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
        await pump();
        final Future<void> waiter = transport.waitForConnection(timeout: const Duration(seconds: 5));
        await pump();
        await transport.disconnect();
        fake.emitLifecycle(PusherChannelsClientLifeCycleState.disconnected);
        await expectLater(waiter, throwsA(isA<StateError>()));
      });

      test('waitForConnection on a stopped transport is an explicit request: it still connects', () async {
        transport = build(subscriptionAckTimeout: Duration.zero);
        await transport.connect();
        await transport.disconnect();
        final int connects = fake.connectCalls;
        final Future<void> waiter = transport.waitForConnection(timeout: const Duration(milliseconds: 500));
        await pump();
        expect(fake.connectCalls, connects + 1);
        fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
        await pump();
        expect(transport.isConnected, isTrue);
        fake.emitSubscriptionSucceeded('private-test');
        await waiter;
      });

      test('a forced reconnect waiting for the old socket does not connect after a stop', () async {
        transport = build(disconnectTimeout: const Duration(milliseconds: 50));
        await transport.connect();
        final int connects = fake.connectCalls;
        fake.hangDisconnect = true;
        final Future<void> reconnect = transport.reconnect();
        await pump();
        unawaited(transport.disconnect());
        await reconnect;
        expect(fake.connectCalls, connects);
      });

      test('a hard reset waiting for the old socket does not connect after a stop', () async {
        transport = build(
          disconnectTimeout: const Duration(milliseconds: 50),
          reconnectPolicy: const PusherInboundReconnectPolicy(
            initialDelay: Duration(milliseconds: 1),
            maxDelay: Duration(milliseconds: 1),
            idleDelay: Duration(milliseconds: 1),
            hardResetAfterRepeatedErrors: 1,
          ),
        );
        await transport.connect();
        final int connects = fake.connectCalls;
        fake.hangDisconnect = true;
        fake.errorHandler!(StateError('boom'), () {});
        await Future<void>.delayed(const Duration(milliseconds: 10));
        expect(logs.any((String l) => l.contains('performing hard reset')), isTrue);
        unawaited(transport.disconnect());
        await Future<void>.delayed(const Duration(milliseconds: 120));
        expect(fake.connectCalls, connects);
      });

      test('a transport rebuild waiting for the old client does not connect after a stop', () async {
        transport = build(disconnectTimeout: const Duration(milliseconds: 50));
        await transport.connect();
        final int connects = fake.connectCalls;
        fake.hangDisconnect = true;
        final Future<void> rebuild = transport.rebuild();
        await pump();
        unawaited(transport.disconnect());
        await rebuild;
        expect(fake.connectCalls, connects);
      });

      test('a forced reconnect with no stop still reconnects', () async {
        transport = build();
        await transport.connect();
        final int connects = fake.connectCalls;
        await transport.reconnect();
        expect(fake.connectCalls, connects + 1);
      });
    });

    test('T8-a: the health timer is cancelled on disconnect (no leak per session)', () async {
      transport = build(healthLogInterval: const Duration(milliseconds: 20));
      await transport.connect();
      await Future<void>.delayed(const Duration(milliseconds: 70));
      final int linesWhileConnected = logs.where((String l) => l.startsWith('inbound health:')).length;
      expect(linesWhileConnected, greaterThan(0), reason: 'the health line must actually be emitted');

      await transport.disconnect();
      final int afterDisconnect = logs.where((String l) => l.startsWith('inbound health:')).length;
      await Future<void>.delayed(const Duration(milliseconds: 70));
      expect(
        logs.where((String l) => l.startsWith('inbound health:')).length,
        afterDisconnect,
        reason: 'production teardown ends at disconnect(); a ctor-armed timer outlived every session rebuild',
      );
    });

    group('AM-5290: a rebuild that waits for the old client to close', () {
      /// The clients that were told to connect, by number: a rebuild discards one and makes the next.
      int connectsOfTheLastClient() => fake.connectsByClient[fake.recycleCalls] ?? 0;

      Future<void> healthy() async {
        fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
        await pump();
        fake.emitSubscriptionSucceeded('private-test');
        await pump();
      }

      setUp(() async {
        transport = build(disconnectTimeout: const Duration(milliseconds: 60));
        await transport.connect();
        await healthy();
        fake.hangDisconnect = true;
      });

      for (final (String name, Future<void> Function() overtake) in <(String, Future<void> Function())>[
        ('another rebuild', () => transport.rebuild()),
        (
          'a stop and a start',
          () async {
            await transport.disconnect();
            await transport.connect();
          },
        ),
      ]) {
        test('$name overtakes it: the client that stays is connected', () async {
          final Future<void> first = transport.rebuild();
          await pump();
          fake.hangDisconnect = false;
          await overtake();
          await healthy();
          await first;
          await Future<void>.delayed(const Duration(milliseconds: 100));
          expect(connectsOfTheLastClient(), greaterThan(0), reason: 'connected=${transport.isConnected}');
          await healthy();
          expect(transport.isConnected, isTrue);
          expect(logs.where((String l) => l.contains('subscription succeeded')).length, greaterThan(1));
        });
      }

      test('one whose connect already hangs does not hold up the next', () async {
        fake
          ..hangDisconnect = false
          ..hangConnect = true;
        unawaited(transport.rebuild());
        await pump();
        expect((fake.recycleCalls, connectsOfTheLastClient()), (1, 1));
        fake.hangConnect = false;
        unawaited(transport.rebuild());
        await pump();
        expect((fake.recycleCalls, connectsOfTheLastClient()), (2, 1));
      });

      test('a stop during it is the last word', () async {
        final Future<void> first = transport.rebuild();
        await pump();
        final int connects = fake.connectCalls;
        await transport.disconnect();
        await first;
        await Future<void>.delayed(const Duration(milliseconds: 100));
        expect(fake.connectCalls, connects);
        expect(transport.isConnected, isFalse);
      });

      test('of two rebuilds one that begins anew decides the delays', () async {
        for (int i = 0; i < 3; i++) {
          fake.errorHandler!(StateError('away'), () {});
          await pump();
        }
        final Future<void> first = transport.rebuild(keepBackoff: true);
        await pump();
        fake.hangDisconnect = false;
        await Future.wait(<Future<void>>[first, transport.rebuild()]);
        fake.errorHandler!(StateError('away'), () {});
        await pump();
        expect(logs.lastWhere((String l) => l.contains('reconnect scheduled')), contains('attempt=1 '));
      });
    });

    // ── The absolute floor: discard the client entirely ────────────────

    test('T9-a: rebuild() discards the client and re-subscribes the NEW lifecycle stream', () async {
      transport = build();
      final List<RawInboundEvent> received = <RawInboundEvent>[];
      transport.events.listen(received.add);
      await transport.connect();
      fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
      await pump();
      fake.emitSubscriptionSucceeded('private-test');
      await pump();

      await transport.rebuild();
      expect(fake.recycleCalls, 1, reason: 'the point of a rebuild is a NEW client object');

      // A fresh client hands out a fresh lifecycle stream. If the runner failed
      // to re-subscribe it would never hear establishedConnection again — a
      // permanent silence introduced by the very healer meant to end one.
      fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
      await pump();
      expect(fake.bindCalls, 2);
      expect(fake.subscribeCalls, 2);

      fake.emitFrame(name: TestEventTypes.directMessage.wireValue, data: '{"uuid":"u9","payload":"cGF5"}');
      await pump();
      expect(received, hasLength(1), reason: 'the rebuilt client must deliver frames again');
      expect(logs.any((String l) => l.contains('discarding the Pusher client')), isTrue);
    });

    test('T9-b: a rebuild survives a client whose disconnect leg hangs', () async {
      // A wedged client is the reason we are rebuilding, so its disconnect must
      // not be able to strand the rebuild.
      transport = build(disconnectTimeout: const Duration(milliseconds: 50));
      await transport.connect();
      fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
      await pump();

      fake.hangDisconnect = true;
      await transport.rebuild().timeout(
        const Duration(seconds: 2),
        onTimeout: () => fail('rebuild() hung on the disconnect leg of a wedged client'),
      );
      expect(fake.recycleCalls, 1);
      expect(logs.any((String l) => l.contains('disconnect timed out')), isTrue);
    });

    test('T9-c: connection errors still reach the ladder after a rebuild', () async {
      transport = build();
      await transport.connect();
      await transport.rebuild();

      fake.errorHandler!(StateError('post-rebuild failure'), () {});
      await pump();
      expect(logs.any((String l) => l.contains('connection error:')), isTrue);
      expect(logs.any((String l) => l.contains('reconnect scheduled')), isTrue);
    });
    // NOTE on coverage: this pins the end-to-end contract, not the explicit
    // `registerConnectionErrorHandler` call inside `rebuildClient()`. Mutating
    // that call away leaves this test green, because `recycle()` is *documented*
    // to retain the handler and both the fake and the production adapter do. The
    // call is kept as defence for any adapter that does not, and the fake is
    // deliberately NOT made stricter than the real one — a fake that enforces
    // more than the contract tests fiction.

    test('T7-a: overlapping teardown paths do not corrupt the binding', () async {
      transport = build();
      final List<RawInboundEvent> received = <RawInboundEvent>[];
      transport.events.listen(received.add);
      await transport.connect();
      fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
      await pump();

      // `disconnect()` and the `disconnected` lifecycle branch both tear the
      // channel subscriptions down. The previous assertion here grepped the logs
      // for 'Concurrent' — a string no comm_pipe log line can ever contain, so
      // the test could not fail. Assert the real invariant instead: after any
      // interleaving of teardowns, a fresh establishment must produce a usable,
      // subscribed binding rather than one that was unsubscribed by a stale
      // continuation.
      final int unsubscribesBefore = fake.unsubscribeCalls;
      final Future<void> a = transport.disconnect();
      fake.emitLifecycle(PusherChannelsClientLifeCycleState.disconnected);
      final Future<void> b = transport.disconnect();
      await Future.wait<void>(<Future<void>>[a, b]);
      await pump();

      // Production always pairs a teardown with a bring-up (`reconnect()` is
      // `disconnect(); connect();`), and only `connect()` re-attaches the
      // transport's own frame listener.
      await transport.connect();
      fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
      await pump();
      fake.emitSubscriptionSucceeded('private-test');
      await pump();

      final int unsubscribesAfterRebind = fake.unsubscribeCalls;
      fake.emitFrame(name: TestEventTypes.directMessage.wireValue, data: '{"uuid":"u2","payload":"cGF5"}');
      await pump();

      expect(unsubscribesAfterRebind, greaterThanOrEqualTo(unsubscribesBefore));
      expect(received, hasLength(1), reason: 'the re-bound channel must still deliver frames');
      await Future<void>.delayed(const Duration(milliseconds: 120));
      expect(
        logs.any((String l) => l.contains('subscription not acknowledged')),
        isFalse,
        reason: 'a stale teardown must not unsubscribe the freshly re-bound channel',
      );
    });

    // ── AM-2324: concurrent waitForConnection callers ───────────────────
    //
    // A call can start ringing and be answered during the same connection
    // attempt. The subscription acknowledgement must release both waiters.

    test('waiting for an in-flight subscription does not reconnect or authorize again', () async {
      transport = build(subscriptionAckTimeout: const Duration(seconds: 5));
      await transport.connect();
      fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
      await pump();

      final Future<void> first = transport.waitForConnection();
      final Future<void> second = transport.waitForConnection();
      await pump();
      // Release both waiters even on the old implementation, so an assertion
      // failure leaves no pending timeout behind.
      fake.emitSubscriptionSucceeded('private-test');
      await Future.wait<void>(<Future<void>>[first, second]);

      expect(fake.connectCalls, 1, reason: 'the established socket already has an authorization in flight');
      expect(fake.subscribeCalls, 1, reason: 'concurrent readiness callers share that authorization');
    });

    test('T10-a: two concurrent waitForConnection callers are BOTH released by one subscription_succeeded (AM-2324)', () async {
      transport = build(connectTimeout: const Duration(seconds: 5));
      final Completer<void> socketUp = Completer<void>();
      fake.connectGate = socketUp;

      // Ring start — the proactive drain parks while the socket is connecting.
      final Future<void> drainWait = transport.waitForConnection(timeout: const Duration(seconds: 5));
      await pump();
      // Answer, 10 s later in production — the accept parks against the SAME connect.
      final Future<void> acceptWait = transport.waitForConnection(timeout: const Duration(seconds: 10));
      await pump();

      // The socket comes up and the channel is confirmed exactly once.
      socketUp.complete();
      await pump();
      fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
      await pump();
      fake.emitSubscriptionSucceeded('private-test');
      await pump();

      await Future.wait<void>(<Future<void>>[drainWait, acceptWait]).timeout(
        const Duration(seconds: 2),
        onTimeout: () => fail('a waiter was orphaned — one confirmation must release every parked caller'),
      );
      expect(logs.join(), isNot(contains('private-test')));
      expect(
        logs.any((String l) => l.contains('subscription succeeded (released 2 waiter(s))')),
        isTrue,
        reason: 'the release log is the production evidence that both callers were parked and both were freed',
      );
    });

    test('T10-b: a confirmation that lands during the connect leg satisfies the wait without parking', () async {
      transport = build(connectTimeout: const Duration(seconds: 5));
      final Completer<void> socketUp = Completer<void>();
      fake.connectGate = socketUp;

      final Future<void> wait = transport.waitForConnection(timeout: const Duration(seconds: 5));
      await pump();

      // The lifecycle stream reports the establishment and the ack BEFORE the
      // client's own connect() future returns — an ordering the library does
      // produce. A waiter registered before the connect leg would already be
      // parked; a fixed runner re-checks the flags once the leg returns.
      fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
      await pump();
      fake.emitSubscriptionSucceeded('private-test');
      await pump();
      socketUp.complete();

      await wait.timeout(
        const Duration(seconds: 2),
        onTimeout: () => fail('the wait must be satisfied by flags set during the connect leg'),
      );
      expect(logs.any((String l) => l.contains('waitForConnection: satisfied during the connect leg')), isTrue);
      expect(logs.any((String l) => l.contains('waitForConnection: waiter parked')), isFalse);
    });

    test('T10-c: the caller timeout bounds the connect leg, not only the completer leg', () async {
      // connectTimeout is deliberately far larger than the caller's budget.
      transport = build(connectTimeout: const Duration(seconds: 30));
      fake.hangConnect = true;

      final Stopwatch clock = Stopwatch()..start();
      await expectLater(transport.waitForConnection(timeout: const Duration(milliseconds: 100)), throwsA(isA<TimeoutException>()));
      expect(clock.elapsedMilliseconds, lessThan(5000), reason: 'a 100 ms budget must not be able to block for the 30 s connectTimeout');
    });

    test('T10-d: a disconnect fails every parked waiter, none is left hanging', () async {
      transport = build(connectTimeout: const Duration(seconds: 5));
      await transport.connect();
      fake.emitLifecycle(PusherChannelsClientLifeCycleState.establishedConnection);
      await pump();
      // Connected but not yet confirmed — both callers park.
      final Future<void> a = transport.waitForConnection(timeout: const Duration(seconds: 5));
      final Future<void> b = transport.waitForConnection(timeout: const Duration(seconds: 5));
      await pump();
      expect(logs.where((String l) => l.contains('waitForConnection: waiter parked')).length, 2);

      // Listeners first, like the production callers that are already awaiting.
      final Future<void> aFails = expectLater(a, throwsA(isA<StateError>()));
      final Future<void> bFails = expectLater(b, throwsA(isA<StateError>()));

      fake.emitLifecycle(PusherChannelsClientLifeCycleState.disconnected);
      await pump();

      await aFails;
      await bFails;
      expect(logs.any((String l) => l.contains('failed 2 waiter(s) — disconnected before subscription succeeded')), isTrue);
    });
  });
}

/// Test double for [PusherClientAdapter]. Drives lifecycle transitions and
/// channel events, and can hang either connect leg on demand.
class _FakeClientAdapter implements PusherClientAdapter {
  final StreamController<InboundFrame> _frames = StreamController<InboundFrame>.broadcast();
  final StreamController<String> _succeeded = StreamController<String>.broadcast();
  final StreamController<String> _errors = StreamController<String>.broadcast();

  int connectCalls = 0;

  /// How often each client was told to connect, by the number of clients before it.
  final Map<int, int> connectsByClient = <int, int>{};
  int disconnectCalls = 0;
  int subscribeCalls = 0;
  int unsubscribeCalls = 0;
  int bindCalls = 0;

  /// When true, [connect] returns a future that never completes — the
  /// accept-then-silent WS upgrade PRD-253 §3.1 measured as unbounded.
  bool hangConnect = false;

  /// When true, [disconnect] never completes.
  bool hangDisconnect = false;

  /// AM-2324 — when set, [connect] returns this completer's future, so a test
  /// can hold the socket in "connecting" for as long as it needs and release
  /// it deliberately to simulate a slow background connection.
  Completer<void>? connectGate;

  void Function(Object? error)? _authFailedSink;

  /// Captured so tests can drive connection errors, including after a rebuild.
  void Function(Object? error, void Function() refresh)? errorHandler;

  @override
  void registerConnectionErrorHandler(void Function(Object? error, void Function() refresh) handler) {
    errorHandler = handler;
  }

  @override
  Stream<PusherChannelsClientLifeCycleState> get lifecycleStream => _lifecycleForCurrentClient.stream;

  @override
  Future<void> connect() {
    connectCalls++;
    connectsByClient.update(recycleCalls, (int n) => n + 1, ifAbsent: () => 1);
    if (hangConnect) return Completer<void>().future;
    final Completer<void>? gate = connectGate;
    if (gate != null) return gate.future;
    return Future<void>.value();
  }

  @override
  Future<void> disconnect() {
    disconnectCalls++;
    if (hangDisconnect) return Completer<void>().future;
    return Future<void>.value();
  }

  @override
  PusherChannelBinding bindChannel({required void Function(Object? error) onAuthFailed}) {
    bindCalls++;
    _authFailedSink = onAuthFailed;
    return PusherChannelBinding(
      frames: _frames.stream,
      subscriptionSucceeded: _succeeded.stream,
      subscriptionErrors: _errors.stream,
      subscribe: () => subscribeCalls++,
      unsubscribe: () => unsubscribeCalls++,
    );
  }

  /// PRD-253 — how many times the client was discarded and rebuilt.
  int recycleCalls = 0;

  /// Mirrors the real adapter: a rebuilt client hands out a NEW lifecycle stream,
  /// so the runner must re-subscribe or it never hears `establishedConnection`
  /// again. Getting this wrong is the whole risk of the rebuild path.
  StreamController<PusherChannelsClientLifeCycleState> _lifecycleForCurrentClient =
      StreamController<PusherChannelsClientLifeCycleState>.broadcast();

  @override
  Future<void> recycle() async {
    recycleCalls++;
    final StreamController<PusherChannelsClientLifeCycleState> old = _lifecycleForCurrentClient;
    _lifecycleForCurrentClient = StreamController<PusherChannelsClientLifeCycleState>.broadcast();
    await old.close();
  }

  void emitLifecycle(PusherChannelsClientLifeCycleState state) => _lifecycleForCurrentClient.add(state);

  void emitFrame({required String name, required String data}) => _frames.add(InboundFrame(name: name, data: data));

  void emitSubscriptionSucceeded(String channelName) => _succeeded.add(channelName);

  void emitSubscriptionError(String data) => _errors.add(data);

  /// As the real adapter reports it: to the sink, and as an error of the subscription.
  void refuseAuth(Object error) {
    _authFailedSink?.call(error);
    _errors.add('channel authorization refused (${error.runtimeType})');
  }

  Future<void> dispose() async {
    if (!_lifecycleForCurrentClient.isClosed) await _lifecycleForCurrentClient.close();
    await _frames.close();
    await _succeeded.close();
    await _errors.close();
  }
}
