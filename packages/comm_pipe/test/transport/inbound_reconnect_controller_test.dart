import 'dart:async';
import 'dart:io';
import 'dart:math';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:test/test.dart';

/// Hermetic unit tests for [PusherInboundReconnectController].
///
/// PRD-125 §8.2 — every assertion uses an injected [_FakeReconnectClock]
/// so wall time never matters and the test suite stays deterministic.
void main() {
  group('PRD-125 §6 PusherInboundReconnectController', () {
    late _FakeReconnectClock clock;
    late _ActionRecorder actions;
    late List<String> log;
    late PusherInboundReconnectController controller;

    setUp(() {
      clock = _FakeReconnectClock();
      actions = _ActionRecorder();
      log = <String>[];
      controller = PusherInboundReconnectController(
        policy: const PusherInboundReconnectPolicy(),
        onRefresh: actions.recordRefresh,
        onHardReset: actions.recordHardReset,
        onLog: (level, message) => log.add('${level.name}: $message'),
        clock: clock,
      );
    });

    // ── PRD-125 §8.2 T2-a — first error schedules at initialDelay ──

    test('T2-a: first error schedules a reconnect at the initial delay window', () {
      controller.onError(const SocketException('boom'));

      expect(controller.hasPendingAttempt, isTrue);
      expect(controller.attempts, 1);
      // Default policy: 500 ms ± 50 % → between 250 ms and 750 ms.
      final Duration scheduled = clock.scheduledDelays.single;
      expect(scheduled.inMilliseconds, inInclusiveRange(250, 750));
    });

    // ── PRD-125 §8.2 T2-b — backoff schedule across attempts ───────

    test('T2-b: consecutive errors follow exponential backoff 500 ms / 1 s / 2 s / 5 s / 10 s', () async {
      // Use jitterFraction=0 to assert canonical schedule without jitter noise.
      clock.fixedDouble = 0.5; // Centre of the [0,1) range — 0 jitter offset.
      final PusherInboundReconnectController c = PusherInboundReconnectController(
        policy: const PusherInboundReconnectPolicy(jitterFraction: 0.0),
        onRefresh: actions.recordRefresh,
        onHardReset: actions.recordHardReset,
        clock: clock,
      );

      for (int i = 0; i < 5; i++) {
        // Use a different runtime type each attempt so we never escalate
        // to hard reset (T2-b is purely about delay schedule).
        final Object error = i.isEven ? const SocketException('x') : const FormatException('x');
        c.onError(error);
        await clock.fireAndSettle();
      }

      expect(clock.scheduledDelays, <Duration>[
        const Duration(milliseconds: 500),
        const Duration(seconds: 1),
        const Duration(seconds: 2),
        const Duration(seconds: 5),
        const Duration(seconds: 10),
      ]);
    });

    // ── PRD-125 §8.2 T2-c — cap at maxDelay after attempt 5 ────────

    test('T2-c: delay caps at policy.maxDelay (15 s) for attempts 6-7, then hits the PRD-229 idle floor', () async {
      clock.fixedDouble = 0.5;
      final PusherInboundReconnectController c = PusherInboundReconnectController(
        policy: const PusherInboundReconnectPolicy(jitterFraction: 0.0, idleAfter: Duration(seconds: 48)),
        onRefresh: actions.recordRefresh,
        onHardReset: actions.recordHardReset,
        clock: clock,
      );

      for (int i = 0; i < 8; i++) {
        c.onError(i.isEven ? const SocketException('a') : const FormatException('b'));
        await clock.fireAndSettle();
      }

      // First 5 follow the schedule; attempts 6-7 are capped at 15 s;
      // attempt 8 (idleAfter is over) settles on the 60 s idle poll.
      expect(clock.scheduledDelays.skip(5).take(2).toList(), List<Duration>.filled(2, const Duration(seconds: 15)));
      expect(clock.scheduledDelays.last, const Duration(seconds: 60));
    });

    // ── PRD-125 §8.2 T2-d — counters reset on establishedConnection ─

    test('T2-d: onLifecycleEstablished resets attempt counter and pending timer', () {
      controller.onError(const SocketException('a'));
      controller.onLifecycleEstablished();
      controller.onError(const SocketException('b'));

      // Two attempts total, but counter was reset between them, so the
      // second attempt is treated as attempt 1 again — observable via
      // the scheduled delay (initialDelay window).
      expect(controller.attempts, 1);
      expect(clock.scheduledDelays, hasLength(2));
      expect(clock.scheduledDelays.last.inMilliseconds, inInclusiveRange(250, 750));
    });

    // ── PRD-125 §8.2 T2-e — hard reset after 3 same-type errors ────

    test('T2-e: third consecutive same-runtimeType error escalates to hard reset', () async {
      clock.fixedDouble = 0.5;
      final PusherInboundReconnectController c = PusherInboundReconnectController(
        policy: const PusherInboundReconnectPolicy(jitterFraction: 0.0, hardResetAfterRepeatedErrors: 3),
        onRefresh: actions.recordRefresh,
        onHardReset: actions.recordHardReset,
        clock: clock,
      );

      // Three errors of the same runtime type in a row.
      c.onError(const SocketException('1'));
      await clock.fireAndSettle();
      c.onError(const SocketException('2'));
      await clock.fireAndSettle();
      c.onError(const SocketException('3'));
      await clock.fireAndSettle();

      expect(actions.refreshCount, 2, reason: 'attempts 1 + 2 use refresh');
      expect(actions.hardResetCount, 1, reason: 'attempt 3 escalates to hard reset');
      expect(c.lastScheduledKind, ReconnectAttemptKind.hardReset);
    });

    // ── PRD-125 §8.2 T2-f — mixed runtimeTypes do NOT escalate ─────

    test('T2-f: mixed-runtimeType error stream resets the same-type streak', () async {
      clock.fixedDouble = 0.5;
      final PusherInboundReconnectController c = PusherInboundReconnectController(
        policy: const PusherInboundReconnectPolicy(jitterFraction: 0.0, hardResetAfterRepeatedErrors: 3),
        onRefresh: actions.recordRefresh,
        onHardReset: actions.recordHardReset,
        clock: clock,
      );

      c.onError(const SocketException('a'));
      await clock.fireAndSettle();
      c.onError(const FormatException('b'));
      await clock.fireAndSettle();
      c.onError(const SocketException('c'));
      await clock.fireAndSettle();

      expect(actions.hardResetCount, 0, reason: 'streak broken by FormatException — no escalation');
      expect(actions.refreshCount, 3);
    });

    // ── PRD-125 §8.2 T2-g — dispose cancels pending timer ──────────

    test('T2-g: stop() cancels pending timer and subsequent errors short-circuit', () {
      controller.onError(const SocketException('a'));
      expect(controller.hasPendingAttempt, isTrue);

      controller.stop();
      expect(controller.hasPendingAttempt, isFalse);
      expect(controller.isStopped, isTrue);

      // Further errors must be ignored.
      controller.onError(const SocketException('b'));
      expect(clock.scheduledDelays, hasLength(1), reason: 'no new schedule after stop()');
    });

    // ── PRD-125 §8.2 T2-h — disconnect/resume integration ──────────

    test('T2-h: stop() then resume() lets a fresh error schedule again with attempt counter reset', () {
      controller.onError(const SocketException('a'));
      controller.stop();
      expect(controller.attempts, 1);

      controller.resume();
      expect(controller.isStopped, isFalse);
      expect(controller.attempts, 0);

      controller.onError(const SocketException('a'));
      expect(controller.attempts, 1, reason: 'attempt counter reset by resume()');
    });

    // ── PRD-125 §8.2 T2-i — auth failure halts forever ─────────────

    test('T2-i: markAuthFailure halts the controller and blocks future scheduling', () {
      controller.markAuthFailure();
      expect(controller.isHalted, isTrue);

      controller.onError(const SocketException('after-halt'));
      expect(controller.hasPendingAttempt, isFalse);
      expect(clock.scheduledDelays, isEmpty);

      // resume() lifts the halt — used when the app refreshes the
      // token and explicitly reconnects.
      controller.resume();
      expect(controller.isHalted, isFalse);
      controller.onError(const SocketException('after-resume'));
      expect(clock.scheduledDelays, hasLength(1));
    });

    // ── PRD-125 §8.2 T2-j — hot-loop guard on synchronous re-error ─

    test('T2-j: errors fired during an in-flight action are coalesced into one next attempt, after the usual delay', () async {
      clock.fixedDouble = 0.5;
      final Completer<void> refreshGate = Completer<void>();
      final PusherInboundReconnectController c = PusherInboundReconnectController(
        policy: const PusherInboundReconnectPolicy(jitterFraction: 0.0),
        onRefresh: () {
          actions.refreshCount++;
          // Synchronously fire another error mid-action — controller MUST
          // coalesce because _actionInFlight is true.
          // We need a backref to call onError; use the closure-captured
          // controller via a late binding through the recorder.
          actions.simulateRecursiveError?.call();
        },
        onHardReset: actions.recordHardReset,
        clock: clock,
      );
      actions.simulateRecursiveError = () => c.onError(const SocketException('reentry'));

      c.onError(const SocketException('first'));
      await clock.fireAndSettle();
      refreshGate.complete();

      // The reentrant onError schedules nothing while the action runs. When
      // it is over there is one next attempt, a step further in the backoff:
      // no hot loop, and no standstill either.
      expect(clock.scheduledDelays, const <Duration>[Duration(milliseconds: 500), Duration(seconds: 1)]);
      expect(actions.refreshCount, 1);
    });

    // ── PRD-125 §8.2 T2-k — jitter stays within bounds ─────────────

    test('T2-k: jitter never produces a delay outside [50 %, 150 %] of base', () {
      // Statistical: 1000 schedules at attempt 1, with policy default
      // 50 % jitter, all must fall in [250 ms, 750 ms] inclusive.
      final _CountingRandomClock counter = _CountingRandomClock();
      final PusherInboundReconnectController c = PusherInboundReconnectController(
        policy: const PusherInboundReconnectPolicy(),
        onRefresh: actions.recordRefresh,
        onHardReset: actions.recordHardReset,
        clock: counter,
      );

      for (int i = 0; i < 1000; i++) {
        c.onError(const SocketException('x'));
        c.onLifecycleEstablished(); // reset for next iteration
      }

      for (final Duration d in counter.scheduledDelays) {
        expect(d.inMilliseconds, inInclusiveRange(250, 750), reason: 'observed delay outside jitter window: $d');
      }
      expect(counter.scheduledDelays, hasLength(1000));
    });

    // ── PRD-125 §8.2 T2-l — clock seam observability ───────────────

    test('T2-l: lastScheduledDelay and lastScheduledKind expose the controller decision', () {
      clock.fixedDouble = 0.5;
      final PusherInboundReconnectController c = PusherInboundReconnectController(
        policy: const PusherInboundReconnectPolicy(jitterFraction: 0.0),
        onRefresh: actions.recordRefresh,
        onHardReset: actions.recordHardReset,
        clock: clock,
      );

      c.onError(const SocketException('a'));
      expect(c.lastScheduledDelay, const Duration(milliseconds: 500));
      expect(c.lastScheduledKind, ReconnectAttemptKind.refresh);
    });

    // ── PRD-125 §8.2 T2-m — coalescing within a single error wave ──

    test('T2-m: a flood of errors before the first action fires schedules only one timer', () {
      // Real-world: dart_pusher_channels can fire its error handler
      // multiple times in quick succession for the same dead socket.
      // The controller MUST coalesce.
      for (int i = 0; i < 10; i++) {
        controller.onError(SocketException('flood-$i'));
      }

      expect(clock.scheduledDelays, hasLength(1));
      expect(controller.attempts, 1);
    });

    // ── PRD-229 A3 T2-n — prolonged-outage idle floor ──────────────

    test('T2-n: attempts past idleAfter stay on the 60 s idle poll', () async {
      clock.fixedDouble = 0.5;
      final PusherInboundReconnectController c = PusherInboundReconnectController(
        policy: const PusherInboundReconnectPolicy(jitterFraction: 0.0, idleAfter: Duration(seconds: 48)),
        onRefresh: actions.recordRefresh,
        onHardReset: actions.recordHardReset,
        clock: clock,
      );

      for (int i = 0; i < 10; i++) {
        c.onError(i.isEven ? const SocketException('a') : const FormatException('b'));
        await clock.fireAndSettle();
      }

      // Attempts 8, 9, 10 all schedule at idleDelay — a floor, not a give-up.
      expect(clock.scheduledDelays.skip(7).toList(), List<Duration>.filled(3, const Duration(seconds: 60)));
    });

    // ── PRD-229 A3 T2-o — offline predicate: idle probe, no attempt burn ──

    test('T2-o: offline network predicate schedules idle probes without burning attempts', () async {
      clock.fixedDouble = 0.5;
      final PusherInboundReconnectController c = PusherInboundReconnectController(
        policy: const PusherInboundReconnectPolicy(jitterFraction: 0.0),
        onRefresh: actions.recordRefresh,
        onHardReset: actions.recordHardReset,
        isNetworkAvailable: () => false,
        clock: clock,
      );

      c.onError(const SocketException('down'));

      expect(clock.scheduledDelays.single, const Duration(seconds: 60));
      expect(c.attempts, 0, reason: 'offline probes must not consume the fast ladder');

      // Still offline at fire time: no action runs, the probe re-arms.
      await clock.fireAndSettle();
      expect(actions.refreshCount, 0);
      expect(actions.hardResetCount, 0);
      expect(clock.scheduledDelays, hasLength(2));
      expect(clock.scheduledDelays.last, const Duration(seconds: 60));
      expect(c.attempts, 0);
    });

    // ── PRD-229 A3 T2-p — predicate flips online: ladder resumes ──

    test('T2-p: network returning lets the pending idle probe act and the fast ladder resume', () async {
      clock.fixedDouble = 0.5;
      bool online = false;
      final PusherInboundReconnectController c = PusherInboundReconnectController(
        policy: const PusherInboundReconnectPolicy(jitterFraction: 0.0, hardResetAfterRepeatedErrors: 3),
        onRefresh: actions.recordRefresh,
        onHardReset: actions.recordHardReset,
        isNetworkAvailable: () => online,
        clock: clock,
      );

      // Repeated SAME-TYPE errors while offline: only the first schedules
      // (idle probe); the rest coalesce. None of them may charge the
      // same-type streak (see the hard-reset assertion below).
      c.onError(const SocketException('down'));
      c.onError(const SocketException('down'));
      c.onError(const SocketException('down'));
      expect(clock.scheduledDelays.single, const Duration(seconds: 60));

      // Network restored before the probe fires — the probe runs the
      // cheap refresh action.
      online = true;
      await clock.fireAndSettle();
      expect(actions.refreshCount, 1);

      // A subsequent error uses the fast ladder from attempt 1 — and stays
      // a refresh: the offline errors did not pre-charge the streak, so
      // this is streak position 1 of 3, not an instant hard reset.
      c.onError(const SocketException('still down'));
      expect(c.attempts, 1);
      expect(clock.scheduledDelays.last, const Duration(milliseconds: 500));
      expect(c.lastScheduledKind, ReconnectAttemptKind.refresh);
    });

    // ── AM-5290 — a failed hard reset is not the end ───────────────

    group('AM-5290 the server is away', () {
      /// The server is away for [away] and every attempt until then fails, a hard reset by an error that comes while it is still awaited.
      /// Answers how long after its return the connection is up again.
      Future<Duration> outage(Duration away, _FakeReconnectClock clock) async {
        Duration now = Duration.zero;
        bool isBack = false;
        late final PusherInboundReconnectController c;
        void attempt() {
          if (now < away) return c.onError(const SocketException('away'));
          isBack = true;
          c.onLifecycleEstablished();
        }

        c = PusherInboundReconnectController(
          policy: const PusherInboundReconnectPolicy(),
          onRefresh: attempt,
          onHardReset: () async {
            await Future<void>.delayed(Duration.zero);
            attempt();
          },
          clock: clock,
        );
        c.onError(const SocketException('cut'));
        while (!isBack) {
          expect(c.hasPendingAttempt, isTrue, reason: 'nothing is scheduled after $now');
          now += clock.scheduledDelays.last;
          await clock.fireAndSettle();
        }
        expect(c.hasPendingAttempt, isFalse);

        return now - away;
      }

      test('a hard reset that fails is followed by a fourth attempt', () async {
        controller = PusherInboundReconnectController(
          policy: const PusherInboundReconnectPolicy(),
          onRefresh: actions.recordRefresh,
          onHardReset: () async {
            await actions.recordHardReset();
            controller
              ..onError(const SocketException('3'))
              ..onError(const SocketException('and its echo'));
          },
          clock: clock,
        );
        controller.onError(const SocketException('1'));
        await clock.fireAndSettle();
        controller.onError(const SocketException('2'));
        await clock.fireAndSettle();
        controller.onError(const SocketException('3'));
        await clock.fireAndSettle();
        expect(actions.hardResetCount, 1);
        expect(controller.attempts, 4);
        expect(controller.hasPendingAttempt, isTrue);
      });

      for (final int seconds in <int>[10, 60, 180]) {
        test('for $seconds s: the next attempt after its return comes within 15 s', () async {
          for (int seed = 0; seed < 50; seed++) {
            expect(
              await outage(Duration(seconds: seconds), _RandomReconnectClock(seed)),
              lessThanOrEqualTo(const Duration(seconds: 15)),
              reason: 'seed $seed',
            );
          }
        });
      }

      test('for three minutes, whatever is drawn every time: within 15 s as well', () async {
        for (int i = 0; i < 100; i++) {
          final double chance = i / 100;
          expect(
            await outage(const Duration(minutes: 3), _FakeReconnectClock()..fixedDouble = chance),
            lessThanOrEqualTo(const Duration(seconds: 15)),
          );
        }
      });

      test('for longer than about four minutes: a minute between attempts', () async {
        final PusherInboundReconnectController c = PusherInboundReconnectController(
          policy: const PusherInboundReconnectPolicy(),
          onRefresh: actions.recordRefresh,
          onHardReset: actions.recordHardReset,
          clock: clock..fixedDouble = 0.5,
        );
        while (clock.scheduledDelays.isEmpty || clock.scheduledDelays.last < const Duration(seconds: 60)) {
          c.onError(const SocketException('away'));
          await clock.fireAndSettle();
        }
        final Duration before = clock.scheduledDelays.reversed.skip(1).reduce((Duration a, Duration b) => a + b);
        expect(before.inSeconds, inInclusiveRange(210, 270));
      });

      /// Six minutes away, with a rebuild by the heartbeat every 90 s.
      Future<PusherInboundReconnectController> sixMinutesAway() async {
        final PusherInboundReconnectController c = PusherInboundReconnectController(
          policy: const PusherInboundReconnectPolicy(),
          onRefresh: actions.recordRefresh,
          onHardReset: actions.recordHardReset,
          clock: clock..fixedDouble = 0.5,
        );
        Duration now = Duration.zero;
        Duration rebuilt = Duration.zero;
        while (now < const Duration(minutes: 6)) {
          c.onError(const SocketException('away'));
          now += clock.scheduledDelays.last;
          await clock.fireAndSettle();
          if (now - rebuilt >= const Duration(seconds: 90)) {
            rebuilt = now;
            c
              ..stop()
              ..resume(keepAttempts: true);
          }
        }
        return c;
      }

      test('a connection made anew while the server is away goes on with the backoff', () async {
        await sixMinutesAway();
        expect(clock.scheduledDelays.last, const Duration(seconds: 60));
      });

      test('after minutes without internet another network comes, its first attempt fails: the second follows at once', () async {
        final PusherInboundReconnectController c = await sixMinutesAway();
        c
          ..stop()
          ..resume()
          ..onError(const SocketException('not ready yet'));
        expect(clock.scheduledDelays.last, const Duration(milliseconds: 500));
      });

      test('a wait that was cut short counts only for as long as it lasted', () async {
        final PusherInboundReconnectController c = PusherInboundReconnectController(
          policy: const PusherInboundReconnectPolicy(),
          onRefresh: actions.recordRefresh,
          onHardReset: actions.recordHardReset,
          clock: clock..fixedDouble = 0.5,
        );
        for (int i = 0; i < 5; i++) {
          c.onError(const SocketException('away'));
          await clock.fireAndSettle();
        }
        // A socket comes up after two seconds each time and brings no subscription.
        int cut = 0;
        while (clock.scheduledDelays.last < const Duration(seconds: 48)) {
          c.onError(const SocketException('no subscription'));
          clock.now += const Duration(seconds: 2);
          c.onSocketEstablished();
          cut++;
        }
        // 18.5 s of whole waits, and the rest of the four minutes by twos.
        expect(cut, 112);
        // Longer than the wait itself nothing counts: a computer asleep has not tried.
        final PusherInboundReconnectController asleep = PusherInboundReconnectController(
          policy: const PusherInboundReconnectPolicy(),
          onRefresh: actions.recordRefresh,
          onHardReset: actions.recordHardReset,
          clock: clock,
        )..onError(const SocketException('away'));
        clock.now += const Duration(hours: 8);
        asleep
          ..stop()
          ..resume(keepAttempts: true)
          ..onError(const SocketException('away'));
        expect(clock.scheduledDelays.last, const Duration(seconds: 1));
      });

      test('a confirmed subscription leaves nothing of the waits before', () async {
        final PusherInboundReconnectController c = PusherInboundReconnectController(
          policy: const PusherInboundReconnectPolicy(jitterFraction: 0, idleAfter: Duration(milliseconds: 400)),
          onRefresh: actions.recordRefresh,
          onHardReset: actions.recordHardReset,
          clock: clock,
        )..onError(const SocketException('cut'));
        clock.now += const Duration(milliseconds: 450);
        c
          ..onLifecycleEstablished()
          ..onError(const SocketException('cut'));
        expect(clock.scheduledDelays.last, const Duration(milliseconds: 500));
      });

      test('a confirmed subscription lifts a halt', () {
        controller
          ..markAuthFailure()
          ..onSocketEstablished();
        expect(controller.isHalted, isTrue);
        controller
          ..onLifecycleEstablished()
          ..onError(const SocketException('cut'));
        expect(controller.isHalted, isFalse);
        expect(controller.hasPendingAttempt, isTrue);
      });

      test('the longest delays are spread, not gathered at 15 s', () async {
        final List<Duration> delays = <Duration>[];
        for (int i = 0; i < 100; i++) {
          final _FakeReconnectClock clock = _FakeReconnectClock()..fixedDouble = i / 100;
          final PusherInboundReconnectController c = PusherInboundReconnectController(
            policy: const PusherInboundReconnectPolicy(),
            onRefresh: actions.recordRefresh,
            onHardReset: actions.recordHardReset,
            clock: clock,
          );
          for (int attempt = 0; attempt < 6; attempt++) {
            c.onError(const SocketException('away'));
            if (attempt < 5) await clock.fireAndSettle();
          }
          delays.add(clock.scheduledDelays.last);
        }
        expect(delays.toSet(), hasLength(100));
        expect(delays.first, const Duration(milliseconds: 7500));
        expect(delays.last, lessThan(const Duration(seconds: 15)));
      });

      test('a stop or an auth failure during a hard reset that fails: no attempt afterwards', () async {
        for (final void Function(PusherInboundReconnectController) end in <void Function(PusherInboundReconnectController)>[
          (PusherInboundReconnectController c) => c.stop(),
          (PusherInboundReconnectController c) => c.markAuthFailure(),
        ]) {
          final _FakeReconnectClock clock = _FakeReconnectClock();
          late final PusherInboundReconnectController c;
          c = PusherInboundReconnectController(
            policy: const PusherInboundReconnectPolicy(hardResetAfterRepeatedErrors: 1),
            onRefresh: actions.recordRefresh,
            onHardReset: () async {
              c.onError(const SocketException('away'));
              end(c);
              c.onError(const SocketException('late'));
            },
            clock: clock,
          );
          c.onError(const SocketException('cut'));
          await clock.fireAndSettle();
          expect(clock.scheduledDelays, hasLength(1));
          expect(c.hasPendingAttempt, isFalse);
        }
      });

      test('the network goes during a hard reset: a slow probe follows, as without a network', () async {
        bool isOnline = true;
        late final PusherInboundReconnectController c;
        c = PusherInboundReconnectController(
          policy: const PusherInboundReconnectPolicy(hardResetAfterRepeatedErrors: 1),
          onRefresh: actions.recordRefresh,
          onHardReset: () async {
            isOnline = false;
            c.onError(const SocketException('away'));
          },
          isNetworkAvailable: () => isOnline,
          clock: clock..fixedDouble = 0.5,
        );
        c.onError(const SocketException('cut'));
        await clock.fireAndSettle();
        expect(clock.scheduledDelays.last, const Duration(seconds: 60));
        expect(c.attempts, 1);
      });
    });

    // ── Auth halt + stop interplay ─────────────────────────────────

    test('halted controller ignores further onError calls until resume()', () {
      controller.markAuthFailure();
      controller.onError(const SocketException('first'));
      controller.onError(const SocketException('second'));
      expect(clock.scheduledDelays, isEmpty);
      expect(controller.attempts, 0);
    });

    // ── Lifecycle log emits when counters had progress ─────────────

    test('onLifecycleEstablished logs a reset summary only when counters were non-zero', () {
      controller.onLifecycleEstablished();
      expect(log.where((String l) => l.contains('reset on establishedConnection')), isEmpty);

      controller.onError(const SocketException('a'));
      controller.onLifecycleEstablished();
      expect(log.where((String l) => l.contains('reset on establishedConnection')), hasLength(1));
    });
  });
}

// ── Test infrastructure ──────────────────────────────────────────────

/// Test seam: deterministic, manually-fired clock.
class _FakeReconnectClock implements ReconnectClock {
  final List<Duration> scheduledDelays = <Duration>[];
  void Function()? _pendingCallback;

  Duration now = Duration.zero;

  @override
  Duration elapsed() => now;

  /// Fixed value returned by [nextDouble]. Defaults to 0.0 which
  /// produces a -jitterFraction multiplier (lower bound).
  double fixedDouble = 0.0;

  @override
  Timer schedule(Duration delay, void Function() callback) {
    scheduledDelays.add(delay);
    _pendingCallback = callback;
    return Timer(const Duration(days: 365), () {});
  }

  @override
  double nextDouble() => fixedDouble;

  /// Fire the pending callback synchronously.
  void fire() {
    final void Function()? cb = _pendingCallback;
    _pendingCallback = null;
    cb?.call();
  }

  /// Fire the pending callback and let any microtasks queued inside
  /// the action settle.
  Future<void> fireAndSettle() async {
    fire();
    // Wait for microtasks to drain: the controller wraps actions in a
    // microtask so refresh/hardReset only run after the timer body.
    for (int i = 0; i < 5; i++) {
      await Future<void>.delayed(Duration.zero);
    }
  }
}

/// Draws another delay each time, as a client does.
class _RandomReconnectClock extends _FakeReconnectClock {
  _RandomReconnectClock(int seed) : _random = Random(seed);

  final Random _random;

  @override
  double nextDouble() => _random.nextDouble();
}

/// Counts schedule calls without storing pending callbacks (for the
/// statistical jitter test where we don't care about firing).
class _CountingRandomClock implements ReconnectClock {
  final List<Duration> scheduledDelays = <Duration>[];
  int _seed = 0;

  @override
  Duration elapsed() => Duration.zero;

  @override
  Timer schedule(Duration delay, void Function() callback) {
    scheduledDelays.add(delay);
    return Timer(const Duration(days: 365), () {});
  }

  @override
  double nextDouble() {
    // Linear sweep across [0, 1) — exposes every jitter offset.
    _seed = (_seed + 1) % 1000;
    return _seed / 1000.0;
  }
}

/// Records action invocations and lets a test schedule a synchronous
/// recursive error from inside [recordRefresh].
class _ActionRecorder {
  int refreshCount = 0;
  int hardResetCount = 0;
  void Function()? simulateRecursiveError;

  void recordRefresh() {
    refreshCount++;
    simulateRecursiveError?.call();
  }

  Future<void> recordHardReset() async {
    hardResetCount++;
  }
}
