import 'package:comm_pipe/comm_pipe.dart';
import 'package:test/test.dart';

import '../helpers.dart';

void main() {
  group('HeartbeatController (PRD-CP-43)', () {
    late int sendCount;
    late int reconnectCount;
    late FakePeriodicTimer? timer;

    Future<void> sendHeartbeat() async => sendCount++;
    Future<void> forceReconnect() async => reconnectCount++;

    HeartbeatController build({
      bool enabled = true,
      Duration interval = const Duration(milliseconds: 1000),
      double reconnectMultiplier = 1.5,
      bool Function()? isConnected,
    }) {
      return HeartbeatController(
        config: HeartbeatConfig(enabled: enabled, interval: interval, reconnectMultiplier: reconnectMultiplier),
        sendHeartbeat: sendHeartbeat,
        forceReconnect: forceReconnect,
        isConnected: isConnected ?? () => true,
        timerFactory: (Duration period, void Function() onTick) {
          timer = FakePeriodicTimer(onTick);
          return timer!;
        },
      );
    }

    setUp(() {
      sendCount = 0;
      reconnectCount = 0;
      timer = null;
    });

    // tick = interval / 2 = 500ms. T=1000ms (tick 2). reconnect=1500ms (tick 3).

    test('H-a: no heartbeat while idle < T', () {
      build().start();
      timer!.fire(); // idle 500 < 1000
      expect(sendCount, 0);
      expect(reconnectCount, 0);
    });

    test('H-b: sends exactly once when idle first crosses T', () {
      build().start();
      timer!.fire(); // 500
      timer!.fire(); // 1000 → send
      expect(sendCount, 1);
      expect(reconnectCount, 0);
    });

    test('H-c: recordActivity resets the idle clock', () {
      final HeartbeatController c = build();
      c.start();
      timer!.fire(); // 500
      c.recordActivity(); // a realtime frame arrived
      timer!.fire(); // activity seen → idle reset to 0 (no send)
      timer!.fire(); // 500
      expect(sendCount, 0, reason: 'activity deferred the probe past T');
      timer!.fire(); // 1000 → send
      expect(sendCount, 1);
    });

    test('H-d: forces reconnect at T*1.5 and does not also send in that tick', () {
      build().start();
      timer!.fire(); // 500
      timer!.fire(); // 1000 → send
      expect(sendCount, 1);
      timer!.fire(); // 1500 → reconnect (not a second send)
      expect(reconnectCount, 1);
      expect(sendCount, 1);
    });

    test('H-e: idle resets after a reconnect (no second reconnect for another T*1.5)', () {
      build().start();
      timer!.fire(); // 500
      timer!.fire(); // 1000 → send
      timer!.fire(); // 1500 → reconnect, idle reset
      expect(reconnectCount, 1);
      timer!.fire(); // 500
      timer!.fire(); // 1000 → send again
      expect(reconnectCount, 1, reason: 'no second reconnect yet');
      expect(sendCount, 2);
      timer!.fire(); // 1500 → reconnect again
      expect(reconnectCount, 2);
    });

    test('H-f: disabled controller arms no timer and ignores activity/ticks', () {
      final HeartbeatController c = build(enabled: false);
      c.start();
      expect(timer, isNull, reason: 'no timer armed when disabled');
      c.recordActivity(); // must not throw
    });

    test('H-g: a throwing callback is swallowed and never breaks the loop', () async {
      final HeartbeatController c = HeartbeatController(
        config: const HeartbeatConfig(enabled: true, interval: Duration(milliseconds: 1000)),
        sendHeartbeat: () async => throw StateError('boom'),
        forceReconnect: () async => reconnectCount++,
        timerFactory: (Duration period, void Function() onTick) {
          timer = FakePeriodicTimer(onTick);
          return timer!;
        },
      );
      c.start();
      timer!.fire(); // 500
      timer!.fire(); // 1000 → send throws (swallowed)
      await Future<void>.delayed(Duration.zero);
      // The loop survives: reconnect still fires at 1500.
      timer!.fire(); // 1500 → reconnect
      expect(reconnectCount, 1);
    });

    test('H-h: stop cancels the timer; no callbacks fire afterwards', () {
      final HeartbeatController c = build();
      c.start();
      expect(timer!.isActive, isTrue);
      c.stop();
      expect(timer!.isActive, isFalse);
      timer!.fire(); // _stopped guard → no-op even if a stale tick lands
      expect(sendCount, 0);
      expect(reconnectCount, 0);
    });

    test('H-i: reconnectThreshold math honours interval and multiplier', () {
      expect(const HeartbeatConfig(interval: Duration(seconds: 10)).reconnectThreshold, const Duration(seconds: 15));
      expect(
        const HeartbeatConfig(interval: Duration(seconds: 10), reconnectMultiplier: 2.0).reconnectThreshold,
        const Duration(seconds: 20),
      );
    });

    test('H-j: never PROBES while transport is disconnected, and does not reconnect before the grace', () {
      // PRD-253 WS-2 — the "no reconnect" half is now bounded by
      // HeartbeatConfig.disconnectedGrace (default 2 × reconnectThreshold =
      // 3000ms here). Four ticks = 2000ms, still inside the grace.
      build(isConnected: () => false).start();
      timer!.fire(); // 500 — but disconnected → idle held at 0
      timer!.fire(); // would be 1000 (T) if accumulating
      timer!.fire(); // would be 1500 (T*1.5) if accumulating
      timer!.fire(); // 2000 of disconnect grace
      expect(sendCount, 0, reason: 'no probe while known-disconnected — there is no echo to expect');
      expect(reconnectCount, 0, reason: 'still inside the disconnect grace');
    });

    test('H-k: resumes probing after the transport comes back, with a full T grace', () {
      bool connected = false;
      build(isConnected: () => connected).start();
      timer!.fire(); // disconnected → suspended
      timer!.fire(); // still disconnected
      expect(sendCount, 0);

      connected = true;
      timer!.fire(); // first connected tick → idle starts at 0 (500)
      expect(sendCount, 0, reason: 'idle resets on reconnect; no immediate probe');
      timer!.fire(); // 1000 → send
      expect(sendCount, 1);
    });

    test('H-l: a disconnect mid-idle cancels an imminent probe', () {
      bool connected = true;
      build(isConnected: () => connected).start();
      timer!.fire(); // 500
      connected = false;
      timer!.fire(); // disconnected → idle reset, suspended
      connected = true;
      timer!.fire(); // 500 again (not 1500) — no send
      expect(sendCount, 0);
      timer!.fire(); // 1000 → send
      expect(sendCount, 1);
    });

    test('start is idempotent (does not re-arm a second timer)', () {
      final HeartbeatController c = build();
      c.start();
      final FakePeriodicTimer first = timer!;
      c.start();
      expect(identical(timer, first), isTrue, reason: 'second start is a no-op while running');
    });
  });

  // PRD-253 WS-2 — the watchdog must not defer to the transport's own recovery
  // indefinitely. Before this, `!isConnected()` suspended the probe AND the
  // watchdog forever, so a wedged transport (unbounded connect leg holding
  // `_connecting`, or a reconnect controller with no error left to react to)
  // switched off the last healer in the app and only a restart recovered.
  group('HeartbeatController disconnect grace (PRD-253 WS-2)', () {
    late int reconnectCount;
    late int rebuildCount;
    late FakePeriodicTimer? timer;
    late List<String> logs;

    HeartbeatController build({
      Duration interval = const Duration(milliseconds: 1000),
      double disconnectedGraceMultiplier = 2.0,
      required bool Function() isConnected,
      bool Function()? isNetworkAvailable,
      Duration absoluteSilence = Duration.zero,
    }) {
      return HeartbeatController(
        config: HeartbeatConfig(
          enabled: true,
          interval: interval,
          disconnectedGraceMultiplier: disconnectedGraceMultiplier,
          absoluteSilence: absoluteSilence,
        ),
        sendHeartbeat: () async {},
        forceReconnect: () async => reconnectCount++,
        forceRebuild: () async => rebuildCount++,
        isConnected: isConnected,
        isNetworkAvailable: isNetworkAvailable ?? () => true,
        onLog: (LogLevel level, String message) => logs.add(message),
        timerFactory: (Duration period, void Function() onTick) {
          timer = FakePeriodicTimer(onTick);
          return timer!;
        },
      );
    }

    setUp(() {
      reconnectCount = 0;
      rebuildCount = 0;
      timer = null;
      logs = <String>[];
    });

    // interval 1000 ⇒ tick 500, reconnectThreshold 1500, grace (×2) 3000.

    test('W2-a: forces a reconnect once the disconnect grace expires', () {
      build(isConnected: () => false).start();
      for (int i = 0; i < 5; i++) {
        timer!.fire(); // 2500ms of disconnect
      }
      expect(reconnectCount, 0, reason: '2500ms < 3000ms grace');
      timer!.fire(); // 3000ms → grace expired
      expect(reconnectCount, 1, reason: 'watchdog must stop deferring to a transport that never comes back');
      expect(logs.any((String l) => l.contains('still not connected')), isTrue);
    });

    test('W2-b: the grace restarts after a forced reconnect (no reconnect storm)', () {
      build(isConnected: () => false).start();
      for (int i = 0; i < 6; i++) {
        timer!.fire();
      }
      expect(reconnectCount, 1);
      for (int i = 0; i < 5; i++) {
        timer!.fire(); // 2500ms into the SECOND grace window
      }
      expect(reconnectCount, 1, reason: 'one force per grace window, not one per tick');
      timer!.fire();
      expect(reconnectCount, 2);
    });

    test('W2-c: a transport that reconnects within the grace is left alone', () {
      bool connected = false;
      final HeartbeatController c = build(isConnected: () => connected);
      c.start();
      timer!.fire();
      timer!.fire(); // 1000ms of disconnect, inside the grace
      connected = true;
      for (int i = 0; i < 6; i++) {
        // A live socket delivers frames, so the ordinary idle watchdog stays
        // quiet and this test isolates the grace path.
        c.recordActivity();
        timer!.fire();
      }
      expect(reconnectCount, 0, reason: 'the transport recovered on its own; no forced reconnect');
      expect(logs.any((String l) => l.contains('resuming liveness probes')), isTrue);
    });

    test('W2-d: the disconnect counter resets, so a later disconnect gets a full grace', () {
      bool connected = false;
      build(isConnected: () => connected).start();
      timer!.fire();
      timer!.fire();
      timer!.fire(); // 1500ms of disconnect
      connected = true;
      timer!.fire(); // reconnected → counter reset
      connected = false;
      for (int i = 0; i < 5; i++) {
        timer!.fire(); // 2500ms of the NEW disconnect window
      }
      expect(reconnectCount, 0, reason: 'the earlier 1500ms must not carry over');
      timer!.fire();
      expect(reconnectCount, 1);
    });

    test('W2-e: start() on a running controller must NOT reset the grace counter', () {
      // Resetting it defeats the grace outright: the host calls
      // SecureMessenger.start() on every foreground resume, so a device returned
      // to more often than the grace window would never let the counter mature
      // and the forced reconnect would never fire. The suspension flag is
      // re-derived from isConnected() each tick, so clearing that is cosmetic —
      // the counter is the mechanism.
      final HeartbeatController c = build(isConnected: () => false);
      c.start();
      timer!.fire();
      timer!.fire();
      timer!.fire(); // 1500ms of grace accumulated
      c.start();
      expect(logs.any((String l) => l.contains('grace counter preserved')), isTrue);
      timer!.fire();
      timer!.fire();
      expect(reconnectCount, 0, reason: '2500ms is still short of the 3000ms grace');
      timer!.fire();
      expect(reconnectCount, 1, reason: 'the pre-start() 1500ms must still count');
    });

    test('W2-h: the grace-expiry force is gated on device connectivity', () {
      // Ungated, this fired a full WebSocket connect + HTTP catch-up every grace
      // window on a foreground device with no network — where previously there
      // was zero network activity (PRD-229 A1/A3).
      bool online = false;
      final HeartbeatController c = build(isConnected: () => false, isNetworkAvailable: () => online);
      c.start();
      for (int i = 0; i < 10; i++) {
        timer!.fire(); // 5000ms — well past the 3000ms grace
      }
      expect(reconnectCount, 0, reason: 'offline: no radio wakeup');
      expect(logs.any((String l) => l.contains('network unavailable — holding off')), isTrue);

      // The counter is held AT the threshold, so recovery costs one tick, not a
      // whole fresh window.
      online = true;
      timer!.fire();
      expect(reconnectCount, 1);
    });

    test('W2-f: the suspend log is warn-level so it is visible at the production level', () {
      final List<LogLevel> levels = <LogLevel>[];
      HeartbeatController(
        config: const HeartbeatConfig(enabled: true, interval: Duration(milliseconds: 1000)),
        sendHeartbeat: () async {},
        forceReconnect: () async {},
        isConnected: () => false,
        onLog: (LogLevel level, String message) {
          if (message.contains('suspending probes')) levels.add(level);
        },
        timerFactory: (Duration period, void Function() onTick) {
          timer = FakePeriodicTimer(onTick);
          return timer!;
        },
      ).start();
      timer!.fire();
      expect(levels, <LogLevel>[LogLevel.warn], reason: 'this line is the wedge signature; debug hid it in production');
    });

    // PRD-253 — the absolute floor. `reconnect()` reuses the same
    // dart_pusher_channels client, so it cannot clear a wedge inside the client
    // itself (one-way disposed latch, stale channel cache, a lifecycle stream
    // that never emits again). Only a rebuild can — the in-process equivalent of
    // the restart the bug report says is the only fix.

    test('F-a: absolute silence rebuilds the transport, not merely reconnects it', () {
      // 6000ms floor = 12 ticks. Grace is 3000ms = 6 ticks, so the cheaper
      // healer fires first and the floor still arrives.
      build(isConnected: () => true, absoluteSilence: const Duration(milliseconds: 6000)).start();
      for (int i = 0; i < 11; i++) {
        timer!.fire();
      }
      expect(rebuildCount, 0, reason: '5500ms is short of the 6000ms floor');
      timer!.fire();
      expect(rebuildCount, 1);
      expect(logs.any((String l) => l.contains('NO realtime frame')), isTrue);
    });

    test('F-b: the floor fires even while the transport claims disconnected', () {
      // This is the whole point: a wedge delivers no frames whatever the flags
      // say, and the disconnected branch used to return before any accounting.
      build(isConnected: () => false, absoluteSilence: const Duration(milliseconds: 6000)).start();
      for (int i = 0; i < 12; i++) {
        timer!.fire();
      }
      expect(rebuildCount, 1);
    });

    test('F-c: real inbound activity is the ONLY thing that resets the floor', () {
      final HeartbeatController c = build(isConnected: () => true, absoluteSilence: const Duration(milliseconds: 6000));
      c.start();
      for (int i = 0; i < 11; i++) {
        timer!.fire();
      }
      c.recordActivity(); // a frame arrived
      timer!.fire();
      expect(rebuildCount, 0, reason: 'activity resets the silence counter');
      for (int i = 0; i < 11; i++) {
        timer!.fire();
      }
      expect(rebuildCount, 0, reason: 'the counter restarted from zero');
      timer!.fire();
      expect(rebuildCount, 1);
    });

    test('F-d: a forced reconnect does NOT reset the floor', () {
      // If it did, the floor could never be reached: the 45s watchdog and the
      // 90s grace both fire well inside a 5-minute window, so any reset by them
      // would starve the floor exactly as start() starved the grace.
      build(isConnected: () => true, absoluteSilence: const Duration(milliseconds: 6000)).start();
      for (int i = 0; i < 12; i++) {
        timer!.fire();
      }
      expect(reconnectCount, greaterThan(0), reason: 'the cheaper watchdog fired along the way');
      expect(rebuildCount, 1, reason: 'and the floor still arrived on schedule');
    });

    test('F-e: the floor is gated on connectivity and holds at the threshold', () {
      bool online = false;
      build(isConnected: () => true, absoluteSilence: const Duration(milliseconds: 6000), isNetworkAvailable: () => online).start();
      for (int i = 0; i < 20; i++) {
        timer!.fire();
      }
      expect(rebuildCount, 0, reason: 'offline: rebuilding cannot help and costs a radio wakeup');
      online = true;
      timer!.fire();
      expect(rebuildCount, 1, reason: 'held at the threshold, so recovery costs one tick');
    });

    test('F-f: Duration.zero disables the floor', () {
      build(isConnected: () => true).start(); // absoluteSilence defaults to zero here
      for (int i = 0; i < 40; i++) {
        timer!.fire();
      }
      expect(rebuildCount, 0);
    });

    test('W2-g: disconnectedGrace is reconnectThreshold × multiplier', () {
      expect(const HeartbeatConfig(interval: Duration(seconds: 30)).disconnectedGrace, const Duration(seconds: 90));
      expect(
        const HeartbeatConfig(interval: Duration(seconds: 30), disconnectedGraceMultiplier: 1.0).disconnectedGrace,
        const Duration(seconds: 45),
      );
    });
  });
}
