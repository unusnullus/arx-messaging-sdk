// AM-3011 — the SUBMITTED outbound TTL sweep.
//
// `cp_outbound_events` used to keep every `needsAck` row in the `sent` state
// forever: `dequeueReady` never re-selects a submitted row, the pipe only
// deleted on `onDelivered` or an exhausted failure budget, and there was no TTL
// anywhere. One reporter measured 50,312 rows / 53 MB of ciphertext belonging
// to messages the user had long since deleted.
//
// The load-bearing case here is "sweeps on an idle device": the sweep hangs
// ABOVE `OutboundPipe._onBatchTick`'s `if (!_maybeHasWork) return;` gate,
// because `hasPendingOutbound()` counts PENDING rows only (AM-2559, by
// design). A sweep inside the tick body would never run on exactly the idle
// devices carrying the worst backlog — so a test that only exercises the busy
// path passes with the bug fully present.
import 'dart:async';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:test/test.dart';

import 'fixtures/test_event_types.dart';
import 'helpers.dart';

void main() {
  group('OutboundPipe SUBMITTED TTL sweep (AM-3011)', () {
    late InMemoryEventStore store;
    late MockOutboundTransport transport;
    late _MutableClock clock;
    OutboundPipe? pipe;

    /// Far enough past the 7-day retention that a row stamped here is doomed,
    /// while leaving room to walk the clock forward in a test.
    const int kNowMs = 1700000000000;

    setUp(() {
      clock = _MutableClock(DateTime.fromMillisecondsSinceEpoch(kNowMs, isUtc: true));
      store = InMemoryEventStore(clock: clock);
      transport = MockOutboundTransport();
      // The startup grace is process-wide by design, so it must be rewound
      // between cases or one test's elapsed time leaks into the next.
      OutboundPipe.debugResetSubmittedSweepGrace();
    });

    tearDown(OutboundPipe.debugResetSubmittedSweepGrace);

    tearDown(() => pipe?.dispose());

    OutboundPipe buildPipe({
      Duration batchInterval = const Duration(milliseconds: 5),
      Duration submittedRetention = const Duration(days: 7),
      Duration submittedSweepInterval = Duration.zero,
      int submittedSweepBatch = 500,
      // Zero by default here so each case exercises the sweep, NOT the grace.
      // The grace has its own cases below, and the shipped value of every one
      // of these knobs is pinned by 'the shipped defaults' group.
      Duration submittedSweepStartupGrace = Duration.zero,
    }) {
      final OutboundPipe built = OutboundPipe(
        store: store,
        transport: transport,
        codecs: CodecRegistry(),
        statusTracker: StatusTracker(),
        clock: clock,
        registry: kTestEventTypeRegistry,
        batchInterval: batchInterval,
        submittedRetention: submittedRetention,
        submittedSweepInterval: submittedSweepInterval,
        submittedSweepBatch: submittedSweepBatch,
        submittedSweepStartupGrace: submittedSweepStartupGrace,
      );
      pipe = built;
      return built;
    }

    /// Writes a SUBMITTED row straight into the store, bypassing
    /// [OutboundPipe.enqueue] — an enqueue would re-arm the pipe's work flag
    /// and hide the very gate these cases are about.
    Future<void> seedSubmitted(String eventId, {required int sentAtMs}) async {
      await store.enqueue(
        OutboundEntry(
          groupId: '',
          eventId: eventId,
          type: TestEventTypes.directMessage,
          recipientAddr: 'peer-1',
          encodedPayload: 'ciphertext',
          createdAt: sentAtMs,
        ),
      );
      await store.updateOutboundStatus(eventId, EventStatus.sent, sentAt: sentAtMs, sendAttempts: 1);
    }

    /// Polls [condition] across real timer ticks instead of sleeping a fixed
    /// amount, so a slow machine does not turn into a flaky failure.
    Future<void> waitUntil(String what, bool Function() condition, {Duration timeout = const Duration(seconds: 5)}) async {
      final Stopwatch elapsed = Stopwatch()..start();
      while (!condition()) {
        if (elapsed.elapsed > timeout) fail('timed out after $timeout waiting for: $what');
        await Future<void>.delayed(const Duration(milliseconds: 2));
      }
    }

    /// Runs ticks until the pipe has quiesced: `hasPendingOutbound()` is false
    /// and the work gate has closed, which is the state an idle device sits in.
    Future<int> quiesce(OutboundPipe built) async {
      built.start();
      await waitUntil('the first sweep to run', () => store.deleteSubmittedBeforeCallCount > 0);
      // Let at least one further tick pass the closed gate.
      final int seen = store.deleteSubmittedBeforeCallCount;
      await waitUntil('a tick past the closed gate', () => store.deleteSubmittedBeforeCallCount > seen);
      expect(await store.hasPendingOutbound(), isFalse, reason: 'the pipe must be idle for these cases to mean anything');
      return store.deleteSubmittedBeforeCallCount;
    }

    test('sweeps an aged row on an idle device, where hasPendingOutbound() is false', () async {
      final OutboundPipe built = buildPipe();
      // Quiesce FIRST, with an empty queue, so the gate is shut before the row
      // appears. Pre-fix the sweep lived below the gate and never ran again.
      final int sweepsBeforeSeeding = await quiesce(built);

      await seedSubmitted('stale', sentAtMs: kNowMs - const Duration(days: 30).inMilliseconds);
      expect(await store.hasPendingOutbound(), isFalse, reason: 'a SUBMITTED row never re-opens the work gate');

      await waitUntil('the aged row to be swept', () => store.outbound.isEmpty);
      expect(store.deleteSubmittedBeforeCallCount, greaterThan(sweepsBeforeSeeding));
    });

    test('a row younger than the TTL survives the sweep', () async {
      final OutboundPipe built = buildPipe();
      await seedSubmitted('fresh', sentAtMs: kNowMs - const Duration(days: 6).inMilliseconds);
      final int sweeps = await quiesce(built);

      // Several more sweeps, all of which must leave the row alone.
      await waitUntil('three more sweeps', () => store.deleteSubmittedBeforeCallCount >= sweeps + 3);
      expect(store.outbound.map((OutboundEntry e) => e.eventId), <String>['fresh']);

      // It goes once it crosses the TTL — proving the survival above is the
      // cutoff doing its job, not the sweep being inert.
      clock.advance(const Duration(days: 2));
      await waitUntil('the now-aged row to be swept', () => store.outbound.isEmpty);
    });

    test('the cutoff is the retention window, measured from the store clock', () async {
      final OutboundPipe built = buildPipe();
      await quiesce(built);
      await waitUntil('a sweep with a cutoff', () => store.lastDeleteSubmittedBeforeCutoff != null);
      expect(store.lastDeleteSubmittedBeforeCutoff, kNowMs - const Duration(days: 7).inMilliseconds);
    });

    test('is throttled: many ticks, one sweep per interval', () async {
      final OutboundPipe built = buildPipe(submittedSweepInterval: const Duration(hours: 1));
      built.start();
      await waitUntil('the first sweep', () => store.deleteSubmittedBeforeCallCount > 0);

      // ~20 ticks at 5 ms; the clock never moves, so the throttle holds.
      await Future<void>.delayed(const Duration(milliseconds: 100));
      expect(store.deleteSubmittedBeforeCallCount, 1);

      clock.advance(const Duration(hours: 1));
      await waitUntil('the next interval to sweep again', () => store.deleteSubmittedBeforeCallCount > 1);
    });

    test('a full pass releases the throttle, so a backlog drains over the following ticks', () async {
      for (int i = 0; i < 5; i++) {
        await seedSubmitted('stale-$i', sentAtMs: kNowMs - const Duration(days: 30).inMilliseconds - i);
      }
      // Hourly throttle plus a frozen clock: only the "the pass filled its
      // budget, so release the throttle" path can finish this backlog.
      final OutboundPipe built = buildPipe(submittedSweepInterval: const Duration(hours: 1), submittedSweepBatch: 2);
      built.start();

      await waitUntil('the whole backlog to drain', () => store.outbound.isEmpty);
    });

    // Measured on the reporter's 50k-row profile: with `wal_autocheckpoint = 0`
    // — which `quiesceForSuspend` sets and only a conditional, catch-swallowed
    // path restores — a full drain grew the WAL to ~64 MB. On a disk-space
    // change that is self-defeating, so each continuing pass folds its own WAL
    // back first. PASSIVE, never truncating: it must not wait on a reader.
    test('folds the WAL back between passes while a backlog drains', () async {
      for (int i = 0; i < 5; i++) {
        await seedSubmitted('stale-$i', sentAtMs: kNowMs - const Duration(days: 30).inMilliseconds - i);
      }
      final OutboundPipe built = buildPipe(submittedSweepBatch: 2);
      built.start();

      await waitUntil('the whole backlog to drain', () => store.outbound.isEmpty);
      // Two budget-filling passes (2 + 2), each followed by a checkpoint; the
      // final short pass (1) ends the drain and does not checkpoint.
      expect(store.checkpointCallCount, 2);
      expect(store.lastCheckpointTruncate, isFalse, reason: 'a truncating pass can block on a live reader');

      // Later sweeps find nothing and must not checkpoint at all.
      final int sweeps = store.deleteSubmittedBeforeCallCount;
      await waitUntil('three more sweeps', () => store.deleteSubmittedBeforeCallCount >= sweeps + 3);
      expect(store.checkpointCallCount, 2);
    });

    test('never reclaims after a drain — the host owns that, and SQLite would not shrink the file anyway', () async {
      await seedSubmitted('stale', sentAtMs: kNowMs - const Duration(days: 30).inMilliseconds);
      final OutboundPipe built = buildPipe();
      built.start();

      await waitUntil('the row to be swept', () => store.outbound.isEmpty);
      final int sweeps = store.deleteSubmittedBeforeCallCount;
      await waitUntil('three more sweeps', () => store.deleteSubmittedBeforeCallCount >= sweeps + 3);
      expect(store.checkpointCallCount, 0, reason: 'a single short pass is not a drain');
    });

    group('startup grace', () {
      test('no sweep runs inside the grace window', () async {
        await seedSubmitted('stale', sentAtMs: kNowMs - const Duration(days: 30).inMilliseconds);
        final OutboundPipe built = buildPipe(submittedSweepStartupGrace: const Duration(minutes: 1));
        built.start();

        // ~20 ticks inside the window. The device clock may be days fast and
        // the network offset is still 0 here — nothing may be deleted yet.
        await Future<void>.delayed(const Duration(milliseconds: 100));
        expect(store.deleteSubmittedBeforeCallCount, 0);
        expect(store.outbound, hasLength(1));

        // Past the window it sweeps, so the hold-off above is the grace and not
        // a sweep that was broken outright.
        OutboundPipe.debugResetSubmittedSweepGrace(elapsed: const Duration(minutes: 2));
        await waitUntil('the sweep once the grace expires', () => store.outbound.isEmpty);
      });

      test('is measured on the process clock, not the device wall clock', () async {
        await seedSubmitted('stale', sentAtMs: kNowMs - const Duration(days: 30).inMilliseconds);
        final OutboundPipe built = buildPipe(submittedSweepStartupGrace: const Duration(minutes: 1));
        built.start();

        // Let several ticks run FIRST, so any wall-clock origin is already
        // stamped. Advancing before the first tick would let a wall-clock
        // implementation stamp the jumped value and look correct — the
        // assertion would then pass either way.
        await Future<void>.delayed(const Duration(milliseconds: 40));
        expect(store.deleteSubmittedBeforeCallCount, 0, reason: 'precondition: still inside the grace');

        // The grace exists BECAUSE the wall clock may be wrong, so a jump in it
        // — a user correcting the date, an NTP step — must not satisfy it.
        clock.advance(const Duration(hours: 5));
        await Future<void>.delayed(const Duration(milliseconds: 60));
        expect(store.deleteSubmittedBeforeCallCount, 0);
        expect(store.outbound, hasLength(1));
      });

      // `start()` is also the RECONNECT path, and `quiesceForSuspend`
      // disconnects — so re-arming the grace there meant every
      // background→foreground cycle restarted the minute, and a user whose
      // foreground sessions are all shorter than it never swept at all. That
      // is close to the population this ticket targets.
      test('a reconnect does not re-arm it', () async {
        await seedSubmitted('stale', sentAtMs: kNowMs - const Duration(days: 30).inMilliseconds);
        OutboundPipe.debugResetSubmittedSweepGrace(elapsed: const Duration(minutes: 2));
        final OutboundPipe built = buildPipe(submittedSweepStartupGrace: const Duration(minutes: 1));

        built.start();
        built.stop();
        built.start(); // the reconnect

        await waitUntil('the sweep to run despite the reconnect', () => store.outbound.isEmpty);
      });

      test('a new pipe on the same process does not re-arm it (account switch)', () async {
        OutboundPipe.debugResetSubmittedSweepGrace(elapsed: const Duration(minutes: 2));
        final OutboundPipe first = buildPipe(submittedSweepStartupGrace: const Duration(minutes: 1));
        first.start();
        await first.shutdown(grace: Duration.zero);

        // An account switch builds a fresh pipe. The grace already elapsed for
        // this process and must not start over.
        await seedSubmitted('stale', sentAtMs: kNowMs - const Duration(days: 30).inMilliseconds);
        final OutboundPipe second = buildPipe(submittedSweepStartupGrace: const Duration(minutes: 1));
        second.start();

        await waitUntil('the new pipe to sweep without a fresh grace', () => store.outbound.isEmpty);
      });
    });

    // The guard was first placed AFTER the delete, so it protected the
    // checkpoint and let the WRITE through — the write being the hazard
    // AM-1724 exists for. Here the sweep is parked on its CLOCK read, which is
    // the suspension point before the delete.
    test('a sweep that reaches its delete after shutdown does not write to the closing store', () async {
      await seedSubmitted('stale', sentAtMs: kNowMs - const Duration(days: 30).inMilliseconds);
      final _GatedClock gatedClock = _GatedClock(DateTime.fromMillisecondsSinceEpoch(kNowMs, isUtc: true));
      final OutboundPipe built = OutboundPipe(
        store: store,
        transport: transport,
        codecs: CodecRegistry(),
        statusTracker: StatusTracker(),
        clock: gatedClock,
        registry: kTestEventTypeRegistry,
        batchInterval: const Duration(milliseconds: 5),
        submittedSweepInterval: Duration.zero,
        submittedSweepStartupGrace: Duration.zero,
      );
      pipe = built;
      built.start();

      await waitUntil('the sweep itself to park on its clock read', () => gatedClock.sweepParked);
      // The same first tick also runs the startup flush (the work gate starts
      // open). Shut down only once it is over, so `idle` means what this case
      // is about: no send in flight, only the parked sweep. Racing it made the
      // outcome `drained` whenever that empty flush was still building.
      await waitUntil('the startup flush to finish', () => store.hasPendingOutboundCallCount > 0);
      expect(await built.shutdown(grace: Duration.zero), OutboundShutdownOutcome.idle);

      gatedClock.release.complete(DateTime.fromMillisecondsSinceEpoch(kNowMs, isUtc: true));
      await Future<void>.delayed(const Duration(milliseconds: 50));

      expect(store.deleteSubmittedBeforeCallCount, 0, reason: 'no DELETE against a store the host is closing');
      expect(store.outbound, hasLength(1), reason: 'the row must survive a sweep that lost its race with shutdown');
    });

    // `draining` is the third lifecycle state: shutdown requested, not yet
    // returned, no new work allowed. Guarding only on `== shutdown` left the
    // whole drain window open — the entry check 25 lines above has always used
    // `!= running`, and these have to agree.
    test('no delete during the draining window, not just after shutdown returns', () async {
      await seedSubmitted('stale', sentAtMs: kNowMs - const Duration(days: 30).inMilliseconds);
      final _GatedClock gatedClock = _GatedClock(DateTime.fromMillisecondsSinceEpoch(kNowMs, isUtc: true));
      transport.gate = Completer<void>();

      final OutboundPipe built = OutboundPipe(
        store: store,
        transport: transport,
        codecs: CodecRegistry(),
        statusTracker: StatusTracker(),
        clock: gatedClock,
        registry: kTestEventTypeRegistry,
        batchInterval: const Duration(milliseconds: 5),
        submittedSweepInterval: Duration.zero,
        submittedSweepStartupGrace: Duration.zero,
      );
      pipe = built;
      // A queued row gives shutdown an in-flight send to wait on, which is what
      // holds the pipe in `draining` instead of racing straight to `shutdown`.
      await built.enqueue(type: TestEventTypes.directMessage, payload: <String, dynamic>{'text': 'hi'}, recipients: <String>['r1']);
      built.start();

      await transport.sendStarted.future;
      await waitUntil('the sweep itself to park on its clock read', () => gatedClock.sweepParked);

      // NOT awaited: shutdown parks on the gated send, so the pipe sits in
      // `draining` for the whole of the next few lines.
      final Future<OutboundShutdownOutcome> shutdown = built.shutdown(grace: const Duration(seconds: 5));
      await Future<void>.delayed(const Duration(milliseconds: 10));
      expect(built.lifecycle, OutboundPipeLifecycle.draining, reason: 'precondition: the window under test');

      gatedClock.release.complete(DateTime.fromMillisecondsSinceEpoch(kNowMs, isUtc: true));
      await Future<void>.delayed(const Duration(milliseconds: 30));
      expect(store.deleteSubmittedBeforeCallCount, 0, reason: 'a draining pipe must not write to the store either');

      transport.gate!.complete();
      await shutdown;
    });

    test('a sweep finishing after shutdown does not touch the store again', () async {
      // The delete is GATED so shutdown lands while the sweep is parked on its
      // await — the only window where the re-check matters. Shutting down after
      // the pass already finished proves nothing: the entry guard stops the
      // next pass either way, and the assertion would pass with no re-check.
      final _GatedSweepStore gated = _GatedSweepStore(clock);
      store = gated;
      final OutboundPipe built = OutboundPipe(
        store: gated,
        transport: transport,
        codecs: CodecRegistry(),
        statusTracker: StatusTracker(),
        clock: clock,
        registry: kTestEventTypeRegistry,
        batchInterval: const Duration(milliseconds: 5),
        submittedSweepInterval: Duration.zero,
        submittedSweepStartupGrace: Duration.zero,
        submittedSweepBatch: 2,
      );
      pipe = built;
      built.start();

      // The sweep is now inside deleteSubmittedBefore, holding nothing.
      await waitUntil('the sweep to park inside the delete', () => gated.entered);
      // shutdown() only waits on the in-flight SEND, so it returns at once.
      expect(await built.shutdown(grace: Duration.zero), OutboundShutdownOutcome.idle);
      expect(built.lifecycle, OutboundPipeLifecycle.shutdown);

      // Let the parked sweep resume. It reports a full budget, which on a live
      // pipe would be followed by a checkpoint — here it must not be.
      gated.release.complete(2);
      await Future<void>.delayed(const Duration(milliseconds: 50));
      expect(gated.checkpointCallCount, 0, reason: 'no checkpoint against a store the host is closing');
    });

    // Every case above injects its own values through `buildPipe`, so all
    // three production constants could be replaced with absurd ones — 100
    // years, 365 days, 1 — and the whole file would stay green. `hours: 7`
    // where `days: 7` was meant would ship. These assert what actually ships.
    group('the shipped defaults', () {
      test('are the values AM-3011 specified', () {
        expect(OutboundPipe.kDefaultSubmittedRetention, const Duration(days: 7));
        expect(OutboundPipe.kDefaultSubmittedSweepInterval, const Duration(hours: 1));
        expect(OutboundPipe.kDefaultSubmittedSweepBatch, 500);
        expect(OutboundPipe.kDefaultSubmittedSweepStartupGrace, const Duration(minutes: 1));
      });

      test('a pipe built with no sweep arguments uses them', () async {
        // Proves the constants are actually wired to the parameters and not
        // merely declared: a default swapped for a literal shows up here.
        await seedSubmitted('six-days', sentAtMs: kNowMs - const Duration(days: 6).inMilliseconds);
        await seedSubmitted('eight-days', sentAtMs: kNowMs - const Duration(days: 8).inMilliseconds);
        final OutboundPipe built = OutboundPipe(
          store: store,
          transport: transport,
          codecs: CodecRegistry(),
          statusTracker: StatusTracker(),
          clock: clock,
          registry: kTestEventTypeRegistry,
          batchInterval: const Duration(milliseconds: 5),
        );
        pipe = built;
        built.start();

        // Default grace: nothing happens for the first minute of process life.
        await Future<void>.delayed(const Duration(milliseconds: 60));
        expect(store.deleteSubmittedBeforeCallCount, 0, reason: 'the default startup grace must hold');

        OutboundPipe.debugResetSubmittedSweepGrace(elapsed: const Duration(minutes: 2));
        await waitUntil('the first sweep past the grace', () => store.deleteSubmittedBeforeCallCount > 0);
        // Default retention: 7 days, so the 8-day row goes and the 6-day stays.
        await waitUntil('the aged row to be swept', () => store.outbound.length == 1);
        expect(store.outbound.single.eventId, 'six-days');
        expect(store.lastDeleteSubmittedBeforeCutoff, clock.nowMs - const Duration(days: 7).inMilliseconds);

        // Default interval: hourly, so no second sweep without the clock moving.
        final int sweeps = store.deleteSubmittedBeforeCallCount;
        await Future<void>.delayed(const Duration(milliseconds: 60));
        expect(store.deleteSubmittedBeforeCallCount, sweeps, reason: 'the default hourly throttle must hold');
      });

      test('CommPipeConfig defaults to the shipped retention and can disable the sweep', () {
        expect(const CommPipeConfig().submittedRetention, OutboundPipe.kDefaultSubmittedRetention);
        // The rollback knob: a host turns the sweep off from a remote flag
        // rather than waiting for a store release.
        expect(const CommPipeConfig(submittedRetention: Duration.zero).submittedRetention, Duration.zero);
      });
    });

    test('a non-positive retention disables the sweep outright', () async {
      final OutboundPipe built = buildPipe(submittedRetention: Duration.zero);
      await seedSubmitted('stale', sentAtMs: kNowMs - const Duration(days: 365).inMilliseconds);
      built.start();

      await Future<void>.delayed(const Duration(milliseconds: 100));
      expect(store.deleteSubmittedBeforeCallCount, 0);
      expect(store.outbound, hasLength(1));
    });

    test('a store that throws is logged and retried, never crashing the tick', () async {
      final _ThrowingSweepStore throwing = _ThrowingSweepStore(clock);
      store = throwing;
      final List<String> warnings = <String>[];
      final OutboundPipe built = OutboundPipe(
        store: throwing,
        transport: transport,
        codecs: CodecRegistry(),
        statusTracker: StatusTracker(),
        clock: clock,
        registry: kTestEventTypeRegistry,
        batchInterval: const Duration(milliseconds: 5),
        submittedSweepInterval: Duration.zero,
        submittedSweepStartupGrace: Duration.zero,
        onLog: (LogLevel level, String message) {
          if (level == LogLevel.warn) warnings.add(message);
        },
      );
      pipe = built;
      built.start();

      await waitUntil('two failed sweeps', () => throwing.deleteSubmittedBeforeCallCount >= 2);
      expect(warnings.where((String w) => w.contains('sweep failed')), isNotEmpty);
      // The send path is untouched by the failing sweep.
      await built.enqueue(type: TestEventTypes.directMessage, payload: <String, dynamic>{'text': 'hi'}, recipients: <String>['r1']);
      await waitUntil('the batch to go out despite the sweep failing', () => transport.sentBatches.isNotEmpty);
    });
  });
}

final class _MutableClock implements Clock {
  _MutableClock(this._now);

  DateTime _now;

  int get nowMs => _now.millisecondsSinceEpoch;

  void advance(Duration by) => _now = _now.add(by);

  @override
  Future<DateTime> now() async => _now;
}

/// A clock that parks every [now] until a test releases it.
///
/// The sweep's own `_clock.now()` is its first await and sits BEFORE the
/// delete, so parking there puts shutdown exactly where it has to land to
/// prove the guard is on the write and not only on the checkpoint.
final class _GatedClock implements Clock {
  _GatedClock(this._now);

  final DateTime _now;
  final Completer<DateTime> release = Completer<DateTime>();

  /// True only once THE SWEEP's own read has parked.
  ///
  /// Deliberately not "some reader parked". A bare flag set by any caller
  /// makes this test vacuous the moment another `_clock.now()` appears
  /// anywhere on the tick path — the test would shut down before the sweep
  /// even started and then assert "no delete", which holds for the wrong
  /// reason and never goes red. (Concretely: on an earlier revision the first
  /// clock read was `start()`'s epoch stamp, and a probe waiting on "first
  /// park" read a false clean result for exactly this reason.)
  bool sweepParked = false;

  @override
  Future<DateTime> now() {
    // Only the sweep is held. Every other reader is answered immediately, so
    // the tick is never frozen for an unrelated reason.
    if (!StackTrace.current.toString().contains('_maybeSweepSubmitted')) {
      return Future<DateTime>.value(_now);
    }
    sweepParked = true;
    if (release.isCompleted) return Future<DateTime>.value(_now);
    return release.future;
  }
}

/// A store whose sweep parks until a test releases it, so shutdown can land
/// while the sweep sits on its await.
final class _GatedSweepStore extends InMemoryEventStore {
  _GatedSweepStore(Clock clock) : super(clock: clock);

  final Completer<int> release = Completer<int>();
  bool entered = false;

  @override
  Future<int> deleteSubmittedBefore(int cutoffMs, {int limit = 500}) {
    deleteSubmittedBeforeCallCount++;
    entered = true;
    return release.future;
  }
}

/// A store whose sweep always throws, to pin that the tick survives it.
final class _ThrowingSweepStore extends InMemoryEventStore {
  _ThrowingSweepStore(Clock clock) : super(clock: clock);

  @override
  Future<int> deleteSubmittedBefore(int cutoffMs, {int limit = 500}) async {
    deleteSubmittedBeforeCallCount++;
    throw StateError('store is unavailable');
  }
}
