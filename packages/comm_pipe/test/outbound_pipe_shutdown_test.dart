import 'dart:async';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:test/test.dart';

import 'fixtures/test_event_types.dart';
import 'helpers.dart';

/// AM-1724 — `OutboundPipe.shutdown()` used to be
/// `while (_sending) await Future.delayed(10ms);`: unbounded, un-cancellable,
/// and dependent on every present and future transport releasing the flag.
/// A stalled callback, a disposal race or a fake that never completes made
/// logout / account switch / teardown wait forever.
///
/// These tests pin the replacement contract: an explicit lifecycle, one
/// shared idempotent completion, a bounded grace period, and durability
/// semantics that never mark a detached send as delivered.
void main() {
  late InMemoryEventStore store;
  late MockOutboundTransport transport;
  late CodecRegistry codecs;
  late StatusTracker tracker;
  late OutboundPipe pipe;

  /// Short but non-zero: long enough that a "completes in time" case is not
  /// racy on a loaded CI runner, short enough that the timeout cases add
  /// well under a second to the suite.
  const Duration grace = Duration(milliseconds: 120);

  OutboundPipe buildPipe({Duration? shutdownGrace, Duration? batchInterval}) => OutboundPipe(
    store: store,
    transport: transport,
    codecs: codecs,
    statusTracker: tracker,
    clock: SystemClock(),
    registry: kTestEventTypeRegistry,
    batchInterval: batchInterval ?? const Duration(milliseconds: 9999),
    shutdownGrace: shutdownGrace ?? grace,
  );

  setUp(() {
    store = InMemoryEventStore();
    transport = MockOutboundTransport();
    codecs = CodecRegistry();
    tracker = StatusTracker();
    pipe = buildPipe();
  });

  tearDown(() {
    // Release any parked send so a timed-out test never strands a future.
    final Completer<void>? gate = transport.gate;
    if (gate != null && !gate.isCompleted) gate.complete();
    pipe.dispose();
  });

  Future<void> enqueueOne({String recipient = 'r1'}) async {
    await pipe.enqueue(type: TestEventTypes.directMessage, payload: <String, dynamic>{'text': 'hi'}, recipients: <String>[recipient]);
  }

  /// Starts a flush and returns once the transport has actually been entered,
  /// so the pipe is provably mid-send when shutdown is called.
  Future<void> beginParkedSend() async {
    transport.gate = Completer<void>();
    unawaited(pipe.flush());
    await transport.sendStarted.future;
  }

  group('lifecycle', () {
    test('a fresh pipe is running', () {
      expect(pipe.lifecycle, OutboundPipeLifecycle.running);
    });

    test('shutdown on an idle pipe reports idle and reaches the terminal state', () async {
      final OutboundShutdownOutcome outcome = await pipe.shutdown();

      expect(outcome, OutboundShutdownOutcome.idle);
      expect(pipe.lifecycle, OutboundPipeLifecycle.shutdown);
    });

    test('start() cannot re-arm a shut-down pipe', () async {
      // A tick interval far shorter than the wait below, so a re-armed
      // timer provably fires within the window (with a 9999ms interval this
      // test would pass even against a pipe that DID re-arm).
      pipe = buildPipe(batchInterval: const Duration(milliseconds: 5));
      await pipe.shutdown();
      await enqueueOne();

      pipe.start();
      // A re-armed timer would tick and flush; the pipe must stay inert.
      await Future<void>.delayed(const Duration(milliseconds: 60));

      expect(pipe.lifecycle, OutboundPipeLifecycle.shutdown);
      expect(transport.sentBatches, isEmpty);
    });
  });

  group('bounded drain', () {
    test('an in-flight send that finishes inside the grace period drains', () async {
      await enqueueOne();
      await beginParkedSend();

      final Future<OutboundShutdownOutcome> shutdown = pipe.shutdown();
      transport.gate!.complete();

      expect(await shutdown, OutboundShutdownOutcome.drained);
      expect(pipe.lifecycle, OutboundPipeLifecycle.shutdown);
    });

    test('an in-flight send that FAILS inside the grace period still drains', () async {
      await enqueueOne();
      transport.throwOnSend = true;
      await beginParkedSend();

      final Future<OutboundShutdownOutcome> shutdown = pipe.shutdown();
      transport.gate!.complete();

      // A throwing transport is handled as a whole-batch failure, so the
      // flush still reaches its `finally` and releases the completion
      // signal — shutdown must not be pushed onto the timeout path by it.
      expect(await shutdown, OutboundShutdownOutcome.drained);
    });

    test('a transport that never completes is bounded by the grace period', () async {
      await enqueueOne();
      await beginParkedSend();

      final Stopwatch elapsed = Stopwatch()..start();
      final OutboundShutdownOutcome outcome = await pipe.shutdown();
      elapsed.stop();

      expect(outcome, OutboundShutdownOutcome.timedOut);
      expect(pipe.lifecycle, OutboundPipeLifecycle.shutdown);
      // The pre-fix busy-poll never returned here at all. Generous ceiling
      // so a loaded runner cannot flake, but far below "forever".
      expect(elapsed.elapsed, lessThan(const Duration(seconds: 5)));
      expect(elapsed.elapsed, greaterThanOrEqualTo(grace - const Duration(milliseconds: 20)));
    });

    test('an explicit grace argument overrides the constructor default', () async {
      pipe = buildPipe(shutdownGrace: const Duration(seconds: 30));
      await enqueueOne();
      await beginParkedSend();

      final Stopwatch elapsed = Stopwatch()..start();
      final OutboundShutdownOutcome outcome = await pipe.shutdown(grace: const Duration(milliseconds: 60));
      elapsed.stop();

      expect(outcome, OutboundShutdownOutcome.timedOut);
      expect(elapsed.elapsed, lessThan(const Duration(seconds: 5)));
    });
  });

  group('no new work once draining', () {
    test('flush() started after shutdown never reaches the transport', () async {
      await enqueueOne();
      await pipe.shutdown();

      await pipe.flush();

      expect(transport.sentBatches, isEmpty);
    });

    test('the periodic tick cannot send after shutdown', () async {
      pipe = buildPipe(batchInterval: const Duration(milliseconds: 5));
      pipe.start();
      await enqueueOne();
      await pipe.shutdown();
      transport.sentBatches.clear();

      // Several tick intervals: a surviving timer would flush within these.
      await Future<void>.delayed(const Duration(milliseconds: 60));

      expect(transport.sentBatches, isEmpty);
    });

    test('enqueue during draining persists but is never sent by this pipe', () async {
      await enqueueOne();
      await beginParkedSend();
      final Future<OutboundShutdownOutcome> shutdown = pipe.shutdown();

      await enqueueOne(recipient: 'late-recipient');
      await shutdown;
      await Future<void>.delayed(const Duration(milliseconds: 20));

      // Durability: the row survives for the next session to deliver…
      expect(store.outbound.where((OutboundEntry e) => e.recipientAddr == 'late-recipient'), hasLength(1));
      // …but this pipe never put it on the wire.
      final bool sentLate = transport.sentBatches.any(
        (List<OutboundEnvelope> batch) => batch.any((OutboundEnvelope e) => e.recipientAddr == 'late-recipient'),
      );
      expect(sentLate, isFalse);
    });
  });

  group('idempotence and concurrency', () {
    test('two simultaneous shutdown callers share one completion and outcome', () async {
      await enqueueOne();
      await beginParkedSend();

      final Future<OutboundShutdownOutcome> a = pipe.shutdown();
      final Future<OutboundShutdownOutcome> b = pipe.shutdown();
      transport.gate!.complete();

      final List<OutboundShutdownOutcome> outcomes = await Future.wait(<Future<OutboundShutdownOutcome>>[a, b]);
      expect(outcomes.first, outcomes.last);
      expect(outcomes.first, OutboundShutdownOutcome.drained);
    });

    test('repeated shutdown after completion returns the same outcome without re-draining', () async {
      final OutboundShutdownOutcome first = await pipe.shutdown();
      final OutboundShutdownOutcome second = await pipe.shutdown();
      final OutboundShutdownOutcome third = await pipe.shutdown(grace: const Duration(seconds: 30));

      expect(first, OutboundShutdownOutcome.idle);
      expect(second, first);
      expect(third, first);
    });
  });

  group('a hostile log sink cannot break the bound', () {
    // AM-1724 review follow-up. `onLog` is a HOST-INJECTED sink — host code
    // running inside the pipe's control flow. Before this was guarded, a
    // sink that threw on the shutdown timeout path aborted the drain before
    // it completed the shared completer, so `shutdown()` never returned:
    // exactly the hang this ticket removes, reintroduced through the logger.
    OutboundPipe buildWithThrowingLog() => OutboundPipe(
      store: store,
      transport: transport,
      codecs: codecs,
      statusTracker: tracker,
      clock: SystemClock(),
      registry: kTestEventTypeRegistry,
      batchInterval: const Duration(milliseconds: 9999),
      shutdownGrace: grace,
      onLog: (LogLevel _, String _) => throw StateError('log sink exploded'),
    );

    test('shutdown still completes when the log sink throws on the timeout path', () async {
      pipe = buildWithThrowingLog();
      await enqueueOne();
      await beginParkedSend();

      final Stopwatch elapsed = Stopwatch()..start();
      final OutboundShutdownOutcome outcome = await pipe.shutdown();
      elapsed.stop();

      expect(outcome, OutboundShutdownOutcome.timedOut);
      expect(pipe.lifecycle, OutboundPipeLifecycle.shutdown);
      expect(elapsed.elapsed, lessThan(const Duration(seconds: 5)));
    });

    test('idle shutdown still completes when the log sink throws', () async {
      pipe = buildWithThrowingLog();

      expect(await pipe.shutdown(), OutboundShutdownOutcome.idle);
      expect(pipe.lifecycle, OutboundPipeLifecycle.shutdown);
    });
  });

  group('durability of a detached send', () {
    test('a batch completing AFTER shutdown timed out is not marked sent', () async {
      await enqueueOne();
      await beginParkedSend();

      expect(await pipe.shutdown(), OutboundShutdownOutcome.timedOut);

      // The transport now answers successfully — too late. Applying it would
      // mark rows sent on a store the host is closing.
      transport.gate!.complete();
      await Future<void>.delayed(const Duration(milliseconds: 40));

      expect(store.outbound, hasLength(1));
      expect(
        store.outbound.single.status,
        isNot(EventStatus.sent),
        reason: 'a send detached at the shutdown boundary must not be recorded as delivered',
      );
    });

    test('queued rows are never deleted by shutdown', () async {
      await enqueueOne(recipient: 'r1');
      await enqueueOne(recipient: 'r2');

      await pipe.shutdown();

      expect(store.outbound, hasLength(2));
      expect(store.outbound.every((OutboundEntry e) => e.status == EventStatus.queued), isTrue);
    });

    test('an old pipe completing late cannot touch the new account pipe', () async {
      // Old account: park a send, then tear the pipe down past its grace.
      await enqueueOne();
      await beginParkedSend();
      expect(await pipe.shutdown(), OutboundShutdownOutcome.timedOut);
      final OutboundPipe oldPipe = pipe;

      // New account: a fresh store/transport/pipe, as after a re-login.
      final InMemoryEventStore newStore = InMemoryEventStore();
      final MockOutboundTransport newTransport = MockOutboundTransport();
      final OutboundPipe newPipe = OutboundPipe(
        store: newStore,
        transport: newTransport,
        codecs: codecs,
        statusTracker: StatusTracker(),
        clock: SystemClock(),
        registry: kTestEventTypeRegistry,
        batchInterval: const Duration(milliseconds: 9999),
      );
      addTearDown(newPipe.dispose);

      // The old transport finally answers.
      transport.gate!.complete();
      await Future<void>.delayed(const Duration(milliseconds: 40));

      expect(newStore.outbound, isEmpty, reason: 'the old pipe must not write into the new account store');
      expect(newTransport.sentBatches, isEmpty);
      expect(newPipe.lifecycle, OutboundPipeLifecycle.running);
      expect(oldPipe.lifecycle, OutboundPipeLifecycle.shutdown);
    });
  });
}
