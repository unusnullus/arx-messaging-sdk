import 'dart:async';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:test/test.dart';

import 'fixtures/test_event_types.dart';
import 'helpers.dart';

/// AM-1724 — `InboundPipe.shutdown()` carried the same unbounded
/// `while (_processing) await Future.delayed(10ms);` busy-poll as the
/// outbound side, and it mattered more: `CommPipe.shutdown()` awaits
/// inbound FIRST, so a `processQueue` pass that never returned blocked
/// logout / account switch forever without outbound teardown ever being
/// reached.
///
/// A timeout here is explicitly not an error: the row stays `processing`
/// and `requeueInFlight` re-delivers it on the next start, so bounding the
/// wait costs nothing in delivery semantics.
void main() {
  late _GatedInboundStore store;
  late MockInboundTransport transport;
  late InboundPipe pipe;

  setUp(() {
    store = _GatedInboundStore();
    transport = MockInboundTransport();
    final CodecRegistry codecs = CodecRegistry();
    pipe = InboundPipe(
      transport: transport,
      store: store,
      codecs: codecs,
      dispatcher: Dispatcher(),
      ackOutbound: OutboundPipe(
        store: store,
        transport: MockOutboundTransport(),
        codecs: codecs,
        statusTracker: StatusTracker(),
        clock: SystemClock(),
        registry: kTestEventTypeRegistry,
      ),
      clock: SystemClock(),
      registry: kTestEventTypeRegistry,
    );
  });

  tearDown(() {
    if (!store.gate.isCompleted) store.gate.complete();
    pipe.dispose();
    transport.dispose();
  });

  test('shutdown returns true immediately when no pass is running', () async {
    final Stopwatch elapsed = Stopwatch()..start();
    final bool drained = await pipe.shutdown(grace: const Duration(seconds: 30));
    elapsed.stop();

    expect(drained, isTrue);
    expect(elapsed.elapsed, lessThan(const Duration(seconds: 1)), reason: 'an idle pipe must not wait out the grace period');
  });

  test('a processQueue pass that never completes is bounded by the grace period', () async {
    await pipe.start(processInterval: const Duration(hours: 1));
    transport.emit(const RawInboundEvent(id: 'e1', name: 'direct_message', data: '{"text":"hello"}', senderAddr: 's1', timestamp: 1000));
    await Future<void>.delayed(const Duration(milliseconds: 50));

    // Park the pass inside the store, then prove shutdown still returns.
    store.gateEnabled = true;
    unawaited(pipe.processQueue());
    await store.gateEntered.future;

    final Stopwatch elapsed = Stopwatch()..start();
    final bool drained = await pipe.shutdown(grace: const Duration(milliseconds: 120));
    elapsed.stop();

    // Pre-fix this call never returned at all.
    expect(drained, isFalse, reason: 'a detached pass must be reported, not hidden');
    expect(elapsed.elapsed, lessThan(const Duration(seconds: 5)));
  });

  test('a pass finishing inside the grace period reports a clean drain', () async {
    await pipe.start(processInterval: const Duration(hours: 1));
    transport.emit(const RawInboundEvent(id: 'e2', name: 'direct_message', data: '{"text":"hello"}', senderAddr: 's1', timestamp: 1000));
    await Future<void>.delayed(const Duration(milliseconds: 50));

    store.gateEnabled = true;
    unawaited(pipe.processQueue());
    await store.gateEntered.future;

    final Future<bool> shutdown = pipe.shutdown(grace: const Duration(seconds: 5));
    store.gate.complete();

    expect(await shutdown, isTrue);
  });
}

/// [InMemoryEventStore] that can park an in-flight `processQueue` pass at a
/// store call, modelling a handler/commit that never returns.
class _GatedInboundStore extends InMemoryEventStore {
  final Completer<void> gate = Completer<void>();
  final Completer<void> gateEntered = Completer<void>();
  bool gateEnabled = false;

  @override
  Future<List<InboundEntry>> getPendingInbound({int limit = 100, int? nowMs}) async {
    final List<InboundEntry> entries = await super.getPendingInbound(limit: limit, nowMs: nowMs);
    if (gateEnabled) {
      if (!gateEntered.isCompleted) gateEntered.complete();
      await gate.future;
    }
    return entries;
  }
}
