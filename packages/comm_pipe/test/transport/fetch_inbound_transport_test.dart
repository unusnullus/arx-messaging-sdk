import 'dart:async';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:test/test.dart';

/// Minimal in-memory implementation that lets us assert the
/// [FetchInboundTransport] contract without depending on the package's
/// own default impl.
class _RecordingFetchInboundTransport implements FetchInboundTransport {
  final StreamController<RawInboundEvent> _controller = StreamController<RawInboundEvent>.broadcast();
  final List<Duration> drainCalls = <Duration>[];
  final List<List<RawInboundEvent>> queued = <List<RawInboundEvent>>[];
  bool disposed = false;

  void enqueue(List<RawInboundEvent> events) => queued.add(events);

  @override
  Stream<RawInboundEvent> get events => _controller.stream;

  @override
  Future<FetchDrainResult> drainPending({Duration timeout = const Duration(seconds: 10)}) async {
    drainCalls.add(timeout);
    if (disposed || queued.isEmpty) return const FetchDrainResult(outcome: FetchDrainOutcome.empty);
    final List<RawInboundEvent> batch = queued.removeAt(0);
    for (final RawInboundEvent event in batch) {
      _controller.add(event);
    }
    return FetchDrainResult(outcome: FetchDrainOutcome.drained, emitted: batch.length, available: batch.length);
  }

  @override
  Future<void> dispose() async {
    disposed = true;
    if (!_controller.isClosed) await _controller.close();
  }
}

void main() {
  group('FetchInboundTransport interface contract', () {
    late _RecordingFetchInboundTransport transport;

    setUp(() {
      transport = _RecordingFetchInboundTransport();
    });

    tearDown(() async {
      await transport.dispose();
    });

    test('events stream is broadcast — multiple subscribers each receive every event', () async {
      final List<RawInboundEvent> a = <RawInboundEvent>[];
      final List<RawInboundEvent> b = <RawInboundEvent>[];
      transport.events.listen(a.add);
      transport.events.listen(b.add);

      transport.enqueue(<RawInboundEvent>[
        const RawInboundEvent(id: 'e1', name: 'direct_message', data: '{}', senderAddr: 's1', timestamp: 1),
      ]);
      await transport.drainPending();
      await Future<void>.delayed(Duration.zero);

      expect(a.map((RawInboundEvent e) => e.id).toList(), <String>['e1']);
      expect(b.map((RawInboundEvent e) => e.id).toList(), <String>['e1']);
    });

    test('drainPending reports the count of emitted events', () async {
      transport.enqueue(<RawInboundEvent>[
        const RawInboundEvent(id: 'e1', name: 'direct_message', data: '{}', senderAddr: 's1', timestamp: 1),
        const RawInboundEvent(id: 'e2', name: 'direct_message', data: '{}', senderAddr: 's1', timestamp: 2),
        const RawInboundEvent(id: 'e3', name: 'direct_message', data: '{}', senderAddr: 's2', timestamp: 3),
      ]);

      final FetchDrainResult result = await transport.drainPending();

      expect(result.emitted, 3);
      expect(result.outcome, FetchDrainOutcome.drained);
      expect(result.isComplete, isTrue);
    });

    test('drainPending reports empty — a COMPLETED drain — when nothing is pending', () async {
      final FetchDrainResult result = await transport.drainPending();
      expect(result.emitted, 0);
      expect(result.outcome, FetchDrainOutcome.empty);
      expect(result.isComplete, isTrue);
    });

    test('drainPending forwards the timeout argument to the implementation', () async {
      await transport.drainPending(timeout: const Duration(seconds: 7));
      expect(transport.drainCalls.single, const Duration(seconds: 7));
    });

    test('dispose closes the stream and is idempotent', () async {
      await transport.dispose();
      await transport.dispose();
      expect(transport.disposed, isTrue);
    });
  });
}
