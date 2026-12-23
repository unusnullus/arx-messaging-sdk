import 'package:comm_pipe/comm_pipe.dart';
import 'package:test/test.dart';

import 'helpers.dart';

void main() {
  group('DedupTracker', () {
    late InMemoryEventStore store;
    late DedupTracker tracker;
    late _FixedClock clock;

    setUp(() {
      store = InMemoryEventStore();
      clock = _FixedClock(DateTime.utc(2025, 1, 1, 0, 0, 0));
      tracker = DedupTracker(store: store, clock: clock);
    });

    tearDown(() {
      tracker.stopEvictionTimer();
    });

    test('isDuplicate returns false for unseen event', () async {
      expect(await tracker.isDuplicate('new-event'), isFalse);
    });

    test('isDuplicate returns true after recording', () async {
      await tracker.record('e1');
      expect(await tracker.isDuplicate('e1'), isTrue);
    });

    test('recording same event twice is idempotent', () async {
      await tracker.record('e1');
      await tracker.record('e1');
      expect(await tracker.isDuplicate('e1'), isTrue);
    });

    test('different event IDs are independent', () async {
      await tracker.record('e1');
      expect(await tracker.isDuplicate('e1'), isTrue);
      expect(await tracker.isDuplicate('e2'), isFalse);
    });

    test('empty string event ID is handled', () async {
      expect(await tracker.isDuplicate(''), isFalse);
      await tracker.record('');
      expect(await tracker.isDuplicate(''), isTrue);
    });

    test('startEvictionTimer runs cleanup immediately and periodically', () async {
      tracker = DedupTracker(
        store: store,
        clock: clock,
        retentionPeriod: const Duration(days: 2),
        evictionInterval: const Duration(milliseconds: 20),
      );

      tracker.startEvictionTimer();
      await Future<void>.delayed(const Duration(milliseconds: 5));

      expect(store.evictProcessedBeforeCallCount, 1);
      final int expectedCutoff = DateTime.utc(2025, 1, 1, 0, 0, 0).millisecondsSinceEpoch - const Duration(days: 2).inMilliseconds;
      expect(store.lastEvictProcessedBeforeCutoff, expectedCutoff);

      await Future<void>.delayed(const Duration(milliseconds: 25));
      expect(store.evictProcessedBeforeCallCount, greaterThanOrEqualTo(2));
    });

    test('stopEvictionTimer cancels periodic cleanup', () async {
      tracker = DedupTracker(store: store, clock: clock, evictionInterval: const Duration(milliseconds: 15));

      tracker.startEvictionTimer();
      await Future<void>.delayed(const Duration(milliseconds: 20));
      final int beforeStop = store.evictProcessedBeforeCallCount;
      expect(beforeStop, greaterThanOrEqualTo(1));

      tracker.stopEvictionTimer();
      await Future<void>.delayed(const Duration(milliseconds: 30));
      expect(store.evictProcessedBeforeCallCount, beforeStop);
    });

    // ── PRD-CP-41 §B10 — _evictOldProcessed failure path ─────────────

    test('PRD-CP-41 B10: failed eviction is logged via onLog and timer keeps running', () async {
      // When the underlying store throws on evictProcessedBefore,
      // the tracker must NOT propagate the error (which would kill
      // the periodic timer). Instead it logs at warn level and the
      // next tick fires normally.
      final _FailingDedupStore failingStore = _FailingDedupStore();
      final List<String> logs = <String>[];
      tracker = DedupTracker(
        store: failingStore,
        clock: clock,
        evictionInterval: const Duration(milliseconds: 25),
        onLog: (LogLevel _, String msg) => logs.add(msg),
      );

      tracker.startEvictionTimer();
      // Wait for first immediate eviction + at least one periodic tick.
      await Future<void>.delayed(const Duration(milliseconds: 60));

      expect(failingStore.evictCallCount, greaterThanOrEqualTo(2), reason: 'timer must keep firing despite throws');
      expect(logs.where((String l) => l.contains('failed to evict old dedup rows')), isNotEmpty);
    });
  });
}

final class _FixedClock implements Clock {
  _FixedClock(this._value);

  final DateTime _value;

  @override
  Future<DateTime> now() async => _value;
}

/// EventStore-shaped object that throws on every evictProcessedBefore
/// call. Only the methods exercised by DedupTracker are implemented;
/// the rest throw to surface accidental coupling.
class _FailingDedupStore implements EventStore {
  int evictCallCount = 0;

  @override
  Future<int> evictProcessedBefore(int cutoffTimestamp) async {
    evictCallCount++;
    throw StateError('forced eviction failure');
  }

  @override
  Future<bool> hasPendingOutbound({Set<String> excluding = const <String>{}}) async => false;

  @override
  Future<bool> isDuplicate(String eventUuid) async => false;

  @override
  Future<void> recordProcessed(String eventUuid) async {}

  @override
  Future<void> clear() async {}

  @override
  Future<void> checkpoint({bool truncate = false}) async {}

  @override
  Future<void> configureAutoReclaim({required bool enabled}) async {}

  @override
  void close() {}

  // Methods below are not invoked by DedupTracker.
  @override
  Future<int> allocateSeqno(String recipientAddr) => throw UnimplementedError();
  @override
  Future<List<OutboundEntry>> dequeueReady({
    int limit = 100,
    Duration cooldown = const Duration(seconds: 60),
    int? maxAttempts,
    Set<String> excluding = const <String>{},
  }) =>
      throw UnimplementedError();
  @override
  Future<void> enqueue(OutboundEntry entry) => throw UnimplementedError();
  @override
  Future<List<OutboundEntry>> findReplaceableByKey(String replaceKey, String recipientAddr) => throw UnimplementedError();
  @override
  Future<List<String>> findPendingEventIdsByMetadata(String metadataKey, String metadataValue) => throw UnimplementedError();
  @override
  Future<int> getLastInboundSeqno(String senderAddr) => throw UnimplementedError();
  @override
  Future<List<InboundEntry>> getPendingInbound({int limit = 100, int? nowMs}) => throw UnimplementedError();
  @override
  Future<InboundEntry?> getInboundById(String eventId) => throw UnimplementedError();
  @override
  Future<bool> hasOutboundEvent(String eventId) => throw UnimplementedError();
  @override
  Future<int> deleteSubmittedBefore(int cutoffMs, {int limit = 500}) => throw UnimplementedError();
  @override
  Future<int> incrementSendAttempts(String eventId) => throw UnimplementedError();
  @override
  Future<void> markAcked(String eventId) => throw UnimplementedError();
  @override
  Future<void> markFailed(String eventId) => throw UnimplementedError();
  @override
  Future<void> markCommitted(String eventId) => throw UnimplementedError();
  @override
  Future<void> markRetryable(String eventId, {required int attempts, required int nextAttemptAt, required String lastError}) =>
      throw UnimplementedError();
  @override
  Future<void> markQuarantined(String eventId, {required String lastError}) => throw UnimplementedError();
  @override
  Future<int> deleteQuarantinedBefore(int cutoffMs) => throw UnimplementedError();
  @override
  Future<void> markProcessed(String eventId) => throw UnimplementedError();
  @override
  Future<void> markDispatched(String eventId) => throw UnimplementedError();
  @override
  Future<int> deleteDispatched() => throw UnimplementedError();
  @override
  Future<int> requeueInFlight() => throw UnimplementedError();
  @override
  Future<bool> markProcessing(String eventId) => throw UnimplementedError();
  @override
  Future<Set<String>> markProcessingMany(List<String> eventIds) => throw UnimplementedError();
  @override
  Future<void> markDispatchedMany(List<String> eventIds) => throw UnimplementedError();
  @override
  Future<void> removeCompleted(List<String> eventIds) => throw UnimplementedError();
  @override
  Future<void> storeInbound(InboundEntry entry) => throw UnimplementedError();
  @override
  Future<void> storeInboundRecordingProcessed(InboundEntry entry) => throw UnimplementedError();
  @override
  Future<void> updateLastInboundSeqno(String senderAddr, int seqno) => throw UnimplementedError();
  @override
  Future<void> updateOutboundStatus(String eventId, EventStatus status, {int? sentAt, int? sendAttempts}) => throw UnimplementedError();
}
