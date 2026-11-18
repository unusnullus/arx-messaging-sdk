import 'package:comm_pipe/comm_pipe.dart';
import 'fixtures/test_event_types.dart';
import 'package:test/test.dart';

import 'helpers.dart';

void main() {
  group('Batcher', () {
    late InMemoryEventStore store;
    late Batcher batcher;

    setUp(() {
      store = InMemoryEventStore();
      batcher = Batcher(store: store);
    });

    test('returns empty list when store has no entries', () async {
      final batch = await batcher.buildBatch();
      expect(batch, isEmpty);
    });

    test('maps OutboundEntry fields to OutboundEnvelope correctly', () async {
      store.outbound.add(
        const OutboundEntry(
          eventId: 'e1',
          type: TestEventTypes.directMessage,
          recipientAddr: 'r1',
          encodedPayload: 'payload1',
          createdAt: 12345,
          metadata: {'chatId': 'c1'},
        ),
      );

      final batch = await batcher.buildBatch();
      expect(batch.length, 1);

      final envelope = batch.first;
      expect(envelope.eventId, 'e1');
      expect(envelope.type, 'direct_message');
      expect(envelope.recipientAddr, 'r1');
      expect(envelope.encodedPayload, 'payload1');
      expect(envelope.timestamp, 12345);
      expect(envelope.metadata['chatId'], 'c1');
    });

    test('respects maxBatchSize limit', () async {
      for (var i = 0; i < 10; i++) {
        store.outbound.add(
          OutboundEntry(eventId: 'e$i', type: TestEventTypes.directMessage, recipientAddr: 'r1', encodedPayload: 'p$i', createdAt: i),
        );
      }

      final smallBatcher = Batcher(store: store, config: const BatchConfig(maxBatchSize: 3));

      final batch = await smallBatcher.buildBatch();
      expect(batch.length, 3);
    });

    test('skips entries that are not in queued status', () async {
      store.outbound.add(
        const OutboundEntry(
          eventId: 'e1',
          type: TestEventTypes.directMessage,
          recipientAddr: 'r1',
          encodedPayload: 'p1',
          createdAt: 1,
          status: EventStatus.failed,
        ),
      );
      store.outbound.add(
        const OutboundEntry(
          eventId: 'e2',
          type: TestEventTypes.directMessage,
          recipientAddr: 'r1',
          encodedPayload: 'p2',
          createdAt: 2,
          status: EventStatus.queued,
        ),
      );

      final batch = await batcher.buildBatch();
      expect(batch.length, 1);
      expect(batch.first.eventId, 'e2');
    });

    test('excludes entries with sent (SUBMITTED) status (CP-32)', () async {
      // Post-CP-32 the dequeue predicate is PENDING-only; SUBMITTED rows
      // are awaiting ACK and must not be re-batched (avoids the retry
      // avalanche that CP-32 fixed).
      store.outbound.add(
        const OutboundEntry(
          eventId: 'e1',
          type: TestEventTypes.directMessage,
          recipientAddr: 'r1',
          encodedPayload: 'p1',
          createdAt: 1,
          status: EventStatus.sent,
        ),
      );

      final batch = await batcher.buildBatch();
      expect(batch, isEmpty);
    });

    test('builds batch with multiple recipients for same event', () async {
      store.outbound.addAll([
        const OutboundEntry(eventId: 'e1', type: TestEventTypes.directMessage, recipientAddr: 'r1', encodedPayload: 'p1_r1', createdAt: 1),
        const OutboundEntry(eventId: 'e1', type: TestEventTypes.directMessage, recipientAddr: 'r2', encodedPayload: 'p1_r2', createdAt: 1),
      ]);

      final batch = await batcher.buildBatch();
      expect(batch.length, 2);
      expect(batch.map((e) => e.recipientAddr).toSet(), {'r1', 'r2'});
    });

    test('recipient-scoped copies serialize without collapsing ordinary fanout', () async {
      const String logicalId = '00000000-0000-4000-8000-000000000041';
      const EventType control = EventType(
        'business_optout',
        EventChannel.other,
        batchNode: 'messages.business_optout',
        b64encode: true,
        recipientScopedId: true,
      );
      store.outbound.addAll(<OutboundEntry>[
        const OutboundEntry(
          eventId: 'ordinary',
          type: TestEventTypes.directMessage,
          recipientAddr: 'r1',
          encodedPayload: 'p1',
          createdAt: 1,
        ),
        const OutboundEntry(
          eventId: 'ordinary',
          type: TestEventTypes.directMessage,
          recipientAddr: 'r2',
          encodedPayload: 'p2',
          createdAt: 1,
        ),
        for (final String recipient in <String>['r1', 'r2'])
          OutboundEntry(
            eventId: recipientDeliveryStorageId(logicalId, recipient),
            logicalEventId: logicalId,
            type: control,
            recipientAddr: recipient,
            encodedPayload: 'control-$recipient',
            createdAt: 2,
          ),
      ]);

      final List<OutboundEnvelope> first = await batcher.buildBatch();
      expect(first, hasLength(3));
      expect(first.where((OutboundEnvelope e) => e.eventId == 'ordinary').map((OutboundEnvelope e) => e.recipientAddr), <String>[
        'r1',
        'r2',
      ]);
      final OutboundEnvelope copy = first.singleWhere((OutboundEnvelope e) => e.eventId == logicalId);
      expect(copy.recipientAddr, 'r1');
      expect(copy.outboxId, recipientDeliveryStorageId(logicalId, 'r1'));

      // Settling one copy permits its sibling on the next request without
      // ever rewriting the shared wire UUID or consuming ordinary rows.
      store.outbound.removeWhere((OutboundEntry e) => e.eventId == copy.outboxId);
      final List<OutboundEnvelope> next = await batcher.buildBatch();
      expect(next, hasLength(3));
      final OutboundEnvelope sibling = next.singleWhere((OutboundEnvelope e) => e.eventId == logicalId);
      expect(sibling.recipientAddr, 'r2');
      expect(sibling.outboxId, recipientDeliveryStorageId(logicalId, 'r2'));
    });

    test('rejects a forged scoped identity on an ordinary type', () async {
      const String logicalId = '00000000-0000-4000-8000-000000000041';
      store.outbound.add(
        OutboundEntry(
          eventId: recipientDeliveryStorageId(logicalId, 'r1'),
          logicalEventId: logicalId,
          type: TestEventTypes.directMessage,
          recipientAddr: 'r1',
          encodedPayload: 'payload',
          createdAt: 1,
        ),
      );
      await expectLater(batcher.buildBatch(), throwsStateError);
    });
  });

  group('BatchConfig', () {
    test('default values are sensible', () {
      const config = BatchConfig();
      expect(config.maxBatchSize, 100);
      expect(config.retryCooldown, const Duration(seconds: 60));
      expect(config.maxAttempts, 5);
    });

    test('accepts custom values', () {
      const config = BatchConfig(maxBatchSize: 50, retryCooldown: Duration(seconds: 30), maxAttempts: 7);
      expect(config.maxBatchSize, 50);
      expect(config.retryCooldown.inSeconds, 30);
      expect(config.maxAttempts, 7);
    });

    test('checked factory rejects maxAttempts < 1', () {
      expect(() => BatchConfig.checked(maxAttempts: 0), throwsA(isA<ArgumentError>()));
      expect(() => BatchConfig.checked(maxAttempts: -3), throwsA(isA<ArgumentError>()));
    });

    test('checked factory rejects maxBatchSize < 1', () {
      expect(() => BatchConfig.checked(maxBatchSize: 0), throwsA(isA<ArgumentError>()));
    });

    test('checked factory accepts valid values', () {
      final BatchConfig config = BatchConfig.checked(maxBatchSize: 10, retryCooldown: const Duration(seconds: 5), maxAttempts: 2);
      expect(config.maxBatchSize, 10);
      expect(config.retryCooldown.inSeconds, 5);
      expect(config.maxAttempts, 2);
    });

    test('PRD-CP-42: server contract constants are documented values', () {
      expect(kBatchApiMaxEvents, 150);
      expect(kBatchApiMaxInnerPayloadChars, 16000);
    });

    test('PRD-CP-42: checked factory accepts maxBatchSize at the server cap', () {
      final BatchConfig config = BatchConfig.checked(maxBatchSize: kBatchApiMaxEvents);
      expect(config.maxBatchSize, kBatchApiMaxEvents);
    });

    test('PRD-CP-42: checked factory rejects maxBatchSize > kBatchApiMaxEvents', () {
      expect(() => BatchConfig.checked(maxBatchSize: kBatchApiMaxEvents + 1), throwsA(isA<ArgumentError>()));
      expect(() => BatchConfig.checked(maxBatchSize: 1000), throwsA(isA<ArgumentError>()));
    });
  });

  group('Batcher max attempts filtering', () {
    test('buildBatch excludes entries that reached maxAttempts', () async {
      final InMemoryEventStore store = InMemoryEventStore();
      store.outbound.addAll(<OutboundEntry>[
        const OutboundEntry(eventId: 'fresh', type: TestEventTypes.directMessage, recipientAddr: 'r1', encodedPayload: 'p', createdAt: 1),
        const OutboundEntry(
          eventId: 'one-left',
          type: TestEventTypes.directMessage,
          recipientAddr: 'r1',
          encodedPayload: 'p',
          createdAt: 2,
          sendAttempts: 4,
        ),
        const OutboundEntry(
          eventId: 'exhausted',
          type: TestEventTypes.directMessage,
          recipientAddr: 'r1',
          encodedPayload: 'p',
          createdAt: 3,
          sendAttempts: 5,
        ),
      ]);

      final Batcher boundedBatcher = Batcher(store: store, config: const BatchConfig(maxAttempts: 5));
      final List<OutboundEnvelope> batch = await boundedBatcher.buildBatch();

      expect(batch.map((OutboundEnvelope e) => e.eventId).toSet(), <String>{'fresh', 'one-left'});
    });

    test('buildBatch returns empty when all entries are exhausted', () async {
      final InMemoryEventStore store = InMemoryEventStore();
      store.outbound.add(
        const OutboundEntry(
          eventId: 'dead',
          type: TestEventTypes.directMessage,
          recipientAddr: 'r1',
          encodedPayload: 'p',
          createdAt: 1,
          sendAttempts: 3,
        ),
      );

      final Batcher tinyBudgetBatcher = Batcher(store: store, config: const BatchConfig(maxAttempts: 3));
      final List<OutboundEnvelope> batch = await tinyBudgetBatcher.buildBatch();
      expect(batch, isEmpty);
    });
  });
}
