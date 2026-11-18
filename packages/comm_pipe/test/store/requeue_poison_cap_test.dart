import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:sqlite3/sqlite3.dart' as sqlite;
import 'package:test/test.dart';

import '../fixtures/test_event_types.dart';

void main() {
  group('EventStoreSqlite.requeueInFlight poison cap (PRD-235C W4)', () {
    late Directory tempDir;
    late String dbPath;
    late Clock clock;
    EventStoreSqlite? store;

    setUp(() async {
      tempDir = await Directory.systemTemp.createTemp('comm_pipe_requeue_cap_test_');
      dbPath = '${tempDir.path}/event_store.sqlite';
      clock = SystemClock();
    });

    tearDown(() async {
      store?.close();
      store = null;
      if (await tempDir.exists()) {
        await tempDir.delete(recursive: true);
      }
    });

    String statusOf(String eventId) {
      final sqlite.Database db = sqlite.sqlite3.open(dbPath);
      try {
        return db.select('SELECT status FROM cp_inbound_events WHERE event_id = ?', <Object?>[eventId]).first['status'] as String;
      } finally {
        db.dispose();
      }
    }

    Future<void> storePending(String eventId) => store!.storeInbound(
      InboundEntry(
        eventId: eventId,
        eventName: 'direct_message',
        rawData: '{"x":1}',
        senderAddr: 'peer-b',
        timestamp: 200,
        status: InboundEntryStatus.pending,
      ),
    );

    test('quarantines an inbound row that keeps being requeued without committing', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      await storePending('stuck-1');

      // _maxInboundRequeues is 5: five pick-up + requeue cycles stay PENDING
      // (a durable event that never commits), the sixth trips the poison cap.
      for (int cycle = 0; cycle < 5; cycle++) {
        expect(await store!.markProcessing('stuck-1'), isTrue, reason: 'pick up at cycle $cycle');
        await store!.requeueInFlight();
        expect(statusOf('stuck-1'), 'PENDING', reason: 'still under the cap at cycle $cycle');
      }

      expect(await store!.markProcessing('stuck-1'), isTrue);
      await store!.requeueInFlight();

      // Kept (FAILED = quarantined, TTL-swept) instead of re-delivered forever.
      expect(statusOf('stuck-1'), 'FAILED');
    });

    test('a row requeued once (normal crash recovery) is never quarantined', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      await storePending('ok-1');

      expect(await store!.markProcessing('ok-1'), isTrue);
      await store!.requeueInFlight();

      expect(statusOf('ok-1'), 'PENDING');
    });
  });
}
