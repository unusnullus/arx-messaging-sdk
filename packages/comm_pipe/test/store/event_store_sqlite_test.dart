import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:comm_pipe/src/store/impl/file_sync.dart' show syncFileForTest;
import '../fixtures/test_event_types.dart';
import 'package:sqlite3/sqlite3.dart' as sqlite;
import 'package:test/test.dart';

import '../../lib/src/store/impl/event_store_sqlite_schema.dart';

void main() {
  group('EventStoreSqlite', () {
    late Directory tempDir;
    late String dbPath;
    late Clock clock;
    EventStoreSqlite? store;

    setUp(() async {
      tempDir = await Directory.systemTemp.createTemp('comm_pipe_store_test_');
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

    test('writing through waits for no lock, and changes nothing in the store', () async {
      final EventStoreSqlite current = store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      await current.recordProcessed('one');
      final sqlite.Database other = sqlite.sqlite3.open(dbPath)..execute('BEGIN IMMEDIATE');
      addTearDown(other.dispose);
      final List<String> statements = <String>[];
      EventStoreSqlite.onOperationStarted = (String sql, bool write, _) => statements.add(sql);
      addTearDown(() => EventStoreSqlite.onOperationStarted = null);
      await current.writeThrough();
      expect(statements, isEmpty);

      final List<String> synced = <String>[];
      syncFileForTest = (String path) async => synced.add(path);
      addTearDown(() => syncFileForTest = null);
      await current.writeThrough();
      expect(synced, <String>['$dbPath-wal'], reason: 'where the commits are until the next checkpoint');
    });

    test('writing through says so when it cannot, and makes no file', () async {
      await expectLater(syncFile('$dbPath-wal'), throwsA(isA<FileSystemException>()));
      expect(File('$dbPath-wal').existsSync(), isFalse);
    });

    group('checked queue settlement (AM-3234)', () {
      Future<EventStoreSqlite> openChecked() async =>
          store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);

      bool checkedLedgerExists() {
        final sqlite.Database probe = sqlite.sqlite3.open(dbPath);
        try {
          return probe.select('SELECT 1 FROM cp_processed_events WHERE event_uuid = ?', <Object?>['checked']).isNotEmpty;
        } finally {
          probe.dispose();
        }
      }

      InboundEntry entry(InboundEntryStatus status) => InboundEntry(
        eventId: 'checked',
        eventName: 'direct_message',
        rawData: 'ciphertext',
        senderAddr: 'peer',
        timestamp: 1,
        status: status,
      );

      for (final InboundEntryStatus status in <InboundEntryStatus>[
        InboundEntryStatus.processing,
        InboundEntryStatus.processed,
        InboundEntryStatus.acked,
      ]) {
        test('$status settles durably and repeats without a row', () async {
          EventStoreSqlite current = await openChecked();
          await current.storeInbound(entry(status));
          expect(await current.settleInboundQueueDurably('checked'), InboundQueueSettlementResult.settled);
          current.close();
          current = await openChecked();
          expect(await current.getInboundById('checked'), isNull);
          expect(await current.isDuplicate('checked'), isTrue);
          expect(await current.settleInboundQueueDurably('checked'), InboundQueueSettlementResult.alreadySettled);
        });
      }

      for (final InboundEntryStatus status in <InboundEntryStatus>[InboundEntryStatus.pending, InboundEntryStatus.failed]) {
        test('$status cannot mint a dedup record or retire the row', () async {
          final EventStoreSqlite current = await openChecked();
          await current.storeInbound(entry(status));
          expect(await current.settleInboundQueueDurably('checked'), InboundQueueSettlementResult.notReady);
          expect(checkedLedgerExists(), isFalse);
          expect((await current.getInboundById('checked'))!.status, status);
          await current.recordProcessed('checked');
          expect(
            await current.settleInboundQueueDurably('checked'),
            InboundQueueSettlementResult.notReady,
            reason: 'an existing dedup entry cannot make a pending/quarantined row eligible',
          );
          expect((await current.getInboundById('checked'))!.status, status);
        });
      }

      test('an unknown id is not settled and does not poison dedup', () async {
        final EventStoreSqlite current = await openChecked();
        expect(await current.settleInboundQueueDurably('missing'), InboundQueueSettlementResult.notReady);
        expect(await current.isDuplicate('missing'), isFalse);
      });

      test('a refused delete rolls back the ledger and requires a fresh instance', () async {
        EventStoreSqlite current = await openChecked();
        await current.storeInbound(entry(InboundEntryStatus.processing));
        final sqlite.Database fault = sqlite.sqlite3.open(dbPath);
        addTearDown(fault.dispose);
        fault.execute(
          "CREATE TRIGGER refuse_settlement BEFORE DELETE ON cp_inbound_events BEGIN SELECT RAISE(ABORT, 'private fault'); END",
        );
        await expectLater(current.settleInboundQueueDurably('checked'), throwsA(isA<InboundQueueSettlementFailed>()));
        expect(checkedLedgerExists(), isFalse);
        expect((await current.getInboundById('checked'))!.status, InboundEntryStatus.processing);
        fault.execute('DROP TRIGGER refuse_settlement');
        await expectLater(current.settleInboundQueueDurably('checked'), throwsA(isA<InboundQueueSettlementFailed>()));
        expect(const InboundQueueSettlementFailed().toString(), isNot(contains('private fault')));
        current.close();
        current = await openChecked();
        expect(await current.settleInboundQueueDurably('checked'), InboundQueueSettlementResult.settled);
      });
    });

    test('initializes empty DB and creates schema', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);

      final sqlite.Database db = sqlite.sqlite3.open(dbPath);
      try {
        final int version = db.select('PRAGMA user_version;').first.columnAt(0) as int;
        expect(version, 14);

        final List<String> tables = db
            .select('''
              SELECT name FROM sqlite_master
              WHERE type = 'table' AND name LIKE 'cp_%'
              ORDER BY name
              ''')
            .map((sqlite.Row row) => row['name'] as String)
            .toList();
        expect(
          tables,
          containsAll(<String>['cp_outbound_events', 'cp_inbound_events', 'cp_processed_events', 'cp_outbound_seqno', 'cp_inbound_seqno']),
        );
      } finally {
        db.dispose();
      }
    });

    // `synchronous` and `busy_timeout` are per-connection pragmas and are not
    // observable from this test's separate verification connection — only the
    // WAL journal mode persists in the DB file itself.
    test('PRD-229 C1: open() enables WAL journal mode', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);

      final sqlite.Database db = sqlite.sqlite3.open(dbPath);
      try {
        final String journalMode = db.select('PRAGMA journal_mode;').first.columnAt(0) as String;
        expect(journalMode.toLowerCase(), 'wal');
      } finally {
        db.dispose();
      }
    });

    test('ensureInitialized disables auto-checkpoint and sets 5s busy_timeout', () {
      final sqlite.Database db = sqlite.sqlite3.openInMemory();
      try {
        EventStoreSqliteSchema.ensureInitialized(db);
        expect(db.select('PRAGMA wal_autocheckpoint;').first.columnAt(0), 0);
        expect(db.select('PRAGMA busy_timeout;').first.columnAt(0), EventStoreSqliteSchema.busyTimeoutMs);
        expect(db.select('PRAGMA checkpoint_fullfsync;').first.columnAt(0), 1);
      } finally {
        db.dispose();
      }
    });

    test('AM-2326: open does not TRUNCATE unless checkpointOnOpen is true', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      await store!.enqueue(
        const OutboundEntry(eventId: 'wal-1', type: TestEventTypes.directMessage, recipientAddr: 'r1', encodedPayload: '{}', createdAt: 1),
      );
      store!.close();
      store = null;

      final int walBefore = File('$dbPath-wal').existsSync() ? File('$dbPath-wal').lengthSync() : 0;

      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      final int walAfterDefaultOpen = File('$dbPath-wal').existsSync() ? File('$dbPath-wal').lengthSync() : 0;
      expect(walAfterDefaultOpen, walBefore, reason: 'default open must not TRUNCATE — that pwrite is the AM-2326 crash');

      store!.close();
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry, checkpointOnOpen: true);
      final int walAfterExplicitTruncate = File('$dbPath-wal').existsSync() ? File('$dbPath-wal').lengthSync() : 0;
      expect(walAfterExplicitTruncate, lessThanOrEqualTo(walAfterDefaultOpen));
    });

    test('AM-2326: removeCompleted invokes host write hooks', () async {
      int begins = 0;
      int ends = 0;
      store = await EventStoreSqlite.open(
        dbPath: dbPath,
        clock: clock,
        registry: kTestEventTypeRegistry,
        onWriteBegin: () async => begins++,
        onWriteEnd: () async => ends++,
      );
      await store!.enqueue(
        const OutboundEntry(eventId: 'hook-1', type: TestEventTypes.directMessage, recipientAddr: 'r1', encodedPayload: '{}', createdAt: 1),
      );
      expect(begins, 0);
      await store!.removeCompleted(<String>['hook-1']);
      expect(begins, 1);
      expect(ends, 1);
    });

    group('AM-3681: the flush\'s status writes run inside the host write hooks', () {
      // Each hook reads the row's state, so a hook that runs but not AROUND the
      // UPDATE (both before it, or both after it) fails as surely as no hook.
      late List<String> seen;
      String rowState(String eventId) {
        final sqlite.Database reader = sqlite.sqlite3.open(dbPath);
        try {
          final sqlite.Row row = reader.select(
            'SELECT status, sent_at, send_attempts FROM cp_outbound_events WHERE event_id = ?',
            <Object?>[eventId],
          ).single;
          return '${row['status']}/${row['sent_at']}/${row['send_attempts']}';
        } finally {
          reader.dispose();
        }
      }

      Future<void> openWithHooks(String eventId) async {
        seen = <String>[];
        store = await EventStoreSqlite.open(
          dbPath: dbPath,
          clock: clock,
          registry: kTestEventTypeRegistry,
          onWriteBegin: () async => seen.add('begin ${rowState(eventId)}'),
          onWriteEnd: () async => seen.add('end ${rowState(eventId)}'),
        );
        await store!.enqueue(
          OutboundEntry(eventId: eventId, type: TestEventTypes.directMessage, recipientAddr: 'r1', encodedPayload: '{}', createdAt: 1),
        );
      }

      test('updateOutboundStatus, the needs-ack arm of a successful flush', () async {
        await openWithHooks('ack-1');

        await store!.updateOutboundStatus('ack-1', EventStatus.sent, sentAt: 42, sendAttempts: 1);

        expect(seen, <String>['begin PENDING/null/0', 'end SUBMITTED/42/1']);
      });

      test('updateOutboundStatus, every other arm', () async {
        await openWithHooks('ack-2');

        await store!.updateOutboundStatus('ack-2', EventStatus.sent, sentAt: 7);
        await store!.updateOutboundStatus('ack-2', EventStatus.queued, sendAttempts: 3);
        await store!.updateOutboundStatus('ack-2', EventStatus.sent);

        expect(seen, <String>[
          'begin PENDING/null/0',
          'end SUBMITTED/7/0',
          'begin SUBMITTED/7/0',
          'end PENDING/7/3',
          'begin PENDING/7/3',
          'end SUBMITTED/7/3',
        ]);
      });

      test('incrementSendAttempts, the failed-batch arm', () async {
        await openWithHooks('fail-1');

        expect(await store!.incrementSendAttempts('fail-1'), 1);

        expect(seen, <String>['begin PENDING/null/0', 'end PENDING/null/1']);
      });
    });

    test('configureAutoReclaim toggles wal_autocheckpoint on the same connection', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      expect(store!.debugReadWalAutocheckpoint(), 0);
      await store!.configureAutoReclaim(enabled: true);
      expect(store!.debugReadWalAutocheckpoint(), EventStoreSqliteSchema.foregroundAutoCheckpointPages);
      await store!.configureAutoReclaim(enabled: false);
      expect(store!.debugReadWalAutocheckpoint(), 0);
    });

    test('checkpoint(truncate: true) never waits out the busy timeout while a reader is live', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      await store!.storeInbound(
        const InboundEntry(eventId: 'trunc-1', eventName: 'direct_message', rawData: '{}', senderAddr: 's1', timestamp: 1),
      );
      final sqlite.Database reader = sqlite.sqlite3.open(dbPath);
      reader.execute('BEGIN;');
      reader.select('SELECT * FROM cp_inbound_events;');
      final Stopwatch watch = Stopwatch()..start();
      try {
        await store!.checkpoint(truncate: true);
      } catch (_) {
        // SQLITE_BUSY is acceptable — the assertion is that we did not wait 5s.
      }
      watch.stop();
      // Not a latency budget: the checkpoint still backfills the WAL and syncs
      // both files before it gives up on the reader, which is disk I/O a busy
      // runner can stall past a second (AM-3202). A busy wait takes the whole
      // busy timeout.
      expect(watch.elapsedMilliseconds, lessThan(EventStoreSqliteSchema.busyTimeoutMs ~/ 2));
      reader.execute('COMMIT;');
      reader.dispose();
    });

    test('checkpoint() is callable and leaves the store usable', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      await store!.storeInbound(
        const InboundEntry(eventId: 'ckpt-1', eventName: 'direct_message', rawData: '{}', senderAddr: 's1', timestamp: 1),
      );

      await store!.checkpoint();
      await store!.checkpoint(truncate: true);

      await store!.storeInbound(
        const InboundEntry(eventId: 'ckpt-2', eventName: 'direct_message', rawData: '{}', senderAddr: 's1', timestamp: 2),
      );
      final List<InboundEntry> pending = await store!.getPendingInbound();
      expect(pending.map((InboundEntry e) => e.eventId), containsAll(<String>['ckpt-1', 'ckpt-2']));
    });

    test('PRD-229 C1: WAL mode persists across reopen of an existing store', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      store!.close();

      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      final sqlite.Database db = sqlite.sqlite3.open(dbPath);
      try {
        final String journalMode = db.select('PRAGMA journal_mode;').first.columnAt(0) as String;
        expect(journalMode.toLowerCase(), 'wal');
      } finally {
        db.dispose();
      }
    });

    test('migrates v1 schema to current version', () async {
      _createV1Schema(dbPath);

      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);

      final sqlite.Database db = sqlite.sqlite3.open(dbPath);
      try {
        final int version = db.select('PRAGMA user_version;').first.columnAt(0) as int;
        expect(version, 14);

        final List<String> outboundColumns = db
            .select('PRAGMA table_info(cp_outbound_events);')
            .map((sqlite.Row row) => row['name'] as String)
            .toList();
        expect(outboundColumns, contains('group_id'));
        expect(outboundColumns, contains('priority'));
        expect(outboundColumns, contains('metadata_json'));
        expect(outboundColumns, contains('seqno'));
        expect(outboundColumns, contains('replace_key'));

        final List<String> inboundColumns = db
            .select('PRAGMA table_info(cp_inbound_events);')
            .map((sqlite.Row row) => row['name'] as String)
            .toList();
        expect(inboundColumns, contains('seqno'));

        final List<String> tables = db
            .select("SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'cp_%'")
            .map((sqlite.Row row) => row['name'] as String)
            .toList();
        expect(tables, contains('cp_inbound_seqno'));
      } finally {
        db.dispose();
      }
    });

    test('clear() removes ALL rows but preserves schema', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);

      await store!.enqueue(
        const OutboundEntry(
          eventId: 'out-1',
          type: TestEventTypes.directMessage,
          recipientAddr: 'peer-a',
          encodedPayload: '{"text":"x"}',
          createdAt: 100,
        ),
      );
      await store!.storeInbound(
        const InboundEntry(
          eventId: 'in-1',
          eventName: 'direct_message',
          rawData: '{"foo":1}',
          senderAddr: 'peer-b',
          timestamp: 200,
          status: InboundEntryStatus.pending,
        ),
      );
      await store!.recordProcessed('dedup-1');
      await store!.allocateSeqno('peer-a');
      await store!.updateLastInboundSeqno('peer-b', 5);

      await store!.clear();

      expect(await store!.dequeueReady(limit: 10), isEmpty);
      expect(await store!.getPendingInbound(limit: 10), isEmpty);
      expect(await store!.isDuplicate('dedup-1'), isFalse);
      expect(await store!.allocateSeqno('peer-a'), 1);
      expect(await store!.getLastInboundSeqno('peer-b'), 0);

      final sqlite.Database db = sqlite.sqlite3.open(dbPath);
      try {
        final List<String> tables = db
            .select("SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'cp_%'")
            .map((sqlite.Row row) => row['name'] as String)
            .toList();
        expect(
          tables,
          containsAll(<String>['cp_outbound_events', 'cp_inbound_events', 'cp_processed_events', 'cp_outbound_seqno', 'cp_inbound_seqno']),
        );
      } finally {
        db.dispose();
      }
    });

    test('clear() leaves the store usable for fresh writes', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);

      await store!.enqueue(
        const OutboundEntry(
          eventId: 'pre-wipe',
          type: TestEventTypes.directMessage,
          recipientAddr: 'r1',
          encodedPayload: '{}',
          createdAt: 1,
        ),
      );
      await store!.clear();

      await store!.enqueue(
        const OutboundEntry(
          eventId: 'post-wipe',
          type: TestEventTypes.directMessage,
          recipientAddr: 'r1',
          encodedPayload: '{}',
          createdAt: 2,
        ),
      );

      final List<OutboundEntry> ready = await store!.dequeueReady(limit: 10);
      expect(ready.map((OutboundEntry e) => e.eventId), <String>['post-wipe']);
    });

    test('reopening current schema is a no-op', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      await store!.enqueue(
        const OutboundEntry(
          eventId: 'persisted',
          type: TestEventTypes.directMessage,
          recipientAddr: 'r1',
          encodedPayload: '{"text":"hi"}',
          createdAt: 1000,
        ),
      );
      store!.close();
      store = null;

      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      final List<OutboundEntry> ready = await store!.dequeueReady(limit: 10);
      expect(ready.map((OutboundEntry e) => e.eventId), contains('persisted'));
    });

    test('enqueue and dequeue round-trip maps fields', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      await store!.enqueue(
        const OutboundEntry(
          groupId: 'g1',
          eventId: 'e1',
          type: TestEventTypes.directMessage,
          recipientAddr: 'r1',
          encodedPayload: '{"text":"hello"}',
          createdAt: 101,
          priority: Priority.normal,
          metadata: <String, dynamic>{'chatId': 'c1'},
          replaceKey: 'direct_message:msg-1',
        ),
      );

      final List<OutboundEntry> ready = await store!.dequeueReady(limit: 10);
      expect(ready.length, 1);
      expect(ready.first.eventId, 'e1');
      expect(ready.first.groupId, 'g1');
      expect(ready.first.type, TestEventTypes.directMessage);
      expect(ready.first.recipientAddr, 'r1');
      expect(ready.first.encodedPayload, '{"text":"hello"}');
      expect(ready.first.metadata['chatId'], 'c1');
      expect(ready.first.replaceKey, 'direct_message:msg-1');
    });

    test('findReplaceableByKey returns PENDING rows only for key+recipient', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      await store!.enqueue(
        const OutboundEntry(
          eventId: 'pending-match',
          type: TestEventTypes.directMessage,
          recipientAddr: 'r1',
          encodedPayload: '{}',
          createdAt: 1,
          replaceKey: 'direct_message:msg-1',
        ),
      );
      await store!.enqueue(
        const OutboundEntry(
          eventId: 'pending-other-recipient',
          type: TestEventTypes.directMessage,
          recipientAddr: 'r2',
          encodedPayload: '{}',
          createdAt: 2,
          replaceKey: 'direct_message:msg-1',
        ),
      );
      await store!.enqueue(
        const OutboundEntry(
          eventId: 'pending-other-key',
          type: TestEventTypes.directMessage,
          recipientAddr: 'r1',
          encodedPayload: '{}',
          createdAt: 3,
          replaceKey: 'direct_message:msg-2',
        ),
      );
      await store!.enqueue(
        const OutboundEntry(
          eventId: 'submitted-match',
          type: TestEventTypes.directMessage,
          recipientAddr: 'r1',
          encodedPayload: '{}',
          createdAt: 4,
          status: EventStatus.sent,
          replaceKey: 'direct_message:msg-1',
        ),
      );

      final List<OutboundEntry> found = await store!.findReplaceableByKey('direct_message:msg-1', 'r1');
      expect(found.map((OutboundEntry e) => e.eventId), <String>['pending-match']);
    });

    test('findPendingEventIdsByMetadata matches PENDING rows on an exact metadata value', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      await store!.enqueue(
        const OutboundEntry(
          eventId: 'pending-match',
          type: TestEventTypes.directMessage,
          recipientAddr: 'r1',
          encodedPayload: '{}',
          createdAt: 1,
          metadata: <String, dynamic>{'chatId': 'c1', 'messageId': 'msg-1'},
        ),
      );
      await store!.enqueue(
        const OutboundEntry(
          eventId: 'pending-second-recipient',
          type: TestEventTypes.directMessage,
          recipientAddr: 'r2',
          encodedPayload: '{}',
          createdAt: 2,
          metadata: <String, dynamic>{'chatId': 'c1', 'messageId': 'msg-1'},
        ),
      );
      await store!.enqueue(
        const OutboundEntry(
          eventId: 'pending-other-message',
          type: TestEventTypes.directMessage,
          recipientAddr: 'r1',
          encodedPayload: '{}',
          createdAt: 3,
          metadata: <String, dynamic>{'chatId': 'c1', 'messageId': 'msg-2'},
        ),
      );
      // Same value under a different key must not match — the LIKE prefilter
      // catches this row, the decoded comparison rejects it.
      await store!.enqueue(
        const OutboundEntry(
          eventId: 'pending-other-key',
          type: TestEventTypes.directMessage,
          recipientAddr: 'r1',
          encodedPayload: '{}',
          createdAt: 4,
          metadata: <String, dynamic>{'chatId': 'msg-1'},
        ),
      );
      await store!.enqueue(
        const OutboundEntry(
          eventId: 'submitted-match',
          type: TestEventTypes.directMessage,
          recipientAddr: 'r1',
          encodedPayload: '{}',
          createdAt: 5,
          status: EventStatus.sent,
          metadata: <String, dynamic>{'messageId': 'msg-1'},
        ),
      );

      final List<String> found = await store!.findPendingEventIdsByMetadata('messageId', 'msg-1');
      expect(found, unorderedEquals(<String>['pending-match', 'pending-second-recipient']));
    });

    test('dequeueReady enforces priority tiers', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      await store!.enqueue(
        const OutboundEntry(eventId: 'msg1', type: TestEventTypes.directMessage, recipientAddr: 'r1', encodedPayload: '{}', createdAt: 1),
      );
      await store!.enqueue(
        const OutboundEntry(
          eventId: 'reaction1',
          type: TestEventTypes.messageReaction,
          recipientAddr: 'r1',
          encodedPayload: '{}',
          createdAt: 2,
        ),
      );
      await store!.enqueue(
        const OutboundEntry(eventId: 'call1', type: TestEventTypes.incomingCall, recipientAddr: 'r1', encodedPayload: '{}', createdAt: 3),
      );

      final List<OutboundEntry> ready = await store!.dequeueReady(limit: 10);
      expect(ready.map((OutboundEntry e) => e.eventId).toList(), <String>['call1', 'reaction1', 'msg1']);
    });

    // AM-5007 (PRD-336 §9.3): the encrypted 1:1 call types are served first, as the plaintext ones are.
    test('dequeueReady serves a queued call_e2e_candidates before an older direct_message', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      await store!.enqueue(
        const OutboundEntry(eventId: 'msg-old', type: TestEventTypes.directMessage, recipientAddr: 'r1', encodedPayload: '{}', createdAt: 1),
      );
      await store!.enqueue(
        const OutboundEntry(
          eventId: 'cand-new',
          type: TestEventTypes.callE2eCandidates,
          recipientAddr: 'r1',
          encodedPayload: '{}',
          createdAt: 2,
        ),
      );

      final List<OutboundEntry> ready = await store!.dequeueReady(limit: 10);
      expect(ready.map((OutboundEntry e) => e.eventId).toList(), <String>['cand-new', 'msg-old']);
    });

    test('dequeueReady: offer, accept, renegotiate, keepalive and candidates are tier 1; reject, end and recording keep their age', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      OutboundEntry entry(String id, EventType type, int createdAt) =>
          OutboundEntry(eventId: id, type: type, recipientAddr: 'r1', encodedPayload: '{}', createdAt: createdAt);

      // Enqueued in no particular order; tier 1 sorts by age, the rest by tier and then age.
      for (final OutboundEntry e in <OutboundEntry>[
        entry('reject', TestEventTypes.callE2eReject, 4),
        entry('keepalive', TestEventTypes.callE2eKeepalive, 13),
        entry('msg', TestEventTypes.directMessage, 2),
        entry('candidates', TestEventTypes.callE2eCandidates, 14),
        entry('rec-started', TestEventTypes.callE2eRecordingStarted, 5),
        entry('offer', TestEventTypes.callE2eOffer, 10),
        entry('reaction', TestEventTypes.messageReaction, 3),
        entry('renegotiate', TestEventTypes.callE2eRenegotiate, 12),
        entry('end', TestEventTypes.callE2eEnd, 1),
        entry('accept', TestEventTypes.callE2eAccept, 11),
      ]) {
        await store!.enqueue(e);
      }

      final List<OutboundEntry> ready = await store!.dequeueReady(limit: 20);
      expect(ready.map((OutboundEntry e) => e.eventId).toList(), <String>[
        'offer',
        'accept',
        'renegotiate',
        'keepalive',
        'candidates',
        'reaction',
        'end',
        'msg',
        'reject',
        'rec-started',
      ]);
    });

    test('dequeueReady skips SUBMITTED entries regardless of tier', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      final int now = DateTime.now().millisecondsSinceEpoch;

      await store!.enqueue(
        const OutboundEntry(
          eventId: 'msg_submitted',
          type: TestEventTypes.directMessage,
          recipientAddr: 'r1',
          encodedPayload: '{}',
          createdAt: 10,
        ),
      );
      await store!.updateOutboundStatus('msg_submitted', EventStatus.sent, sentAt: now, sendAttempts: 1);

      await store!.enqueue(
        const OutboundEntry(
          eventId: 'call_submitted',
          type: TestEventTypes.incomingCall,
          recipientAddr: 'r1',
          encodedPayload: '{}',
          createdAt: 11,
        ),
      );
      await store!.updateOutboundStatus('call_submitted', EventStatus.sent, sentAt: now, sendAttempts: 1);

      await store!.enqueue(
        const OutboundEntry(
          eventId: 'msg_pending',
          type: TestEventTypes.directMessage,
          recipientAddr: 'r1',
          encodedPayload: '{}',
          createdAt: 12,
        ),
      );

      final List<OutboundEntry> ready = await store!.dequeueReady(limit: 10, cooldown: const Duration(minutes: 1));
      final Set<String> ids = ready.map((OutboundEntry entry) => entry.eventId).toSet();
      expect(ids.contains('msg_pending'), isTrue);
      expect(ids.contains('msg_submitted'), isFalse);
      expect(ids.contains('call_submitted'), isFalse);
    });

    test('dequeueReady respects limit across tiers', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      await store!.enqueue(
        const OutboundEntry(eventId: 'call1', type: TestEventTypes.incomingCall, recipientAddr: 'r1', encodedPayload: '{}', createdAt: 1),
      );
      await store!.enqueue(
        const OutboundEntry(
          eventId: 'reaction1',
          type: TestEventTypes.messageReaction,
          recipientAddr: 'r1',
          encodedPayload: '{}',
          createdAt: 2,
        ),
      );
      await store!.enqueue(
        const OutboundEntry(eventId: 'msg1', type: TestEventTypes.directMessage, recipientAddr: 'r1', encodedPayload: '{}', createdAt: 3),
      );

      final List<OutboundEntry> ready = await store!.dequeueReady(limit: 2);
      expect(ready.map((OutboundEntry e) => e.eventId).toList(), <String>['call1', 'reaction1']);
    });

    test('updateOutboundStatus preserves status mapping and counters', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      await store!.enqueue(
        const OutboundEntry(
          eventId: 'status1',
          type: TestEventTypes.directMessage,
          recipientAddr: 'r1',
          encodedPayload: '{}',
          createdAt: 100,
        ),
      );

      await store!.updateOutboundStatus('status1', EventStatus.sent, sentAt: 12345, sendAttempts: 2);

      expect(await store!.hasOutboundEvent('status1'), isTrue);

      final EventStoreSqliteInfo info = await store!.logStoreInfo();
      expect(info.outboundRecords, 1);
      expect(info.outboundStatusCounts['SUBMITTED'], 1);
    });

    test('removeCompleted deletes matching outbound IDs', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      await store!.enqueue(
        const OutboundEntry(eventId: 'keep', type: TestEventTypes.directMessage, recipientAddr: 'r1', encodedPayload: '{}', createdAt: 1),
      );
      await store!.enqueue(
        const OutboundEntry(eventId: 'delete', type: TestEventTypes.directMessage, recipientAddr: 'r1', encodedPayload: '{}', createdAt: 2),
      );

      await store!.removeCompleted(<String>['delete']);
      final List<OutboundEntry> ready = await store!.dequeueReady(limit: 10);
      final Set<String> ids = ready.map((OutboundEntry entry) => entry.eventId).toSet();
      expect(ids.contains('delete'), isFalse);
      expect(ids.contains('keep'), isTrue);
    });

    test('storeInbound/getPendingInbound and status transitions work', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      await store!.storeInbound(
        const InboundEntry(eventId: 'i2', eventName: 'text_message', rawData: '{"n":2}', senderAddr: 's1', timestamp: 2),
      );
      await store!.storeInbound(
        const InboundEntry(eventId: 'i1', eventName: 'text_message', rawData: '{"n":1}', senderAddr: 's1', timestamp: 1),
      );

      final List<InboundEntry> pending = await store!.getPendingInbound(limit: 10);
      expect(pending.map((InboundEntry entry) => entry.eventId).toList(), <String>['i1', 'i2']);

      // PRD-235 IT-3 — terminal transitions require the claimant (PROCESSING).
      await store!.markProcessing('i1');
      await store!.markProcessed('i1');
      await store!.markProcessing('i2');
      await store!.markFailed('i2');

      final List<InboundEntry> pendingAfter = await store!.getPendingInbound(limit: 10);
      expect(pendingAfter, isEmpty);
    });

    test('isDuplicate/recordProcessed handle miss and hit', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);

      expect(await store!.isDuplicate('d1'), isFalse);

      await store!.recordProcessed('d1');
      expect(await store!.isDuplicate('d1'), isTrue);

      await store!.storeInbound(
        const InboundEntry(eventId: 'd2', eventName: 'text_message', rawData: '{}', senderAddr: 's1', timestamp: 1),
      );
      expect(await store!.isDuplicate('d2'), isTrue);
    });

    test('evictProcessedBefore removes only rows older than cutoff', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);

      final sqlite.Database db = sqlite.sqlite3.open(dbPath);
      try {
        db.execute('''
          INSERT INTO cp_processed_events (event_uuid, recorded_at)
          VALUES
            ('old_1', 100),
            ('old_2', 200),
            ('new_1', 300)
          ''');
      } finally {
        db.dispose();
      }

      final int deleted = await store!.evictProcessedBefore(250);
      expect(deleted, 2);
      expect(await store!.isDuplicate('old_1'), isFalse);
      expect(await store!.isDuplicate('old_2'), isFalse);
      expect(await store!.isDuplicate('new_1'), isTrue);
    });

    test('evictProcessedBefore keeps rows at or above cutoff', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);

      final sqlite.Database db = sqlite.sqlite3.open(dbPath);
      try {
        db.execute('''
          INSERT INTO cp_processed_events (event_uuid, recorded_at)
          VALUES
            ('edge', 250),
            ('newer', 260)
          ''');
      } finally {
        db.dispose();
      }

      final int deleted = await store!.evictProcessedBefore(250);
      expect(deleted, 0);
      expect(await store!.isDuplicate('edge'), isTrue);
      expect(await store!.isDuplicate('newer'), isTrue);
    });

    test('returns empty lists for empty queues', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      expect(await store!.dequeueReady(limit: 10), isEmpty);
      expect(await store!.getPendingInbound(limit: 10), isEmpty);
    });

    test('allocateSeqno returns 1 on first call, increments per call', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      expect(await store!.allocateSeqno('alice'), 1);
      expect(await store!.allocateSeqno('alice'), 2);
      expect(await store!.allocateSeqno('alice'), 3);
    });

    test('allocateSeqno maintains independent counters per recipient', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      expect(await store!.allocateSeqno('alice'), 1);
      expect(await store!.allocateSeqno('bob'), 1);
      expect(await store!.allocateSeqno('alice'), 2);
      expect(await store!.allocateSeqno('bob'), 2);
    });

    test('allocateSeqno counters survive close and reopen', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      expect(await store!.allocateSeqno('alice'), 1);
      expect(await store!.allocateSeqno('alice'), 2);
      store!.close();
      store = null;

      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      expect(await store!.allocateSeqno('alice'), 3);
    });

    test('enqueue and dequeue preserve seqno', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      await store!.enqueue(
        const OutboundEntry(
          eventId: 'e1',
          type: TestEventTypes.directMessage,
          recipientAddr: 'r1',
          encodedPayload: '{}',
          createdAt: 100,
          seqno: 42,
        ),
      );
      await store!.enqueue(
        const OutboundEntry(eventId: 'e2', type: EventType.commPipeAck, recipientAddr: 'r1', encodedPayload: '{}', createdAt: 101),
      );

      final List<OutboundEntry> ready = await store!.dequeueReady(limit: 10);
      final OutboundEntry encrypted = ready.firstWhere((OutboundEntry e) => e.eventId == 'e1');
      final OutboundEntry unencrypted = ready.firstWhere((OutboundEntry e) => e.eventId == 'e2');
      expect(encrypted.seqno, 42);
      expect(unencrypted.seqno, isNull);
    });

    test('deletes inbound rows on terminal states processed and failed', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      await store!.storeInbound(
        const InboundEntry(eventId: 'p1', eventName: 'text_message', rawData: '{}', senderAddr: 's1', timestamp: 1),
      );
      await store!.storeInbound(
        const InboundEntry(eventId: 'f1', eventName: 'text_message', rawData: '{}', senderAddr: 's1', timestamp: 2),
      );
      await store!.storeInbound(
        const InboundEntry(eventId: 'a1', eventName: 'text_message', rawData: '{}', senderAddr: 's1', timestamp: 3),
      );

      // PRD-235 IT-3 — terminal transitions (processed / failed / acked) only
      // apply to an in-flight (PROCESSING) row, mirroring the real processQueue
      // flow (markProcessing → decode → terminal). Claim each first.
      await store!.markProcessing('p1');
      await store!.markProcessed('p1');
      await store!.markProcessing('f1');
      await store!.markFailed('f1');
      await store!.markProcessing('a1');
      await store!.markAcked('a1');

      final EventStoreSqliteInfo info = await store!.logStoreInfo();
      expect(info.inboundRecords, 1);
      expect(info.inboundStatusCounts['ACKED'], 1);
      expect(info.inboundStatusCounts['PROCESSED'], 0);
      expect(info.inboundStatusCounts['FAILED'], 0);
    });

    test('logStoreInfo reports counts, ranges and writes log line', () async {
      final List<String> logLines = <String>[];
      store = await EventStoreSqlite.open(
        dbPath: dbPath,
        clock: clock,
        registry: kTestEventTypeRegistry,
        onLog: (_, String message) => logLines.add(message),
      );

      await store!.enqueue(
        const OutboundEntry(eventId: 'o1', type: TestEventTypes.directMessage, recipientAddr: 'r1', encodedPayload: '{}', createdAt: 100),
      );
      await store!.enqueue(
        const OutboundEntry(eventId: 'o2', type: TestEventTypes.directMessage, recipientAddr: 'r1', encodedPayload: '{}', createdAt: 200),
      );
      await store!.updateOutboundStatus('o2', EventStatus.sent, sentAt: 250, sendAttempts: 1);

      await store!.storeInbound(
        const InboundEntry(eventId: 'i1', eventName: 'text_message', rawData: '{}', senderAddr: 's1', timestamp: 10),
      );
      await store!.storeInbound(
        const InboundEntry(eventId: 'i2', eventName: 'text_message', rawData: '{}', senderAddr: 's1', timestamp: 40),
      );
      // PRD-235 IT-3 — claim before the terminal delete.
      await store!.markProcessing('i2');
      await store!.markFailed('i2');

      await store!.recordProcessed('p1');
      await store!.recordProcessed('p2');

      final EventStoreSqliteInfo info = await store!.logStoreInfo();

      expect(info.schemaVersion, 14);
      expect(info.outboundRecords, 2);
      expect(info.inboundRecords, 1);
      expect(info.processedRecords, 2);
      expect(info.totalRecords, 5);

      expect(info.outboundFirstTimestamp, 100);
      expect(info.outboundLastTimestamp, 200);
      expect(info.inboundFirstTimestamp, 10);
      expect(info.inboundLastTimestamp, 10);
      expect(info.processedFirstTimestamp, isNotNull);
      expect(info.processedLastTimestamp, isNotNull);

      expect(info.outboundStatusCounts['PENDING'], 1);
      expect(info.outboundStatusCounts['SUBMITTED'], 1);
      expect(info.inboundStatusCounts['PENDING'], 1);
      expect(info.inboundStatusCounts['FAILED'], 0);

      expect(logLines.any((String line) => line.contains('store info summary:')), isTrue);
    });

    test('getLastInboundSeqno returns 0 for unknown sender', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      expect(await store!.getLastInboundSeqno('unknown-sender'), 0);
    });

    test('updateLastInboundSeqno stores and retrieves seqno', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      await store!.updateLastInboundSeqno('sender-a', 5);
      expect(await store!.getLastInboundSeqno('sender-a'), 5);

      await store!.updateLastInboundSeqno('sender-a', 10);
      expect(await store!.getLastInboundSeqno('sender-a'), 10);
    });

    test('inbound seqno counters are independent per sender', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      await store!.updateLastInboundSeqno('sender-a', 3);
      await store!.updateLastInboundSeqno('sender-b', 7);

      expect(await store!.getLastInboundSeqno('sender-a'), 3);
      expect(await store!.getLastInboundSeqno('sender-b'), 7);
    });

    test('inbound seqno persists across store reopens', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      await store!.updateLastInboundSeqno('sender-a', 42);
      store!.close();

      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      expect(await store!.getLastInboundSeqno('sender-a'), 42);
    });

    test('storeInbound persists seqno and getPendingInbound reads it back', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      await store!.storeInbound(
        const InboundEntry(eventId: 'evt-1', eventName: 'direct_message', rawData: '{}', senderAddr: 'sender-a', timestamp: 1000, seqno: 5),
      );

      final List<InboundEntry> pending = await store!.getPendingInbound();
      expect(pending, hasLength(1));
      expect(pending.first.seqno, 5);
    });

    test('dequeueReady excludes entries that reached maxAttempts (call tier)', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);

      await store!.enqueue(
        const OutboundEntry(
          eventId: 'call-fresh',
          type: TestEventTypes.incomingCall,
          recipientAddr: 'r1',
          encodedPayload: '{}',
          createdAt: 1,
        ),
      );
      await store!.enqueue(
        const OutboundEntry(
          eventId: 'call-dead',
          type: TestEventTypes.incomingCall,
          recipientAddr: 'r1',
          encodedPayload: '{}',
          createdAt: 2,
        ),
      );
      await store!.updateOutboundStatus('call-dead', EventStatus.queued, sendAttempts: 5);

      final List<OutboundEntry> ready = await store!.dequeueReady(limit: 10, maxAttempts: 5);
      expect(ready.map((OutboundEntry e) => e.eventId).toList(), <String>['call-fresh']);
    });

    test('dequeueReady excludes entries that reached maxAttempts (other tier)', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);

      await store!.enqueue(
        const OutboundEntry(
          eventId: 'msg-fresh',
          type: TestEventTypes.directMessage,
          recipientAddr: 'r1',
          encodedPayload: '{}',
          createdAt: 1,
        ),
      );
      await store!.enqueue(
        const OutboundEntry(
          eventId: 'msg-dead',
          type: TestEventTypes.directMessage,
          recipientAddr: 'r1',
          encodedPayload: '{}',
          createdAt: 2,
        ),
      );
      await store!.updateOutboundStatus('msg-dead', EventStatus.queued, sendAttempts: 5);

      final List<OutboundEntry> ready = await store!.dequeueReady(limit: 10, maxAttempts: 5);
      expect(ready.map((OutboundEntry e) => e.eventId).toList(), <String>['msg-fresh']);
    });

    test('dequeueReady with maxAttempts == null preserves legacy unbounded behaviour', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      await store!.enqueue(
        const OutboundEntry(
          eventId: 'persistent',
          type: TestEventTypes.directMessage,
          recipientAddr: 'r1',
          encodedPayload: '{}',
          createdAt: 1,
        ),
      );
      await store!.updateOutboundStatus('persistent', EventStatus.queued, sendAttempts: 999);

      final List<OutboundEntry> ready = await store!.dequeueReady(limit: 10);
      expect(ready.map((OutboundEntry e) => e.eventId).toList(), contains('persistent'));
    });

    test('incrementSendAttempts increases counter and returns new value', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      await store!.enqueue(
        const OutboundEntry(eventId: 'inc-1', type: TestEventTypes.directMessage, recipientAddr: 'r1', encodedPayload: '{}', createdAt: 1),
      );

      expect(await store!.incrementSendAttempts('inc-1'), 1);
      expect(await store!.incrementSendAttempts('inc-1'), 2);
      expect(await store!.incrementSendAttempts('inc-1'), 3);
    });

    test('incrementSendAttempts is durable across reopens', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      await store!.enqueue(
        const OutboundEntry(eventId: 'dur-1', type: TestEventTypes.directMessage, recipientAddr: 'r1', encodedPayload: '{}', createdAt: 1),
      );
      await store!.incrementSendAttempts('dur-1');
      await store!.incrementSendAttempts('dur-1');
      store!.close();
      store = null;

      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      // Zero cooldown: the attempts just stamped last_attempt_at (AM-2559), and
      // this test is about the count surviving reopen, not about the hold.
      final List<OutboundEntry> ready = await store!.dequeueReady(limit: 10, cooldown: Duration.zero);
      expect(ready.firstWhere((OutboundEntry e) => e.eventId == 'dur-1').sendAttempts, 2);
    });

    test('incrementSendAttempts returns 0 when row was deleted', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      await store!.enqueue(
        const OutboundEntry(eventId: 'gone', type: TestEventTypes.directMessage, recipientAddr: 'r1', encodedPayload: '{}', createdAt: 1),
      );
      await store!.removeCompleted(<String>['gone']);

      expect(await store!.incrementSendAttempts('gone'), 0);
    });

    test('getPendingInbound tie-breaks same-timestamp entries by seqno', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);

      await store!.storeInbound(
        const InboundEntry(eventId: 'evt-b', eventName: 'direct_message', rawData: '{}', senderAddr: 'sender-a', timestamp: 1000, seqno: 9),
      );
      await store!.storeInbound(
        const InboundEntry(eventId: 'evt-a', eventName: 'direct_message', rawData: '{}', senderAddr: 'sender-a', timestamp: 1000, seqno: 8),
      );
      await store!.storeInbound(
        const InboundEntry(
          eventId: 'evt-c',
          eventName: 'direct_message',
          rawData: '{}',
          senderAddr: 'sender-a',
          timestamp: 1000,
          seqno: 10,
        ),
      );
      await store!.storeInbound(
        const InboundEntry(eventId: 'evt-ctrl', eventName: 'message_ack', rawData: '{}', senderAddr: 'sender-a', timestamp: 1000),
      );
      await store!.storeInbound(
        const InboundEntry(
          eventId: 'evt-next',
          eventName: 'direct_message',
          rawData: '{}',
          senderAddr: 'sender-a',
          timestamp: 1001,
          seqno: 11,
        ),
      );

      final List<InboundEntry> pending = await store!.getPendingInbound(limit: 10);
      expect(pending.map((InboundEntry e) => e.eventId).toList(), <String>['evt-a', 'evt-b', 'evt-c', 'evt-ctrl', 'evt-next']);
    });

    // ── PRD-CP-41 §C — per-step migrations ──────────────────────────

    test('PRD-CP-41 C1: v2 → v3 migration adds idx_cp_processed_recorded_at', () async {
      _createV2Schema(dbPath);

      // Pre-condition: v2 schema does NOT have this index.
      sqlite.Database verify = sqlite.sqlite3.open(dbPath);
      try {
        expect(_hasIndex(verify, 'idx_cp_processed_recorded_at'), isFalse);
      } finally {
        verify.dispose();
      }

      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);

      verify = sqlite.sqlite3.open(dbPath);
      try {
        final int version = verify.select('PRAGMA user_version;').first.columnAt(0) as int;
        expect(version, 14);
        expect(_hasIndex(verify, 'idx_cp_processed_recorded_at'), isTrue);
      } finally {
        verify.dispose();
      }
    });

    test('PRD-CP-41 C2: v3 → v4 migration adds group_id column to outbound', () async {
      _createV3Schema(dbPath);

      sqlite.Database verify = sqlite.sqlite3.open(dbPath);
      try {
        expect(_hasColumn(verify, 'cp_outbound_events', 'group_id'), isFalse);
      } finally {
        verify.dispose();
      }

      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);

      verify = sqlite.sqlite3.open(dbPath);
      try {
        expect(verify.select('PRAGMA user_version;').first.columnAt(0) as int, 14);
        expect(_hasColumn(verify, 'cp_outbound_events', 'group_id'), isTrue);
      } finally {
        verify.dispose();
      }
    });

    test('PRD-CP-41 C3: v4 → v5 migration adds outbound seqno column + cp_outbound_seqno table', () async {
      _createV4Schema(dbPath);

      sqlite.Database verify = sqlite.sqlite3.open(dbPath);
      try {
        expect(_hasColumn(verify, 'cp_outbound_events', 'seqno'), isFalse);
        expect(_hasTable(verify, 'cp_outbound_seqno'), isFalse);
      } finally {
        verify.dispose();
      }

      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);

      verify = sqlite.sqlite3.open(dbPath);
      try {
        expect(verify.select('PRAGMA user_version;').first.columnAt(0) as int, 14);
        expect(_hasColumn(verify, 'cp_outbound_events', 'seqno'), isTrue);
        expect(_hasTable(verify, 'cp_outbound_seqno'), isTrue);
      } finally {
        verify.dispose();
      }
    });

    test('PRD-CP-41 C4: v5 → v6 migration adds inbound seqno column + cp_inbound_seqno table', () async {
      _createV5Schema(dbPath);

      sqlite.Database verify = sqlite.sqlite3.open(dbPath);
      try {
        expect(_hasColumn(verify, 'cp_inbound_events', 'seqno'), isFalse);
        expect(_hasTable(verify, 'cp_inbound_seqno'), isFalse);
      } finally {
        verify.dispose();
      }

      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);

      verify = sqlite.sqlite3.open(dbPath);
      try {
        expect(verify.select('PRAGMA user_version;').first.columnAt(0) as int, 14);
        expect(_hasColumn(verify, 'cp_inbound_events', 'seqno'), isTrue);
        expect(_hasTable(verify, 'cp_inbound_seqno'), isTrue);
      } finally {
        verify.dispose();
      }
    });

    test('PRD-235 IT-2a: v6 → v7 migration adds durable-inbound columns (attempts/next_attempt_at/last_error)', () async {
      // A v5 DB migrates through the v6 (seqno) step to v7, which adds the
      // retry/quarantine columns. They must be nullable / carry a DEFAULT so the
      // NSE's explicit-column INSERT keeps working unchanged (Risk R2).
      _createV5Schema(dbPath);

      sqlite.Database verify = sqlite.sqlite3.open(dbPath);
      try {
        expect(_hasColumn(verify, 'cp_inbound_events', 'attempts'), isFalse);
        expect(_hasColumn(verify, 'cp_inbound_events', 'next_attempt_at'), isFalse);
        expect(_hasColumn(verify, 'cp_inbound_events', 'last_error'), isFalse);
      } finally {
        verify.dispose();
      }

      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);

      verify = sqlite.sqlite3.open(dbPath);
      try {
        expect(verify.select('PRAGMA user_version;').first.columnAt(0) as int, 14);
        expect(_hasColumn(verify, 'cp_inbound_events', 'attempts'), isTrue);
        expect(_hasColumn(verify, 'cp_inbound_events', 'next_attempt_at'), isTrue);
        expect(_hasColumn(verify, 'cp_inbound_events', 'last_error'), isTrue);
      } finally {
        verify.dispose();
      }
    });

    test('v8 → v9 migration adds outbound replace_key column and index', () async {
      _createV8Schema(dbPath);

      sqlite.Database verify = sqlite.sqlite3.open(dbPath);
      try {
        expect(verify.select('PRAGMA user_version;').first.columnAt(0) as int, 8);
        expect(_hasColumn(verify, 'cp_outbound_events', 'replace_key'), isFalse);
        expect(_hasIndex(verify, 'idx_cp_outbound_replace_key'), isFalse);
      } finally {
        verify.dispose();
      }

      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);

      verify = sqlite.sqlite3.open(dbPath);
      try {
        expect(verify.select('PRAGMA user_version;').first.columnAt(0) as int, 14);
        expect(_hasColumn(verify, 'cp_outbound_events', 'replace_key'), isTrue);
        expect(_hasIndex(verify, 'idx_cp_outbound_replace_key'), isTrue);
      } finally {
        verify.dispose();
      }
    });

    test('AM-1310: v9 → v10 migration adds inbound encryption_type column', () async {
      _createV9Schema(dbPath);

      sqlite.Database verify = sqlite.sqlite3.open(dbPath);
      try {
        expect(verify.select('PRAGMA user_version;').first.columnAt(0) as int, 9);
        expect(_hasColumn(verify, 'cp_inbound_events', 'encryption_type'), isFalse);
      } finally {
        verify.dispose();
      }

      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);

      verify = sqlite.sqlite3.open(dbPath);
      try {
        expect(verify.select('PRAGMA user_version;').first.columnAt(0) as int, 14);
        expect(_hasColumn(verify, 'cp_inbound_events', 'encryption_type'), isTrue);
      } finally {
        verify.dispose();
      }
    });

    test('PRD-261 IT-3: v10 → v11 migration adds inbound cleartext_chat_id column (additive, NSE-safe)', () async {
      // A v9 DB lacks the column; opening runs the full migration chain to the
      // current version, which must ADD cleartext_chat_id (the v10→v11 step).
      _createV9Schema(dbPath);

      sqlite.Database verify = sqlite.sqlite3.open(dbPath);
      try {
        expect(_hasColumn(verify, 'cp_inbound_events', 'cleartext_chat_id'), isFalse);
      } finally {
        verify.dispose();
      }

      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);

      verify = sqlite.sqlite3.open(dbPath);
      try {
        expect(verify.select('PRAGMA user_version;').first.columnAt(0) as int, 14);
        expect(_hasColumn(verify, 'cp_inbound_events', 'cleartext_chat_id'), isTrue);
      } finally {
        verify.dispose();
      }
    });

    test('AM-2559: a v11 database gains outbound last_attempt_at on open and keeps its rows', () async {
      // A real v11 file: today's schema with the column dropped and the version
      // wound back, holding one queued row. Opening must add the column, stamp
      // v12, and leave the row ready with no stamp.
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      await store!.enqueue(
        const OutboundEntry(eventId: 'kept', type: TestEventTypes.directMessage, recipientAddr: 'r1', encodedPayload: '{}', createdAt: 1),
      );
      store!.close();
      store = null;

      sqlite.Database verify = sqlite.sqlite3.open(dbPath);
      try {
        verify.execute('ALTER TABLE cp_outbound_events DROP COLUMN last_attempt_at;');
        verify.execute('PRAGMA user_version = 11;');
        expect(_hasColumn(verify, 'cp_outbound_events', 'last_attempt_at'), isFalse);
      } finally {
        verify.dispose();
      }

      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);

      verify = sqlite.sqlite3.open(dbPath);
      try {
        expect(verify.select('PRAGMA user_version;').first.columnAt(0) as int, 14);
        expect(_hasColumn(verify, 'cp_outbound_events', 'last_attempt_at'), isTrue);
      } finally {
        verify.dispose();
      }
      final List<OutboundEntry> ready = await store!.dequeueReady(limit: 10);
      expect(ready.single.eventId, 'kept');
      expect(ready.single.lastAttemptAt, isNull, reason: 'a row from before the column has no stamp and is ready at once');
    });

    test('AM-3856: a v12 database gains cp_inbound_parked on open and keeps its rows', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      await store!.storeInbound(
        const InboundEntry(
          eventId: 'kept',
          eventName: 'direct_message',
          rawData: '{}',
          senderAddr: 's',
          timestamp: 1,
          status: InboundEntryStatus.pending,
        ),
      );
      store!.close();
      store = null;

      sqlite.Database verify = sqlite.sqlite3.open(dbPath);
      try {
        verify.execute('DROP TABLE cp_inbound_parked;');
        verify.execute('PRAGMA user_version = 12;');
      } finally {
        verify.dispose();
      }

      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);

      verify = sqlite.sqlite3.open(dbPath);
      try {
        expect(verify.select('PRAGMA user_version;').first.columnAt(0) as int, 14);
        expect(verify.select("SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'cp_inbound_parked'"), hasLength(1));
        expect(_hasColumn(verify, 'cp_inbound_parked', 'cleartext_chat_id'), isTrue);
      } finally {
        verify.dispose();
      }
      expect((await store!.getPendingInbound()).single.eventId, 'kept');
      expect(await store!.getParkedInbound(), isEmpty);
    });

    test('AM-2738: the per-tick outbound statements walk the PENDING prefix of idx_cp_outbound_ready, never the table', () async {
      // The tier-3 dequeueReady statement carries the AM-2559 cooldown predicate
      // on last_attempt_at / sent_at, which no index covers (measured, see the
      // schema note at the index): what keeps it bounded by the PENDING set is
      // the status prefix of idx_cp_outbound_ready. A schema change that loses
      // that prefix turns every 500 ms batch tick into a scan of the table.
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      store!.close();
      store = null;

      final sqlite.Database verify = sqlite.sqlite3.open(dbPath);
      try {
        String plan(String sql, List<Object?> args) =>
            verify.select('EXPLAIN QUERY PLAN $sql', args).map((sqlite.Row row) => row['detail'] as String).join(' | ');

        // The production shape: the real excluded list, bound as dequeueReady
        // binds it, in both maxAttempts forms.
        final List<String> excluded = EventStoreSqlite.tier3ExcludedTypes;
        // AM-5007: the four plaintext call types and the five encrypted ones, and the reaction.
        expect(excluded, hasLength(10));
        for (final bool limitsAttempts in <bool>[false, true]) {
          final String tier3 = plan(
            EventStoreSqlite.readyOtherTypesSql(excludedTypeCount: excluded.length, limitsAttempts: limitsAttempts),
            <Object?>['PENDING', ...excluded, 1000, 1000, 1000, if (limitsAttempts) 5, 100],
          );
          expect(
            tier3,
            contains('SEARCH cp_outbound_events USING INDEX idx_cp_outbound_ready (status=?)'),
            reason: 'limitsAttempts=$limitsAttempts',
          );
          expect(tier3, isNot(contains('SCAN')), reason: 'limitsAttempts=$limitsAttempts: $tier3');
        }
        // hasPendingOutbound(), the probe that keeps the batch timer armed: the
        // real statement, so a SELECT * or an added predicate shows up here.
        final String probe = plan(EventStoreSqlite.pendingProbeSql, <Object?>['PENDING']);
        expect(probe, contains('USING COVERING INDEX idx_cp_outbound_ready (status=?)'), reason: probe);

        // AM-3011 — the TTL sweep's selection rides the same index. Its two
        // age bounds are on sent_at and created_at, both already in the index,
        // so adding the created_at floor must not have cost a table scan.
        final String sweep = plan(EventStoreSqlite.submittedSweepSql, <Object?>['SUBMITTED', 1000, 1000, 500]);
        expect(sweep, contains('idx_cp_outbound_ready (status=?)'), reason: sweep);
        expect(sweep, isNot(contains('SCAN')), reason: sweep);
      } finally {
        verify.dispose();
      }
    });

    // AM-3011 — `event_id` carries no UNIQUE constraint, so a database written
    // by an older build can hold duplicates. `enqueue` is first-write-wins and
    // cannot create that state, so this reaches past it with raw SQL: the
    // contract cases all use distinct ids and none exercise the `IN` fan-out.
    test('AM-3011: the sweep deletes only the SUBMITTED duplicate of an id, never its PENDING sibling', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      await store!.enqueue(
        const OutboundEntry(
          groupId: '',
          eventId: 'dup',
          type: TestEventTypes.directMessage,
          recipientAddr: 'peer-1',
          encodedPayload: 'submitted-copy',
          createdAt: 1000,
        ),
      );
      await store!.updateOutboundStatus('dup', EventStatus.sent, sentAt: 1000, sendAttempts: 1);
      store!.close();
      store = null;

      // A second row under the SAME id, left PENDING — the legacy state.
      final sqlite.Database seed = sqlite.sqlite3.open(dbPath);
      try {
        seed.execute('''
          INSERT INTO ${EventStoreSqliteSchema.outboundTable}
            (group_id, event_id, type, recipient_registration_id, encoded_payload, created_at, priority, send_attempts, status, metadata_json)
          VALUES ('', 'dup', 'direct_message', 'peer-1', 'pending-copy', 1000, 1, 0, 'PENDING', '{}')
          ''');
        expect(seed.select('SELECT COUNT(*) AS c FROM ${EventStoreSqliteSchema.outboundTable}').first['c'], 2);
      } finally {
        seed.dispose();
      }

      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      // One SUBMITTED row qualifies, so exactly one row may go — and the count
      // must match what actually happened, not what was selected.
      expect(await store!.deleteSubmittedBefore(2000), 1);

      final List<OutboundEntry> left = await store!.dequeueReady(cooldown: Duration.zero);
      expect(left.map((OutboundEntry e) => e.encodedPayload), <String>['pending-copy'], reason: 'the PENDING sibling must survive');
    });

    test('PRD-261 IT-3: cleartext_chat_id round-trips through storeInbound/getPendingInbound', () async {
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);

      await store!.storeInbound(
        const InboundEntry(
          eventId: 'ct1',
          eventName: 'direct_message',
          rawData: '{}',
          senderAddr: 's1',
          timestamp: 1,
          cleartextChatId: 'group-abc',
        ),
      );
      // A row without the field defaults to null (legacy / NSE-staged).
      await store!.storeInbound(
        const InboundEntry(eventId: 'ct2', eventName: 'direct_message', rawData: '{}', senderAddr: 's1', timestamp: 2),
      );

      final List<InboundEntry> pending = await store!.getPendingInbound(limit: 10);
      final InboundEntry ct1 = pending.firstWhere((InboundEntry e) => e.eventId == 'ct1');
      final InboundEntry ct2 = pending.firstWhere((InboundEntry e) => e.eventId == 'ct2');
      expect(ct1.cleartextChatId, 'group-abc', reason: 'the cleartext chat id persists for a cross-restart requeue');
      expect(ct2.cleartextChatId, isNull, reason: 'a legacy / NSE-staged row has no cleartext chat id');
    });

    test('PRD-CP-41 C5: rejects when tables exist but no schema version', () async {
      // Pre-create a single user table without setting PRAGMA user_version.
      // The schema initializer treats user_version=0 + non-empty DB as a
      // foreign DB and refuses to migrate.
      final sqlite.Database db = sqlite.sqlite3.open(dbPath);
      try {
        db.execute('CREATE TABLE someone_elses_table (id INTEGER PRIMARY KEY);');
      } finally {
        db.dispose();
      }

      await expectLater(
        EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry),
        throwsA(isA<StateError>().having((StateError e) => e.message, 'message', contains('unable to migrate safely'))),
      );
    });

    test('PRD-CP-41 C6: rejects when schema version is newer than supported', () async {
      _createV5Schema(dbPath);
      final sqlite.Database db = sqlite.sqlite3.open(dbPath);
      try {
        db.execute('PRAGMA user_version = 99;');
      } finally {
        db.dispose();
      }

      await expectLater(
        EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry),
        throwsA(isA<StateError>().having((StateError e) => e.message, 'message', contains('newer than supported'))),
      );
    });

    test('PRD-CP-41 C7: registry-miss reopen keeps row decodable as EventChannel.other', () async {
      // Persist a row with a known wire value, then reopen with a
      // registry that does NOT contain that wire value. The store
      // must rehydrate the row using EventType(wire, EventChannel.other)
      // so the outbound queue stays usable across catalogue churn.
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      await store!.enqueue(
        const OutboundEntry(
          eventId: 'persisted-after-catalogue-change',
          type: TestEventTypes.directMessage,
          recipientAddr: 'r1',
          encodedPayload: '{"text":"durable"}',
          createdAt: 100,
        ),
      );
      store!.close();
      store = null;

      // Reopen with a minimal registry that does not include direct_message.
      final EventTypeRegistry sparseRegistry = EventTypeRegistry(const <EventType>[EventType('something_else', EventChannel.message)]);
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: sparseRegistry);

      final List<OutboundEntry> ready = await store!.dequeueReady(limit: 10);
      expect(ready, hasLength(1));
      expect(ready.single.eventId, 'persisted-after-catalogue-change');
      expect(ready.single.type.wireValue, 'direct_message');
      expect(ready.single.type.channel, EventChannel.other, reason: 'registry-miss fallback uses EventChannel.other');
    });

    test('PRD-CP-41 C8: clear() rolls back and rethrows when a mid-transaction DELETE fails', () async {
      // Force a mid-transaction DELETE to throw by dropping one of
      // the tables clear() expects via a side-channel sqlite
      // connection. The first DELETEs succeed; the DELETE FROM the
      // dropped table throws inside the try block, which exercises
      // the catch → ROLLBACK → rethrow path. ROLLBACK then restores
      // the rows that were "deleted" by the earlier DELETE statements.
      store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
      await store!.recordProcessed('survives-rollback');

      final sqlite.Database side = sqlite.sqlite3.open(dbPath);
      try {
        side.execute('DROP TABLE cp_inbound_seqno;');
      } finally {
        side.dispose();
      }

      await expectLater(store!.clear(), throwsA(isA<sqlite.SqliteException>()));

      // After ROLLBACK the rows that were "deleted" inside the failed
      // transaction must be restored — recordProcessed survived.
      expect(await store!.isDuplicate('survives-rollback'), isTrue);
    });

    group('PRD-240 A4 batched writes', () {
      test('storeInboundRecordingProcessed persists the row AND the dedup ledger record', () async {
        store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);

        await store!.storeInboundRecordingProcessed(
          const InboundEntry(eventId: 'combo-1', eventName: 'text_message', rawData: '{}', senderAddr: 's1', timestamp: 10),
        );

        final List<InboundEntry> pending = await store!.getPendingInbound(limit: 10);
        expect(pending.map((InboundEntry e) => e.eventId), contains('combo-1'));

        // The ledger record must outlive the inbound row (that is the whole
        // point of recordProcessed) — delete the row and re-check.
        await store!.markProcessing('combo-1');
        await store!.markProcessed('combo-1');
        expect(await store!.getPendingInbound(limit: 10), isEmpty);
        expect(await store!.isDuplicate('combo-1'), isTrue);
      });

      test('storeInboundRecordingProcessed is idempotent for a duplicate event id', () async {
        store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);

        const InboundEntry entry = InboundEntry(
          eventId: 'combo-2',
          eventName: 'text_message',
          rawData: '{}',
          senderAddr: 's1',
          timestamp: 10,
        );
        await store!.storeInboundRecordingProcessed(entry);
        await store!.storeInboundRecordingProcessed(entry);

        final List<InboundEntry> pending = await store!.getPendingInbound(limit: 10);
        expect(pending.where((InboundEntry e) => e.eventId == 'combo-2').length, 1);
      });

      test('storeInboundRecordingProcessed rolls back the inbound row when the ledger write fails', () async {
        store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);

        // Drop the ledger table via a side connection so the second statement
        // of the transaction throws — the inbound insert must be rolled back.
        final sqlite.Database side = sqlite.sqlite3.open(dbPath);
        try {
          side.execute('DROP TABLE cp_processed_events;');
        } finally {
          side.dispose();
        }

        await expectLater(
          store!.storeInboundRecordingProcessed(
            const InboundEntry(eventId: 'combo-3', eventName: 'text_message', rawData: '{}', senderAddr: 's1', timestamp: 10),
          ),
          throwsA(isA<sqlite.SqliteException>()),
        );

        expect(await store!.getPendingInbound(limit: 10), isEmpty);
      });

      test('markProcessingMany claims only pending rows and returns exactly the claimed ids', () async {
        store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);

        await store!.storeInbound(
          const InboundEntry(eventId: 'many-1', eventName: 'text_message', rawData: '{}', senderAddr: 's1', timestamp: 10),
        );
        await store!.storeInbound(
          const InboundEntry(eventId: 'many-2', eventName: 'text_message', rawData: '{}', senderAddr: 's1', timestamp: 20),
        );
        await store!.storeInbound(
          const InboundEntry(eventId: 'many-3', eventName: 'text_message', rawData: '{}', senderAddr: 's1', timestamp: 30),
        );
        // Pre-claim one row (a concurrent pass) — it must NOT be re-claimed.
        expect(await store!.markProcessing('many-2'), isTrue);

        final Set<String> claimed = await store!.markProcessingMany(<String>['many-1', 'many-2', 'many-3', 'missing-id']);

        expect(claimed, <String>{'many-1', 'many-3'});
        expect(await store!.getPendingInbound(limit: 10), isEmpty);
      });

      test('markProcessingMany returns an empty set for empty input', () async {
        store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
        expect(await store!.markProcessingMany(const <String>[]), isEmpty);
      });

      test('markDispatchedMany advances only PROCESSING rows', () async {
        store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);

        await store!.storeInbound(
          const InboundEntry(eventId: 'disp-1', eventName: 'text_message', rawData: '{}', senderAddr: 's1', timestamp: 10),
        );
        await store!.storeInbound(
          const InboundEntry(eventId: 'disp-2', eventName: 'text_message', rawData: '{}', senderAddr: 's1', timestamp: 20),
        );
        await store!.storeInbound(
          const InboundEntry(eventId: 'disp-3', eventName: 'text_message', rawData: '{}', senderAddr: 's1', timestamp: 30),
        );
        await store!.markProcessing('disp-1');
        // disp-2 stays PENDING; disp-3 is claimed and then ACKed (the racing
        // ACK-completion case markDispatched's per-row guard protects).
        await store!.markProcessing('disp-3');
        await store!.markAcked('disp-3');

        await store!.markDispatchedMany(<String>['disp-1', 'disp-2', 'disp-3']);

        final EventStoreSqliteInfo info = await store!.logStoreInfo();
        expect(info.inboundStatusCounts['PROCESSED'], 1);
        expect(info.inboundStatusCounts['PENDING'], 1);
        expect(info.inboundStatusCounts['ACKED'], 1);
      });

      test('markDispatchedMany with empty input is a no-op', () async {
        store = await EventStoreSqlite.open(dbPath: dbPath, clock: clock, registry: kTestEventTypeRegistry);
        await store!.markDispatchedMany(const <String>[]);
        expect(await store!.getPendingInbound(limit: 10), isEmpty);
      });
    });
  });
}

void _createV1Schema(String dbPath) {
  final sqlite.Database db = sqlite.sqlite3.open(dbPath);
  try {
    db.execute('''
      CREATE TABLE cp_outbound_events (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        event_id TEXT NOT NULL,
        type TEXT NOT NULL,
        recipient_registration_id TEXT NOT NULL,
        encoded_payload TEXT NOT NULL,
        created_at INTEGER NOT NULL,
        status TEXT NOT NULL,
        send_attempts INTEGER NOT NULL DEFAULT 0,
        sent_at INTEGER
      );
      ''');
    db.execute('''
      CREATE TABLE cp_inbound_events (
        event_id TEXT PRIMARY KEY,
        event_name TEXT NOT NULL,
        raw_data TEXT NOT NULL,
        sender_registration_id TEXT NOT NULL,
        timestamp INTEGER NOT NULL,
        status TEXT NOT NULL,
        is_busy INTEGER NOT NULL DEFAULT 0
      );
      ''');
    db.execute('''
      CREATE TABLE cp_processed_events (
        event_uuid TEXT PRIMARY KEY,
        recorded_at INTEGER NOT NULL
      );
      ''');
    db.execute('PRAGMA user_version = 1;');
  } finally {
    db.dispose();
  }
}

/// PRD-CP-41 §C — per-step migration helpers.
///
/// Each helper builds a DB at exactly the named schema version so the
/// migration step under test is exercised in isolation. Mirrors the
/// internal `_createSchemaV2` and `_migrateVNToVN+1` shape from
/// `event_store_sqlite_schema.dart`.

void _createV2Schema(String dbPath) {
  final sqlite.Database db = sqlite.sqlite3.open(dbPath);
  try {
    // v2 — full base schema with priority + metadata_json columns and
    // the four indexes from _migrateV1ToV2; NO recorded_at index yet.
    db.execute('''
      CREATE TABLE cp_outbound_events (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        event_id TEXT NOT NULL,
        type TEXT NOT NULL,
        recipient_registration_id TEXT NOT NULL,
        encoded_payload TEXT NOT NULL,
        created_at INTEGER NOT NULL,
        status TEXT NOT NULL,
        priority INTEGER NOT NULL DEFAULT 1,
        send_attempts INTEGER NOT NULL DEFAULT 0,
        sent_at INTEGER,
        metadata_json TEXT NOT NULL DEFAULT '{}'
      );
      ''');
    db.execute('CREATE INDEX idx_cp_outbound_ready ON cp_outbound_events(status, type, created_at, sent_at);');
    db.execute('CREATE INDEX idx_cp_outbound_event_id ON cp_outbound_events(event_id);');
    db.execute('''
      CREATE TABLE cp_inbound_events (
        event_id TEXT PRIMARY KEY,
        event_name TEXT NOT NULL,
        raw_data TEXT NOT NULL,
        sender_registration_id TEXT NOT NULL,
        timestamp INTEGER NOT NULL,
        status TEXT NOT NULL,
        is_busy INTEGER NOT NULL DEFAULT 0
      );
      ''');
    db.execute('CREATE INDEX idx_cp_inbound_pending ON cp_inbound_events(status, timestamp);');
    db.execute('''
      CREATE TABLE cp_processed_events (
        event_uuid TEXT PRIMARY KEY,
        recorded_at INTEGER NOT NULL
      );
      ''');
    db.execute('PRAGMA user_version = 2;');
  } finally {
    db.dispose();
  }
}

void _createV3Schema(String dbPath) {
  // v3 = v2 + idx_cp_processed_recorded_at index (no column changes).
  _createV2Schema(dbPath);
  final sqlite.Database db = sqlite.sqlite3.open(dbPath);
  try {
    db.execute('CREATE INDEX idx_cp_processed_recorded_at ON cp_processed_events(recorded_at);');
    db.execute('PRAGMA user_version = 3;');
  } finally {
    db.dispose();
  }
}

void _createV4Schema(String dbPath) {
  // v4 = v3 + group_id column on outbound table.
  _createV3Schema(dbPath);
  final sqlite.Database db = sqlite.sqlite3.open(dbPath);
  try {
    db.execute("ALTER TABLE cp_outbound_events ADD COLUMN group_id TEXT NOT NULL DEFAULT '';");
    db.execute('PRAGMA user_version = 4;');
  } finally {
    db.dispose();
  }
}

void _createV5Schema(String dbPath) {
  // v5 = v4 + outbound seqno column + cp_outbound_seqno table.
  _createV4Schema(dbPath);
  final sqlite.Database db = sqlite.sqlite3.open(dbPath);
  try {
    db.execute('ALTER TABLE cp_outbound_events ADD COLUMN seqno INTEGER;');
    db.execute('''
      CREATE TABLE cp_outbound_seqno (
        recipient_addr TEXT PRIMARY KEY,
        next_seqno INTEGER NOT NULL DEFAULT 1
      );
      ''');
    db.execute('PRAGMA user_version = 5;');
  } finally {
    db.dispose();
  }
}

void _createV8Schema(String dbPath) {
  // v8 = v5 + inbound seqno table + durable-inbound columns + requeue_count.
  // Enough structure for the v8→v9 outbound replace_key migration under test.
  _createV5Schema(dbPath);
  final sqlite.Database db = sqlite.sqlite3.open(dbPath);
  try {
    db.execute('ALTER TABLE cp_inbound_events ADD COLUMN seqno INTEGER;');
    db.execute('''
      CREATE TABLE cp_inbound_seqno (
        sender_addr TEXT PRIMARY KEY,
        last_seqno INTEGER NOT NULL DEFAULT 0
      );
      ''');
    db.execute('ALTER TABLE cp_inbound_events ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0;');
    db.execute('ALTER TABLE cp_inbound_events ADD COLUMN next_attempt_at INTEGER;');
    db.execute('ALTER TABLE cp_inbound_events ADD COLUMN last_error TEXT;');
    db.execute('ALTER TABLE cp_inbound_events ADD COLUMN requeue_count INTEGER NOT NULL DEFAULT 0;');
    db.execute('PRAGMA user_version = 8;');
  } finally {
    db.dispose();
  }
}

void _createV9Schema(String dbPath) {
  // v9 = v8 + outbound replace_key column + its index. Enough structure for the
  // v9→v10 inbound encryption_type migration under test.
  _createV8Schema(dbPath);
  final sqlite.Database db = sqlite.sqlite3.open(dbPath);
  try {
    db.execute('ALTER TABLE cp_outbound_events ADD COLUMN replace_key TEXT;');
    db.execute('''
      CREATE INDEX idx_cp_outbound_replace_key
      ON cp_outbound_events(replace_key, recipient_registration_id, status);
      ''');
    db.execute('PRAGMA user_version = 9;');
  } finally {
    db.dispose();
  }
}

bool _hasIndex(sqlite.Database db, String index) {
  final sqlite.ResultSet rows = db.select("SELECT name FROM sqlite_master WHERE type = 'index' AND name = ? LIMIT 1", <Object?>[index]);
  return rows.isNotEmpty;
}

bool _hasTable(sqlite.Database db, String table) {
  final sqlite.ResultSet rows = db.select("SELECT name FROM sqlite_master WHERE type = 'table' AND name = ? LIMIT 1", <Object?>[table]);
  return rows.isNotEmpty;
}

bool _hasColumn(sqlite.Database db, String table, String column) {
  final sqlite.ResultSet rows = db.select('PRAGMA table_info($table);');
  for (final sqlite.Row row in rows) {
    if ((row['name'] as String?) == column) return true;
  }
  return false;
}
