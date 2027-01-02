import 'dart:async';
import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:sqlite3/sqlite3.dart' as sqlite;
import 'package:test/test.dart';

import 'fixtures/test_event_types.dart';
import 'helpers.dart';

class _Clock implements Clock {
  DateTime time = DateTime.utc(2026, 1, 1);

  @override
  Future<DateTime> now() async => time;
}

void main() {
  const String device = 'peer::device';
  const String otherDevice = 'peer::other';
  const String logicalId = '00000000-0000-4000-8000-000000000041';
  const Duration retention = Duration(days: 7);
  const Map<String, String> metadata = <String, String>{'chatId': 'chat', 'messageId': 'message'};
  const SentRecord record = (chatId: 'chat', messageId: 'message');
  const EventType scoped = EventType(
    'file_group',
    EventChannel.message,
    batchNode: 'files.metadata.group',
    b64encode: true,
    recipientScopedId: true,
  );
  late EventTypeRegistry registry;
  late _Clock clock;
  late EventStoreSqlite store;
  late sqlite.Database db;
  late OutboundPipe pipe;
  late MockOutboundTransport transport;
  Future<void> Function()? onWriteBegin;
  Future<void> Function()? onWriteEnd;

  OutboundPipe makePipe({Duration submittedRetention = OutboundPipe.kDefaultSubmittedRetention}) => OutboundPipe(
    store: store,
    transport: transport,
    codecs: CodecRegistry(),
    statusTracker: StatusTracker(),
    clock: clock,
    registry: registry,
    submittedRetention: submittedRetention,
    submittedSweepStartupGrace: Duration.zero,
    batchInterval: const Duration(milliseconds: 5),
  );

  setUp(() async {
    final Directory dir = await Directory.systemTemp.createTemp('sent-record-');
    addTearDown(() => dir.delete(recursive: true));
    final String path = '${dir.path}/outbox.sqlite';
    registry = EventTypeRegistry(<EventType>[...kTestEventTypeRegistry.values, scoped]);
    clock = _Clock();
    onWriteBegin = null;
    onWriteEnd = null;
    store = await EventStoreSqlite.open(
      dbPath: path,
      clock: clock,
      registry: registry,
      onWriteBegin: () async => onWriteBegin?.call(),
      onWriteEnd: () async => onWriteEnd?.call(),
    );
    addTearDown(store.close);
    db = sqlite.sqlite3.open(path);
    addTearDown(db.dispose);
    transport = MockOutboundTransport()
      ..resultBuilder = (List<OutboundEnvelope> events) => BatchResult(
        serverTimestamp: clock.time.millisecondsSinceEpoch,
        recipientResults: <RecipientResult>[
          for (final OutboundEnvelope event in events) RecipientResult(recipientAddr: event.recipientAddr, isOnline: true),
        ],
        success: true,
      );
    pipe = makePipe();
    addTearDown(() => pipe.dispose());
  });

  Future<SendTicket> enqueue(
    String id, {
    EventType type = TestEventTypes.directMessage,
    Map<String, Object> eventMetadata = metadata,
  }) async => (await pipe.enqueue(
    type: type,
    payload: <String, dynamic>{'text': 'hello'},
    recipients: <String>[device],
    eventId: id,
    metadata: eventMetadata,
  ))[device]!;

  sqlite.ResultSet outbound(String id) =>
      db.select('SELECT status, encoded_payload, sent_at FROM cp_outbound_events WHERE event_id = ?', <Object?>[id]);

  sqlite.ResultSet records() => db.select('SELECT * FROM cp_sent_records');

  void seedExpiredRecords(int count) {
    final int expired = DateTime.timestamp().subtract(const Duration(days: 8)).millisecondsSinceEpoch;
    db.execute(
      '''
      WITH RECURSIVE numbers(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM numbers WHERE i < ?)
      INSERT INTO cp_sent_records
      SELECT 'expired-' || i, ?, 'chat', 'message', ? FROM numbers
      ''',
      <Object?>[count, device, expired],
    );
  }

  test('acknowledgement replaces the outbox row with the message IDs', () async {
    final SendTicket ticket = await enqueue('sent', eventMetadata: <String, Object>{...metadata, 'extra': true});
    expect(store.findSent('sent', device), isNull);
    await pipe.flush();
    expect(store.findSent('sent', device), record);
    final int beforeAck = DateTime.timestamp().millisecondsSinceEpoch;
    await pipe.onDelivered(ticket.eventId, recipientAddr: device);

    expect(ticket.currentStatus, EventStatus.delivered);
    expect(outbound('sent'), isEmpty);
    expect(await pipe.restoreRecipientTicket('sent', device), isNull);
    expect(store.findSent('sent', device), record);
    expect(store.findSent('sent', otherDevice), isNull);
    expect(store.findSent('other-id', device), isNull);
    final sqlite.Row row = records().single;
    expect(row.values, <Object?>['sent', device, 'chat', 'message', greaterThanOrEqualTo(beforeAck)]);
    final int sixDaysAgo = DateTime.timestamp().subtract(const Duration(days: 6)).millisecondsSinceEpoch;
    db.execute('UPDATE cp_sent_records SET acknowledged_at = ?', <Object?>[sixDaysAgo]);
    await pipe.onDelivered(ticket.eventId, recipientAddr: device);
    expect(records().single['acknowledged_at'], sixDaysAgo);
    expect(store.findSent('sent', device), record);

    final int expired = DateTime.timestamp().subtract(retention + const Duration(seconds: 1)).millisecondsSinceEpoch;
    db.execute('UPDATE cp_sent_records SET acknowledged_at = ?', <Object?>[expired]);
    final EventStoreSqlite reopened = await EventStoreSqlite.open(dbPath: store.dbPath, clock: clock, registry: registry);
    addTearDown(reopened.close);
    expect(reopened.findSent('sent', device), isNull);
    expect(records(), hasLength(1));

    final SendTicket reused = await enqueue('sent', eventMetadata: <String, Object>{...metadata, 'messageId': 'new-message'});
    await pipe.flush();
    expect(reopened.findSent('sent', device), (chatId: 'chat', messageId: 'new-message'));
    await pipe.onDelivered(reused.eventId, recipientAddr: device);
    expect(reopened.findSent('sent', device), (chatId: 'chat', messageId: 'new-message'));
  });

  test('only an acknowledgement or a sent timestamp makes a message findable', () async {
    await enqueue('cancelled');
    await store.updateOutboundStatus('cancelled', EventStatus.sent);
    expect(store.findSent('cancelled', device), isNull);

    final SendTicket ticket = await enqueue('retry');
    transport.throwOnSend = true;
    await pipe.flush();
    expect(ticket.currentStatus, EventStatus.queued);
    expect(store.findSent('retry', device), isNull);
    await pipe.onDelivered('retry', recipientAddr: device);
    expect(store.findSent('retry', device), record);
    expect(outbound('retry'), isEmpty);

    transport.throwOnSend = false;
    transport.sentBatches.clear();
    clock.time = clock.time.add(const Duration(minutes: 2));
    await pipe.flush();
    expect(transport.sentBatches, isEmpty);
  });

  test('events without message IDs are removed on acknowledgement', () async {
    await enqueue('incomplete', eventMetadata: <String, String>{'messageId': 'message'});
    await enqueue('location', type: TestEventTypes.locationMessage);
    await pipe.flush();
    for (final String id in <String>['incomplete', 'location']) {
      expect(store.findSent(id, device), isNull);
      await pipe.onDelivered(id, recipientAddr: device);
      expect(outbound(id), isEmpty);
    }
    expect(records(), isEmpty);
  });

  test('an acknowledgement without a recipient skips ambiguous legacy IDs', () async {
    await enqueue('shared');
    db.execute(
      '''
      INSERT INTO cp_outbound_events (event_id, recipient_registration_id, type, encoded_payload, created_at, status, metadata_json)
      SELECT event_id, ?, type, encoded_payload, created_at, status, metadata_json
      FROM cp_outbound_events WHERE event_id = 'shared'
      ''',
      <Object?>[otherDevice],
    );
    await pipe.onDelivered('shared');
    expect(outbound('shared'), isEmpty);
    expect(records(), isEmpty);
  });

  test('a failed acknowledgement write leaves the outbox row intact', () async {
    final SendTicket ticket = await enqueue('sent');
    await pipe.flush();
    final List<Object?> before = outbound('sent').single.values;
    db.execute("CREATE TRIGGER fail_delete BEFORE DELETE ON cp_outbound_events BEGIN SELECT RAISE(ABORT, 'write failed'); END");

    await expectLater(pipe.onDelivered('sent', recipientAddr: device), throwsA(isA<sqlite.SqliteException>()));
    expect(ticket.currentStatus, EventStatus.delivered);
    expect(outbound('sent').single.values, before);
    expect(records(), isEmpty);
    db.execute('DROP TRIGGER fail_delete');
    await pipe.onDelivered('sent', recipientAddr: device);
    expect(outbound('sent'), isEmpty);
    expect(records(), hasLength(1));
  });

  test('a completed acknowledgement advances its ticket when the write-end hook throws', () async {
    final SendTicket ticket = await enqueue('sent');
    await pipe.flush();
    onWriteEnd = () async => throw StateError('write end');

    await expectLater(pipe.onDelivered(ticket.eventId, recipientAddr: device), throwsStateError);

    expect(ticket.currentStatus, EventStatus.delivered);
    expect(outbound(ticket.eventId), isEmpty);
    expect(store.findSent(ticket.eventId, device), record);
  });

  test('acknowledging file metadata keeps its message IDs', () async {
    final SendTicket ticket = await enqueue('attachment', type: TestEventTypes.fileMetadata);
    await pipe.flush();
    await pipe.onDelivered(ticket.eventId, recipientAddr: device);
    expect(store.findSent(ticket.eventId, device), record);
    expect(outbound(ticket.eventId), isEmpty);
  });

  test('recipients sharing a wire ID have independent records', () async {
    final Map<String, SendTicket> tickets = await pipe.enqueue(
      type: scoped,
      payload: <String, dynamic>{'text': 'hello'},
      recipients: <String>[device, otherDevice],
      eventId: logicalId,
      metadata: metadata,
    );
    expect(store.findSent(logicalId, otherDevice), isNull);
    await pipe.onDelivered(logicalId, recipientAddr: device);
    expect(tickets[device]!.currentStatus, EventStatus.delivered);
    expect(tickets[otherDevice]!.currentStatus, EventStatus.queued);
    expect(store.findSent(logicalId, device), record);
    expect(store.findSent(logicalId, otherDevice), isNull);

    final String storedId = db.select('SELECT event_id FROM cp_outbound_events').single['event_id'] as String;
    await pipe.flush();
    expect(store.findSent(storedId, otherDevice), isNull);
    expect(store.findSent(logicalId, otherDevice), record);
    await pipe.onDelivered(logicalId, recipientAddr: otherDevice);
    expect(store.findSent(logicalId, 'absent'), isNull);
    expect(store.findSent(logicalId, otherDevice), record);
    expect(
      db
          .select('SELECT event_id, recipient_registration_id FROM cp_sent_records ORDER BY recipient_registration_id')
          .map((sqlite.Row row) => row.values),
      <List<Object?>>[
        <Object?>[logicalId, device],
        <Object?>[logicalId, otherDevice],
      ],
    );
  });

  test('a clear discards an acknowledgement waiting to write', () async {
    await enqueue('existing');
    await pipe.onDelivered('existing', recipientAddr: device);
    await enqueue('reused');
    final Completer<void> writing = Completer<void>();
    final Completer<void> release = Completer<void>();
    onWriteBegin = () {
      writing.complete();
      return release.future;
    };
    final Future<void> ack = pipe.onDelivered('reused', recipientAddr: device);
    await writing.future;
    await store.clear();
    final SendTicket ticket = await enqueue('reused');
    release.complete();
    await ack;

    expect(records(), isEmpty);
    expect(ticket.currentStatus, EventStatus.queued);
    expect(outbound('reused'), hasLength(1));
  });

  test('a clear between acknowledgement IDs leaves a new row queued', () async {
    await enqueue('first');
    final SendTicket second = await enqueue('second');
    await pipe.flush();
    final MockInboundTransport transport = MockInboundTransport();
    addTearDown(transport.dispose);
    final InboundPipe inbound = InboundPipe(
      transport: transport,
      store: store,
      codecs: CodecRegistry(),
      dispatcher: Dispatcher(),
      ackOutbound: pipe,
      clock: clock,
      registry: registry,
    );
    addTearDown(inbound.dispose);
    await store.storeInbound(
      const InboundEntry(
        eventId: 'ack',
        eventName: 'message_ack',
        rawData: '{"acknowledgedEventUuids":["first","second"]}',
        senderAddr: device,
        timestamp: 1000,
      ),
    );
    final List<String> recorded = <String>[];
    SendTicket? replacement;
    onWriteEnd = () async {
      onWriteEnd = null;
      recorded.addAll(records().map((sqlite.Row row) => row['event_id'] as String));
      await store.clear();
      replacement = await enqueue('second');
    };

    await inbound.processQueue();

    expect(recorded, <String>['first']);
    expect(second.currentStatus, EventStatus.sent);
    expect(replacement?.currentStatus, EventStatus.queued);
    expect(outbound('second'), hasLength(1));
    expect(records(), isEmpty);
  });

  test('1,200 acknowledgements leave the send queue empty', () async {
    final List<String> peers = <String>[for (int i = 0; i < 24; i++) 'peer-$i::device'];
    for (int message = 0; message < 50; message++) {
      final Map<String, SendTicket> tickets = await pipe.enqueue(
        type: TestEventTypes.directMessage,
        payload: <String, dynamic>{'text': 'hello'},
        recipients: peers,
        metadata: <String, String>{'chatId': 'chat', 'messageId': 'message-$message'},
      );
      await pipe.flush();
      for (final SendTicket ticket in tickets.values) {
        await pipe.onDelivered(ticket.eventId);
      }
    }
    expect(db.select('SELECT event_id FROM cp_outbound_events'), isEmpty);
    expect(records(), hasLength(1200));
    expect(await store.hasPendingOutbound(), isFalse);

    transport.sentBatches.clear();
    await enqueue('next');
    await pipe.flush();
    expect(transport.sentBatches.single.single.eventId, 'next');
  });

  test('the sweep removes expired records in batches with submitted cleanup disabled', () async {
    const int limit = OutboundPipe.kDefaultSubmittedSweepBatch;
    seedExpiredRecords(limit + 1);
    await enqueue('fresh');
    await pipe.onDelivered('fresh', recipientAddr: device);
    await enqueue('submitted');
    await pipe.flush();
    db.execute("UPDATE cp_outbound_events SET created_at = 1, sent_at = 1 WHERE event_id = 'submitted'");

    final Completer<void> swept = Completer<void>();
    final List<int> remaining = <int>[];
    onWriteBegin = () async {
      remaining.add(records().length);
      if (remaining.length == 2) swept.complete();
    };
    pipe.dispose();
    pipe = makePipe(submittedRetention: Duration.zero)..start();
    await swept.future.timeout(const Duration(seconds: 5));
    // The second pass can still be inside its write hook.
    await Future<void>.delayed(Duration.zero);
    expect(remaining, <int>[limit + 2, 2]);
    expect(records().single['event_id'], 'fresh');
    expect(outbound('submitted'), hasLength(1));
  });

  test('the sweep skips the write hook when all records are fresh', () async {
    await enqueue('fresh');
    await pipe.onDelivered('fresh', recipientAddr: device);
    int writes = 0;
    onWriteBegin = () async => writes++;

    expect(await store.deleteExpiredSentRecords(limit: 500), 0);
    expect(writes, 0);
  });

  test('the sweep skips deletion after shutdown during the write hook', () async {
    seedExpiredRecords(1);
    final Completer<void> writing = Completer<void>();
    final Completer<void> release = Completer<void>();
    final Completer<void> finished = Completer<void>();
    onWriteBegin = () {
      writing.complete();
      return release.future;
    };
    onWriteEnd = () async => finished.complete();

    pipe.start();
    await writing.future.timeout(const Duration(seconds: 5));
    await pipe.shutdown();
    release.complete();
    await finished.future;

    expect(records(), hasLength(1));
  });

  test('the sweep continues sent records without repeating submitted cleanup', () async {
    seedExpiredRecords(OutboundPipe.kDefaultSubmittedSweepBatch + 1);
    int submittedSweeps = 0;
    EventStoreSqlite.onOperationStarted = (String sql, bool write, int id) {
      if (sql == EventStoreSqlite.submittedSweepSql) submittedSweeps++;
    };
    addTearDown(() => EventStoreSqlite.onOperationStarted = null);
    final Completer<void> swept = Completer<void>();
    onWriteEnd = () async {
      if (records().isEmpty) swept.complete();
    };

    pipe.start();
    await swept.future.timeout(const Duration(seconds: 5));
    pipe.stop();

    expect(submittedSweeps, 1);
  });
}
