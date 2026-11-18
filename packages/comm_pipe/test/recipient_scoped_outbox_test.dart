import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:sqlite3/sqlite3.dart' as sqlite;
import 'package:test/test.dart';

import 'fixtures/test_event_types.dart';
import 'helpers.dart';

const String _uuid = '00000000-0000-4000-8000-000000000041';
const String _a = 'human-owner::device-a';
const String _b = 'human-peer::device-b';
const EventType _optOut = EventType(
  'business_optout',
  EventChannel.other,
  batchNode: 'messages.business_optout',
  b64encode: true,
  recipientScopedId: true,
);

class _Codec extends EventCodec {
  int encodes = 0;
  bool rejectEncode = false;

  @override
  Future<String> encode(Map<String, dynamic> payload, {required String recipientId, required EventType type}) async {
    encodes++;
    if (rejectEncode) throw StateError('Recovery must reuse persisted ciphertext');
    return jsonEncode(<String, Object>{'body': payload, 'encrypted_for': recipientId, 'encode': encodes});
  }

  @override
  Future<Map<String, dynamic>> decode(
    String encodedPayload, {
    required String senderId,
    required EventType type,
    String? encryptionType,
  }) async => jsonDecode(encodedPayload) as Map<String, dynamic>;
}

void main() {
  group('recipient-scoped outbox', () {
    late Directory directory;
    late EventStoreSqlite store;
    late CommPipe pipe;
    late _Codec codec;
    late EventTypeRegistry registry;
    late List<Map<String, dynamic>> requests;
    late List<MockInboundTransport> inbounds;
    int ackNumber = 0;
    int nextHttpStatus = 200;
    String disposition = 'accepted';
    Completer<void>? writeDone;

    Future<void> open() async {
      store = await EventStoreSqlite.open(
        dbPath: '${directory.path}/outbox.sqlite',
        clock: SystemClock(),
        registry: registry,
        onWriteEnd: () async {
          final Completer<void>? done = writeDone;
          if (done != null && !done.isCompleted) done.complete();
        },
      );
      final MockInboundTransport inbound = MockInboundTransport();
      inbounds.add(inbound);
      pipe = CommPipe(
        config: CommPipeConfig(defaultCodec: codec, retryCooldown: Duration.zero),
        store: store,
        registry: registry,
        transports: TransportBundle(
          inbound: inbound,
          outbound: HttpBatchOutboundTransport(
            config: HttpBatchOutboundTransportConfig(
              endpoint: Uri.parse('https://unused.invalid/api/v3/batch'),
              registry: registry,
              post: ({required uri, required headers, required body, required timeout}) async {
                requests.add(jsonDecode(body) as Map<String, dynamic>);
                final int status = nextHttpStatus;
                nextHttpStatus = 200;
                return HttpBatchPostResponse(
                  statusCode: status,
                  body: jsonEncode(<String, Object>{
                    'success': status == 200,
                    'timestamp': 42,
                    'events': <String, String>{_uuid: disposition},
                  }),
                );
              },
            ),
          ),
        ),
      );
    }

    Future<Map<String, SendTicket>> enqueue(List<String> recipients, {EventType type = _optOut}) => pipe.send(
      type: type,
      payload: const <String, dynamic>{'connection_id': 'connection', 'at': 1234},
      recipients: recipients,
      eventId: _uuid,
      metadata: const <String, dynamic>{'connection_id': 'connection'},
    );

    List<Map<String, dynamic>> copies(int index) =>
        ((requests[index]['messages'] as Map<String, dynamic>)['business_optout'] as List<dynamic>).cast<Map<String, dynamic>>();

    Future<void> ack(String sender) async {
      await store.storeInbound(
        InboundEntry(
          eventId: 'ack-${ackNumber++}',
          eventName: EventType.commPipeAck.wireValue,
          rawData: jsonEncode(<String, Object>{
            'acknowledgedEventUuids': <String>[_uuid],
          }),
          senderAddr: sender,
          timestamp: 42,
        ),
      );
      await pipe.processInbound();
    }

    setUp(() async {
      directory = await Directory.systemTemp.createTemp('c3-recipient-outbox-');
      registry = EventTypeRegistry(<EventType>[_optOut, TestEventTypes.directMessage]);
      requests = <Map<String, dynamic>>[];
      inbounds = <MockInboundTransport>[];
      codec = _Codec();
      nextHttpStatus = 200;
      disposition = 'accepted';
      writeDone = null;
      await open();
    });

    tearDown(() async {
      pipe.dispose();
      store.close();
      for (final MockInboundTransport inbound in inbounds) {
        inbound.dispose();
      }
      await directory.delete(recursive: true);
    });

    test('shared UUID traverses SQLite and HTTP once per recipient; ACK is sender-bound', () async {
      final List<StatusChangeEvent> changes = <StatusChangeEvent>[];
      final StreamSubscription<StatusChangeEvent> subscription = pipe.onStatusChange().listen(changes.add);
      addTearDown(subscription.cancel);
      final Map<String, SendTicket> tickets = await enqueue(<String>[_a, _b]);
      expect(tickets.values.map((SendTicket ticket) => ticket.eventId), everyElement(_uuid));
      expect(await store.findOutboundDelivery(_uuid, _a), isNotNull);
      expect(await store.findOutboundDelivery(_uuid, _b), isNotNull);
      await pipe.flush();
      expect(requests, hasLength(1));
      expect(copies(0), hasLength(1), reason: 'UUID-only responses cannot distinguish two copies in one batch');
      expect(tickets[_a]!.currentStatus, EventStatus.sent);
      expect(tickets[_b]!.currentStatus, EventStatus.queued);
      await pipe.flush();
      expect(copies(1), hasLength(1));
      expect(copies(0).single['uuid'], _uuid);
      expect(copies(1).single['uuid'], _uuid);
      expect(copies(0).single['to'], _a);
      expect(copies(1).single['to'], _b);
      expect(jsonEncode(requests), isNot(contains('cp-recipient-v1:')));
      await ack('unrelated::device');
      expect(tickets.values.map((SendTicket ticket) => ticket.currentStatus), everyElement(EventStatus.sent));
      await ack(_a);
      expect(tickets[_a]!.currentStatus, EventStatus.delivered);
      expect(tickets[_b]!.currentStatus, EventStatus.sent);
      expect(await store.findOutboundDelivery(_uuid, _a), isNull);
      expect(await store.findOutboundDelivery(_uuid, _b), isNotNull);
      await ack(_a);
      expect(await store.findOutboundDelivery(_uuid, _b), isNotNull);
      await ack(_b);
      expect(tickets[_b]!.currentStatus, EventStatus.delivered);
      expect(await store.hasOutboundEvent(_uuid), isFalse);
      expect(changes.map((StatusChangeEvent e) => e.eventId), everyElement(_uuid));
      expect(
        changes.where((StatusChangeEvent e) => e.status == EventStatus.delivered).map((StatusChangeEvent e) => e.recipientAddr),
        <String>[_a, _b],
      );
    });

    test('restart restores submitted and queued copies without encoding or replacing the UUID', () async {
      await enqueue(<String>[_a, _b]);
      final String ciphertext = (await store.findOutboundDelivery(_uuid, _b))!.encodedPayload;
      await pipe.flush();
      pipe.dispose();
      store.close();
      codec.rejectEncode = true;
      await open();
      final SendTicket a = (await pipe.restoreRecipientTicket(_uuid, _a))!;
      final SendTicket b = (await pipe.restoreRecipientTicket(_uuid, _b))!;
      expect(a.currentStatus, EventStatus.sent);
      expect(b.currentStatus, EventStatus.queued);
      expect(await pipe.restoreRecipientTicket(_uuid, 'foreign::device'), isNull);
      expect(requests, hasLength(1), reason: 'DATA restore does not send');
      await pipe.flush();
      expect(requests, hasLength(2), reason: 'Only the pending copy is sent after reopen');
      expect(copies(1).single['uuid'], _uuid);
      expect(copies(1).single['payload'], ciphertext);
      expect(codec.encodes, 2);
      await ack(_b);
      expect(b.currentStatus, EventStatus.delivered);
      expect(a.currentStatus, EventStatus.sent);
      await ack(_a);
      expect(a.currentStatus, EventStatus.delivered);
    });

    test('retry reuses ciphertext; rejection and attempt counters cannot consume a sibling', () async {
      final Map<String, SendTicket> tickets = await enqueue(<String>[_a, _b]);
      nextHttpStatus = 503;
      await pipe.flush();
      expect((await store.findOutboundDelivery(_uuid, _a))!.sendAttempts, 1);
      expect((await store.findOutboundDelivery(_uuid, _b))!.sendAttempts, 0);
      disposition = 'rejected';
      await pipe.flush();
      expect(copies(1).single, copies(0).single);
      expect(tickets[_a]!.currentStatus, EventStatus.failed);
      expect(tickets[_b]!.currentStatus, EventStatus.queued);
      disposition = 'accepted';
      await pipe.flush();
      expect(copies(2).single['to'], _b);
      expect(tickets[_b]!.currentStatus, EventStatus.sent);
      expect(codec.encodes, 2);
    });

    test('ordinary collisions, duplicate pairs and unapproved fanout still fail before encoding', () async {
      await enqueue(<String>[_a]);
      await expectLater(enqueue(<String>[_a]), throwsStateError);
      await expectLater(enqueue(<String>[_b], type: TestEventTypes.directMessage), throwsStateError);
      await expectLater(enqueue(<String>[_a, _b], type: TestEventTypes.directMessage), throwsArgumentError);
      expect(codec.encodes, 1);
      await enqueue(<String>[_b]);
      expect(codec.encodes, 2);
    });

    test('ordinary row prevents scoped reuse; duplicate recipient lists leave no partial rows', () async {
      await expectLater(enqueue(<String>[_a, _a]), throwsArgumentError);
      expect(await store.hasOutboundEvent(_uuid), isFalse);
      await enqueue(<String>[_a], type: TestEventTypes.directMessage);
      await expectLater(enqueue(<String>[_b]), throwsStateError);
      expect(codec.encodes, 1);
    });

    test('an incapable store rejects shared sends before encoding', () async {
      final MockInboundTransport inbound = MockInboundTransport();
      final CommPipe unsupported = CommPipe(
        config: CommPipeConfig(defaultCodec: codec),
        store: InMemoryEventStore(),
        registry: registry,
        transports: TransportBundle(inbound: inbound, outbound: MockOutboundTransport()),
      );
      try {
        await expectLater(
          unsupported.send(type: _optOut, payload: const <String, dynamic>{}, recipients: <String>[_a, _b], eventId: _uuid),
          throwsUnsupportedError,
        );
        expect(codec.encodes, 0);
        expect(unsupported.getRecipientTicket(_uuid, _a), isNull);
      } finally {
        unsupported.dispose();
        inbound.dispose();
      }
    });

    test('a second SQLite connection cannot overwrite a shared delivery or consume another recipient', () async {
      await enqueue(<String>[_a]);
      final OutboundEntry original = (await store.findOutboundDelivery(_uuid, _a))!;
      final EventStoreSqlite other = await EventStoreSqlite.open(
        dbPath: '${directory.path}/outbox.sqlite',
        clock: SystemClock(),
        registry: registry,
      );
      try {
        await expectLater(other.enqueue(original.copyWith(encodedPayload: 'replacement')), throwsStateError);
        expect((await other.findOutboundDelivery(_uuid, _a))!.encodedPayload, original.encodedPayload);
        await enqueue(<String>[_b]);
        expect(await other.findOutboundDelivery(_uuid, _b), isNotNull);
      } finally {
        other.close();
      }
    });

    test('recipient cancellation leaves another copy queued and recoverable', () async {
      final Map<String, SendTicket> tickets = await enqueue(<String>[_a, _b]);
      writeDone = Completer<void>();
      expect(pipe.cancel(_uuid), isFalse);
      expect(pipe.cancelRecipient(_uuid, _a), isTrue);
      // Wait for SQLite's real write boundary, not a timer or a queue poll.
      await writeDone!.future;
      expect(await store.findOutboundDelivery(_uuid, _a), isNull);
      expect(tickets[_a]!.currentStatus, EventStatus.cancelled);
      expect(tickets[_b]!.currentStatus, EventStatus.queued);
      await pipe.flush();
      expect(copies(0).single['to'], _b);
    });

    test('v13 upgrade preserves ordinary ciphertext and adds nullable recipient identity', () async {
      await enqueue(<String>[_a], type: TestEventTypes.directMessage);
      final OutboundEntry original = (await store.findOutboundDelivery(_uuid, _a))!;
      pipe.dispose();
      store.close();
      final sqlite.Database db = sqlite.sqlite3.open('${directory.path}/outbox.sqlite');
      try {
        db.execute('DROP INDEX idx_cp_outbound_logical_delivery');
        db.execute('ALTER TABLE cp_outbound_events DROP COLUMN logical_event_id');
        db.execute('PRAGMA user_version = 13');
      } finally {
        db.dispose();
      }
      await open();
      final OutboundEntry restored = (await store.findOutboundDelivery(_uuid, _a))!;
      expect(restored.eventId, original.eventId);
      expect(restored.encodedPayload, original.encodedPayload);
      expect(restored.seqno, original.seqno);
      expect(restored.status, original.status);
      expect(restored.logicalEventId, isNull);
      await expectLater(enqueue(<String>[_b]), throwsStateError);
    });
  });
}
