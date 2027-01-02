import 'dart:async';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:test/test.dart';

import 'fixtures/test_event_types.dart';
import 'helpers.dart';

/// AM-4509 (PRD-329) — an event the host's push handler already took (decrypted, stored, acknowledged) must never be decoded
/// again: a second decrypt of a ratchet step that already advanced is a duplicate, and ends in a quarantine.
void main() {
  group('InboundPipe wasHandledElsewhere (AM-4509)', () {
    late _SpyStore store;
    late MockInboundTransport transport;
    late MockOutboundTransport ackTransport;
    late OutboundPipe ackOutbound;
    late CodecRegistry codecs;
    late Dispatcher dispatcher;
    late _CountingCodec codec;
    late List<String> asked;
    late Set<String> handled;
    late InboundPipe pipe;

    InboundPipe buildPipe({Future<bool> Function(String eventId)? probe}) => InboundPipe(
      transport: transport,
      store: store,
      codecs: codecs,
      dispatcher: dispatcher,
      ackOutbound: ackOutbound,
      clock: _Clock(DateTime.utc(2025, 1, 1)),
      registry: kTestEventTypeRegistry,
      wasHandledElsewhere: probe,
    );

    List<OutboundEnvelope> sentAcks() => ackTransport.sentBatches
        .expand((List<OutboundEnvelope> batch) => batch)
        .where((OutboundEnvelope e) => e.type == EventType.commPipeAck.wireValue)
        .toList();

    setUp(() {
      store = _SpyStore();
      transport = MockInboundTransport();
      ackTransport = MockOutboundTransport();
      codecs = CodecRegistry();
      dispatcher = Dispatcher();
      codec = _CountingCodec();
      codecs.register(TestEventTypes.directMessage, codec);
      asked = <String>[];
      handled = <String>{};
      ackOutbound = OutboundPipe(
        store: store,
        transport: ackTransport,
        codecs: codecs,
        statusTracker: StatusTracker(),
        clock: _Clock(DateTime.utc(2025, 1, 1)),
        registry: kTestEventTypeRegistry,
      );
      pipe = buildPipe(
        probe: (String eventId) async {
          asked.add(eventId);
          return handled.contains(eventId);
        },
      );
    });

    tearDown(() {
      pipe.dispose();
      transport.dispose();
    });

    test('an arriving event the host already took is stored without asking, then dropped undecoded and acknowledged again', () async {
      handled.add('taken');
      await pipe.start(processInterval: const Duration(hours: 1));
      final List<Envelope> received = <Envelope>[];
      dispatcher.subscribe(EventChannel.message).listen(received.add);

      transport.emit(const RawInboundEvent(id: 'taken', name: 'direct_message', data: 'cipher', senderAddr: 'peer', timestamp: 1));
      await Future<void>.delayed(const Duration(milliseconds: 400));

      // AM-5356 — it lies in the store, still encrypted, until the pass that takes it up has asked the host.
      expect(store.stagedIds, contains('taken'));
      expect(asked, <String>['taken'], reason: 'once, by that pass');
      expect(store.inbound, isEmpty);
      expect(codec.decodes, isEmpty, reason: 'never decoded');
      expect(received, isEmpty);
      expect(transport.acceptedEvents.map((RawInboundEvent e) => e.id), <String>[
        'taken',
      ], reason: 'the transport receipt is still confirmed');
      expect(await store.isDuplicate('taken'), isTrue, reason: 'recorded, so a redelivery is recognised');
      final List<OutboundEnvelope> acks = sentAcks();
      expect(acks, hasLength(1), reason: 'the host acknowledged it too, but an ACK that failed there would leave the server redelivering');
      expect(acks.single.recipientAddr, 'peer');
    });

    test('a redelivery of a retired event is recognised without asking the host again', () async {
      handled.add('taken');
      await pipe.start(processInterval: const Duration(hours: 1));

      transport.emit(const RawInboundEvent(id: 'taken', name: 'direct_message', data: 'cipher', senderAddr: 'peer', timestamp: 1));
      await Future<void>.delayed(const Duration(milliseconds: 400));
      transport.emit(const RawInboundEvent(id: 'taken', name: 'direct_message', data: 'cipher', senderAddr: 'peer', timestamp: 1));
      await Future<void>.delayed(const Duration(milliseconds: 400));

      expect(asked, <String>['taken'], reason: 'the second delivery is a plain duplicate');
      expect(store.inbound, isEmpty);
    });

    test('a row staged before the host took the event is dropped undecoded when it is processed', () async {
      store.inbound.add(
        const InboundEntry(eventId: 'late', eventName: 'direct_message', rawData: 'cipher', senderAddr: 'peer', timestamp: 1),
      );
      handled.add('late');
      final List<Envelope> received = <Envelope>[];
      dispatcher.subscribe(EventChannel.message).listen(received.add);

      await pipe.processQueue();
      await Future<void>.delayed(const Duration(milliseconds: 30));
      await pipe.processQueue(); // the sweep of the pass before

      expect(codec.decodes, isEmpty);
      expect(received, isEmpty);
      expect(store.inbound, isEmpty, reason: 'the row is retired, not kept for a retry');
      expect(await store.isDuplicate('late'), isTrue);
      expect(sentAcks(), hasLength(1));
    });

    test('an event the host did not take is processed as before', () async {
      store.inbound.add(
        const InboundEntry(eventId: 'fresh', eventName: 'direct_message', rawData: 'cipher', senderAddr: 'peer', timestamp: 1),
      );
      final List<Envelope> received = <Envelope>[];
      dispatcher.subscribe(EventChannel.message).listen(received.add);

      await pipe.processQueue();
      await waitUntil(() => received.any((Envelope e) => e.id == 'fresh'));
      await pumpEventQueue();

      expect(asked, <String>['fresh']);
      expect(codec.decodes, hasLength(1));
      expect(received.map((Envelope e) => e.id), <String>['fresh']);
    });

    test('a probe that throws says nothing: the event stays, and the next pass asks again', () async {
      pipe.dispose();
      bool isLocked = true;
      pipe = buildPipe(probe: (String eventId) async => isLocked ? throw StateError('database is locked') : false);
      store.inbound.add(
        const InboundEntry(eventId: 'e1', eventName: 'direct_message', rawData: 'cipher', senderAddr: 'peer', timestamp: 1),
      );
      final List<Envelope> received = <Envelope>[];
      dispatcher.subscribe(EventChannel.message).listen(received.add);

      await pipe.processQueue();
      await Future<void>.delayed(const Duration(milliseconds: 30));

      expect(codec.decodes, isEmpty);
      expect(store.inbound.single.status, InboundEntryStatus.pending);

      isLocked = false;
      await pipe.processQueue();
      await waitUntil(() => received.any((Envelope e) => e.id == 'e1'));
      await pumpEventQueue();

      expect(codec.decodes, hasLength(1));
      expect(received.map((Envelope e) => e.id), <String>['e1']);
    });

    test('without a probe nothing is asked and the behaviour is unchanged', () async {
      pipe.dispose();
      pipe = buildPipe();
      store.inbound.add(
        const InboundEntry(eventId: 'e1', eventName: 'direct_message', rawData: 'cipher', senderAddr: 'peer', timestamp: 1),
      );
      final List<Envelope> received = <Envelope>[];
      dispatcher.subscribe(EventChannel.message).listen(received.add);

      await pipe.processQueue();
      await waitUntil(() => received.any((Envelope e) => e.id == 'e1'));
      await pumpEventQueue();

      expect(received.map((Envelope e) => e.id), <String>['e1']);
      expect(asked, isEmpty);
    });
  });
}

/// Remembers every event id written to the inbound store, even one that is retired a moment later.
final class _SpyStore extends InMemoryEventStore {
  final List<String> stagedIds = <String>[];

  @override
  Future<void> storeInbound(InboundEntry entry) {
    stagedIds.add(entry.eventId);
    return super.storeInbound(entry);
  }

  @override
  Future<void> storeInboundRecordingProcessed(InboundEntry entry) {
    stagedIds.add(entry.eventId);
    return super.storeInboundRecordingProcessed(entry);
  }
}

/// Records the sender of every payload it decodes, and returns an empty payload.
final class _CountingCodec implements EventCodec {
  final List<String> decodes = <String>[];

  @override
  Future<String> encode(Map<String, dynamic> payload, {required String recipientId, required EventType type}) async => '{}';

  @override
  Future<Map<String, dynamic>> decode(
    String encodedPayload, {
    required String senderId,
    required EventType type,
    String? encryptionType,
  }) async {
    decodes.add(senderId);
    return <String, dynamic>{};
  }
}

final class _Clock implements Clock {
  _Clock(this._now);

  final DateTime _now;

  @override
  Future<DateTime> now() async => _now;
}
