import 'dart:async';
import 'dart:convert';

import 'package:comm_pipe/comm_pipe.dart';
import 'fixtures/test_event_types.dart';
import 'package:test/test.dart';

import 'helpers.dart';

/// AM-4279 — a store whose `requeueInFlight` waits, to hold [InboundPipe.start]
/// between clearing its stop flag and subscribing to the fetch stream.
class _HeldRequeueStore extends InMemoryEventStore {
  _HeldRequeueStore({super.clock});

  final Completer<void> requeueEntered = Completer<void>();
  final Completer<void> releaseRequeue = Completer<void>();

  @override
  Future<int> requeueInFlight() async {
    if (!requeueEntered.isCompleted) requeueEntered.complete();
    await releaseRequeue.future;
    return super.requeueInFlight();
  }
}

/// Waits for [count] events, however long this machine takes over them. What is still missing after ten seconds doesn't come any more,
/// and the caller's own check says how many there were.
Future<void> _untilReceived(List<Envelope> received, int count) async {
  for (final Stopwatch watch = Stopwatch()..start(); received.length < count && watch.elapsed < const Duration(seconds: 10);) {
    await Future<void>.delayed(const Duration(milliseconds: 5));
  }
}

void main() {
  group('InboundPipe', () {
    late InMemoryEventStore store;
    late MockInboundTransport transport;
    late MockOutboundTransport ackTransport;
    late OutboundPipe ackOutbound;
    late CodecRegistry codecs;
    late Dispatcher dispatcher;
    late InboundPipe pipe;
    late _MutableClock clock;

    setUp(() {
      store = InMemoryEventStore();
      transport = MockInboundTransport();
      ackTransport = MockOutboundTransport();
      codecs = CodecRegistry();
      dispatcher = Dispatcher();
      clock = _MutableClock(DateTime.utc(2025, 1, 1, 0, 0, 0));
      ackOutbound = OutboundPipe(
        store: store,
        transport: ackTransport,
        codecs: codecs,
        statusTracker: StatusTracker(),
        clock: clock,
        registry: kTestEventTypeRegistry,
      );
      pipe = InboundPipe(
        transport: transport,
        store: store,
        codecs: codecs,
        dispatcher: dispatcher,
        ackOutbound: ackOutbound,
        clock: clock,
        registry: kTestEventTypeRegistry,
        // The next pass sweeps, without the second a row is given (AM-5355 has its own tests).
        handOverGrace: Duration.zero,
      );
    });

    tearDown(() {
      pipe.dispose();
      transport.dispose();
    });

    group('checked queue settlement (AM-3234)', () {
      test('unsupported store is refused without legacy mutation or ACK', () async {
        store.inbound.add(
          const InboundEntry(
            eventId: 'checked',
            eventName: 'direct_message',
            rawData: '{}',
            senderAddr: 'peer',
            timestamp: 1,
            status: InboundEntryStatus.processing,
          ),
        );
        await expectLater(pipe.confirmCommittedChecked('checked'), throwsUnsupportedError);
        expect(await store.isDuplicate('checked'), isFalse);
        expect(store.inbound, hasLength(1));
        expect(store.outbound, isEmpty);
        await pipe.confirmCommitted('checked');
        expect(store.inbound, isEmpty, reason: 'legacy confirmation is still available');
      });

      test('checked results and errors propagate without dispatch or ACK', () async {
        final _CheckedSettlementStore checkedStore = _CheckedSettlementStore();
        final InboundPipe checkedPipe = InboundPipe(
          transport: transport,
          store: checkedStore,
          codecs: codecs,
          dispatcher: dispatcher,
          ackOutbound: ackOutbound,
          clock: clock,
          registry: kTestEventTypeRegistry,
        );
        addTearDown(checkedPipe.dispose);
        for (final InboundQueueSettlementResult result in InboundQueueSettlementResult.values) {
          checkedStore.result = result;
          expect(await checkedPipe.confirmCommittedChecked('checked'), result);
          expect(checkedStore.lastId, 'checked');
        }
        checkedStore.failure = const InboundQueueSettlementFailed();
        await expectLater(checkedPipe.confirmCommittedChecked('checked'), throwsA(same(checkedStore.failure)));
        expect(store.outbound, isEmpty);
      });
    });

    // ── Raw event ingestion ─────────────────────────────────────────

    test('raw event is stored on arrival', () async {
      await pipe.start(processInterval: const Duration(hours: 1));

      transport.emit(const RawInboundEvent(id: 'e1', name: 'direct_message', data: '{"text":"hello"}', senderAddr: 's1', timestamp: 1000));

      await Future<void>.delayed(const Duration(milliseconds: 50));
      expect(store.inbound.length, 1);
      expect(store.inbound.first.eventId, 'e1');
      expect(transport.acceptedEvents.map((RawInboundEvent event) => event.id), <String>['e1']);
    });

    test('a transport receipt failure does not strand the durable comm_pipe row', () async {
      await pipe.start(processInterval: const Duration(hours: 1));
      transport.confirmAcceptedError = StateError('native bridge unavailable');
      final List<Envelope> received = <Envelope>[];
      dispatcher.subscribe(EventChannel.message).listen(received.add);

      transport.emit(
        const RawInboundEvent(id: 'receipt-failure', name: 'direct_message', data: '{"text":"hello"}', senderAddr: 's1', timestamp: 1000),
      );
      await Future<void>.delayed(const Duration(milliseconds: 50));
      await pipe.processQueue();
      await Future<void>.delayed(const Duration(milliseconds: 20));

      expect(received.where((Envelope event) => event.id == 'receipt-failure'), hasLength(1));
      expect(transport.acceptedEvents, isEmpty);
    });

    test('duplicate raw events are not stored twice', () async {
      await pipe.start(processInterval: const Duration(hours: 1));

      const event = RawInboundEvent(id: 'dup1', name: 'direct_message', data: '{}', senderAddr: 's1', timestamp: 1000);

      transport.emit(event);
      await Future<void>.delayed(const Duration(milliseconds: 30));
      transport.emit(event);
      await Future<void>.delayed(const Duration(milliseconds: 30));

      expect(store.inbound.length, 1);
      expect(
        transport.acceptedEvents.map((RawInboundEvent event) => event.id),
        <String>['dup1', 'dup1'],
        reason: 'a journal may release both the stored frame and an already-accounted-for redelivery',
      );
    });

    test('a duplicate raw event is deduped at ingest and delivered only once', () async {
      await pipe.start(processInterval: const Duration(hours: 1));

      const event = RawInboundEvent(id: 'dup_ack1', name: 'direct_message', data: '{}', senderAddr: 's1', timestamp: 1000);
      final received = <Envelope>[];
      dispatcher.subscribe(EventChannel.message).listen(received.add);

      transport.emit(event);
      await Future<void>.delayed(const Duration(milliseconds: 30));
      transport.emit(event); // byte-identical redelivery
      await Future<void>.delayed(const Duration(milliseconds: 30));

      // PRD-235 IT-2a — drain deterministically. Whether the start-time backlog
      // drain or this explicit pass delivers it, the event is delivered EXACTLY
      // once: the duplicate was dropped at ingest (dedup), never producing a
      // second delivery. (The old assertion relied on no drain running within
      // 60 ms, which the durable-inbound clock reads made non-deterministic.)
      await pipe.processQueue();
      await Future<void>.delayed(const Duration(milliseconds: 20));

      expect(received.where((Envelope e) => e.id == 'dup_ack1'), hasLength(1), reason: 'duplicate dropped at ingest → single delivery');
    });

    test('isBusy flag is preserved through storage', () async {
      await pipe.start(processInterval: const Duration(hours: 1));

      transport.emit(
        const RawInboundEvent(id: 'busy1', name: 'incoming_call', data: '{}', senderAddr: 's1', timestamp: 1000, isBusy: true),
      );

      await Future<void>.delayed(const Duration(milliseconds: 30));
      expect(store.inbound.first.isBusy, isTrue);
    });

    // ── Queue processing ─────────────────────────────────────────────

    test('processQueue decodes and dispatches stored events', () async {
      store.inbound.add(
        const InboundEntry(eventId: 'e1', eventName: 'direct_message', rawData: '{"text":"decoded"}', senderAddr: 's1', timestamp: 1000),
      );

      final received = <Envelope>[];
      dispatcher.subscribe(EventChannel.message).listen(received.add);

      await pipe.processQueue();
      await Future<void>.delayed(const Duration(milliseconds: 20));

      expect(received.length, 1);
      expect(received.first.id, 'e1');
      expect(received.first.payload['text'], 'decoded');
      expect(received.first.sender, 's1');
      expect(received.first.timestamp, 1000);
    });

    test('processQueue marks entries as processed', () async {
      store.inbound.add(
        const InboundEntry(eventId: 'e1', eventName: 'direct_message', rawData: '{"text":"ok"}', senderAddr: 's1', timestamp: 1000),
      );

      // PRD-224 C2 — two-phase completion: the dispatched row is RETAINED
      // (no longer pending) for one pass as the crash-recovery grace window,
      // then removed by the next pass's sweep.
      await pipe.processQueue();
      expect(store.inbound, hasLength(1));
      expect(store.inbound.single.status, isNot(InboundEntryStatus.pending));

      await pipe.processQueue();
      expect(store.inbound, isEmpty);
    });

    test('processQueue quarantines (keeps) an unknown event type instead of deleting', () async {
      store.inbound.add(
        const InboundEntry(eventId: 'e1', eventName: 'totally_unknown_event', rawData: '{}', senderAddr: 's1', timestamp: 1000),
      );

      final received = <Envelope>[];
      dispatcher.subscribe(EventChannel.message).listen(received.add);

      await pipe.processQueue();
      await Future<void>.delayed(const Duration(milliseconds: 30));

      expect(received, isEmpty);
      // PRD-235 IT-2a — an unknown type is quarantined (kept), not hard-deleted:
      // a future app version may be able to handle it.
      expect(store.inbound, hasLength(1));
      expect(store.inbound.single.status, InboundEntryStatus.failed);
      expect(store.inbound.single.lastError, contains('unknown-event-type'));

      final ackEvents = ackTransport.sentBatches
          .expand((batch) => batch)
          .where((event) => event.type == EventType.commPipeAck.wireValue)
          .toList();
      expect(ackEvents, isEmpty);
    });

    test('processQueue drops a Pusher transport control frame (never quarantines it)', () async {
      store.inbound.add(
        const InboundEntry(eventId: 'e1', eventName: 'pusher:subscription_succeeded', rawData: '{}', senderAddr: 's1', timestamp: 1000),
      );

      final received = <Envelope>[];
      dispatcher.subscribe(EventChannel.message).listen(received.add);

      await pipe.processQueue();
      await Future<void>.delayed(const Duration(milliseconds: 30));

      expect(received, isEmpty);
      // PRD-235 IT-2a follow-up — a transport control frame (Pusher's `pusher:` /
      // `pusher_internal:` namespace) is dropped (markProcessed → removed), NOT
      // quarantined: it is never an app event, so keeping it would leak a row into
      // cp_inbound_events forever (stalling the live-integration COUNT(*)==0 drain).
      expect(store.inbound, isEmpty, reason: 'pusher control frame must be dropped, not kept/quarantined');

      final ackEvents = ackTransport.sentBatches
          .expand((batch) => batch)
          .where((event) => event.type == EventType.commPipeAck.wireValue)
          .toList();
      expect(ackEvents, isEmpty);
    });

    test('processQueue retries (keeps) a transient decode error instead of deleting', () async {
      final brokenCodec = _ThrowingCodec();
      codecs.register(TestEventTypes.directMessage, brokenCodec);

      store.inbound.add(
        const InboundEntry(eventId: 'e1', eventName: 'direct_message', rawData: 'not-json', senderAddr: 's1', timestamp: 1000),
      );

      await pipe.processQueue();

      // PRD-235 IT-2a — an unexpected decode error is retried with backoff, not
      // hard-deleted: the row is kept PENDING with an incremented attempt count
      // and a future retry time.
      expect(store.inbound, hasLength(1));
      expect(store.inbound.single.status, InboundEntryStatus.pending);
      expect(store.inbound.single.attempts, 1);
      expect(store.inbound.single.nextAttemptAt, isNotNull);
    });

    test('processQueue quarantines (keeps) a DecodeRejectedException without dispatch', () async {
      final rejectionCodec = _RejectionCodec();
      codecs.register(TestEventTypes.directMessage, rejectionCodec);

      store.inbound.add(
        const InboundEntry(eventId: 'e1', eventName: 'direct_message', rawData: '{"forged":true}', senderAddr: 's1', timestamp: 1000),
      );

      final List<Envelope> received = <Envelope>[];
      dispatcher.subscribe(EventChannel.message).listen(received.add);

      await pipe.processQueue();

      expect(received, isEmpty);
      // PRD-235 IT-2a — a genuine protocol rejection is quarantined (kept for
      // forensics, TTL-swept), not hard-deleted.
      expect(store.inbound, hasLength(1));
      expect(store.inbound.single.status, InboundEntryStatus.failed);
      expect(store.inbound.single.lastError, contains('decode-rejected'));
    });

    test('PRD-235 IT-2a: a retryable decrypt failure keeps the row PENDING with an incremented attempt', () async {
      codecs.register(TestEventTypes.directMessage, _DecryptFailureCodec(InboundRetryClass.retryable));
      store.inbound.add(const InboundEntry(eventId: 'e1', eventName: 'direct_message', rawData: 'x', senderAddr: 's1', timestamp: 1000));

      await pipe.processQueue();

      expect(store.inbound.single.status, InboundEntryStatus.pending);
      expect(store.inbound.single.attempts, 1);
      expect(store.inbound.single.nextAttemptAt, isNotNull);
    });

    test('PRD-235 IT-2a: a quarantine/duplicate decrypt failure keeps the row as FAILED (never deleted)', () async {
      for (final InboundRetryClass cls in <InboundRetryClass>[InboundRetryClass.quarantine, InboundRetryClass.duplicate]) {
        store.inbound.clear();
        codecs.register(TestEventTypes.directMessage, _DecryptFailureCodec(cls));
        store.inbound.add(InboundEntry(eventId: 'e_$cls', eventName: 'direct_message', rawData: 'x', senderAddr: 's1', timestamp: 1000));

        await pipe.processQueue();

        expect(store.inbound, hasLength(1), reason: '$cls must not delete the ciphertext');
        expect(store.inbound.single.status, InboundEntryStatus.failed);
        expect(store.inbound.single.lastError, contains(cls.name));
      }
    });

    test('AM-5073: a deferred row stays PENDING past the retry cap and is quarantined only after the TTL', () async {
      codecs.register(TestEventTypes.directMessage, _DecryptFailureCodec(InboundRetryClass.deferred));
      final int receivedAt = (await clock.now()).millisecondsSinceEpoch;
      store.inbound.add(InboundEntry(eventId: 'e1', eventName: 'direct_message', rawData: 'x', senderAddr: 's1', timestamp: receivedAt));

      for (int i = 0; i < 20; i++) {
        await pipe.processQueue();
        clock.advance(const Duration(minutes: 10));
      }
      expect(store.inbound.single.status, InboundEntryStatus.pending);
      expect(store.inbound.single.attempts, lessThan(8));

      clock.advance(const Duration(days: 8));
      await pipe.processQueue();
      // Given up: quarantined, or already swept by the TTL sweep of the same pass.
      expect(store.inbound.where((InboundEntry e) => e.status == InboundEntryStatus.pending), isEmpty);
    });

    test('PRD-235 IT-2a: a retryable row is held back until next_attempt_at, then re-selected', () async {
      codecs.register(TestEventTypes.directMessage, _DecryptFailureCodec(InboundRetryClass.retryable));
      store.inbound.add(const InboundEntry(eventId: 'e1', eventName: 'direct_message', rawData: 'x', senderAddr: 's1', timestamp: 1000));

      await pipe.processQueue();
      expect(store.inbound.single.attempts, 1);

      // Immediately re-draining does NOT re-attempt — the backoff has not elapsed.
      await pipe.processQueue();
      expect(store.inbound.single.attempts, 1, reason: 'still backing off — not re-selected');

      // Advance past the backoff → the row is re-selected and re-attempted.
      clock.advance(const Duration(minutes: 10));
      await pipe.processQueue();
      expect(store.inbound.single.attempts, 2, reason: 're-selected once next_attempt_at elapsed');
    });

    test('PRD-235 IT-2a: a retryable row is quarantined once attempts are exhausted (never deleted)', () async {
      codecs.register(TestEventTypes.directMessage, _DecryptFailureCodec(InboundRetryClass.retryable));
      store.inbound.add(const InboundEntry(eventId: 'e1', eventName: 'direct_message', rawData: 'x', senderAddr: 's1', timestamp: 1000));

      // Drain repeatedly, advancing past each backoff, until the attempt cap
      // converts the retry into a quarantine.
      for (int i = 0; i < 12; i++) {
        await pipe.processQueue();
        if (store.inbound.single.status == InboundEntryStatus.failed) break;
        clock.advance(const Duration(minutes: 10));
      }

      expect(store.inbound, hasLength(1), reason: 'the ciphertext is kept (quarantined), never deleted');
      expect(store.inbound.single.status, InboundEntryStatus.failed);
      expect(store.inbound.single.lastError, contains('retries-exhausted'));
    });

    test('processQueue is re-entrant safe (guard flag)', () async {
      for (var i = 0; i < 5; i++) {
        store.inbound.add(
          InboundEntry(eventId: 'e$i', eventName: 'direct_message', rawData: '{"i":$i}', senderAddr: 's1', timestamp: i * 1000),
        );
      }

      final received = <Envelope>[];
      dispatcher.subscribe(EventChannel.message).listen(received.add);

      final f1 = pipe.processQueue();
      final f2 = pipe.processQueue();
      await Future.wait([f1, f2]);
      await Future<void>.delayed(const Duration(milliseconds: 20));

      expect(received.length, 5);
    });

    test('processQueue handles limit correctly', () async {
      for (var i = 0; i < 150; i++) {
        store.inbound.add(InboundEntry(eventId: 'e$i', eventName: 'direct_message', rawData: '{"i":$i}', senderAddr: 's1', timestamp: i));
      }

      // First pass claims one 100-row batch; the dispatched rows stay in the
      // store (PRD-224 C2 grace window) alongside the 50 still-pending ones.
      await pipe.processQueue();
      expect(store.inbound.where((e) => e.status == InboundEntryStatus.pending).length, 50);

      // Second pass sweeps the 100 dispatched rows and claims the last 50.
      await pipe.processQueue();
      expect(store.inbound.where((e) => e.status == InboundEntryStatus.pending), isEmpty);
      expect(store.inbound.length, 50);

      // Third pass sweeps the remainder.
      await pipe.processQueue();
      expect(store.inbound, isEmpty);
    });

    // ── ACK sending ──────────────────────────────────────────────────

    test('processQueue sends outbound message_ack for processed events', () async {
      store.inbound.add(
        const InboundEntry(
          eventId: 'ack1',
          eventName: 'direct_message',
          rawData: '{"text":"ack me"}',
          senderAddr: 'sender1',
          timestamp: 1000,
        ),
      );

      final received = <Envelope>[];
      dispatcher.subscribe(EventChannel.message).listen(received.add);

      await pipe.processQueue();
      await Future<void>.delayed(const Duration(milliseconds: 30));

      expect(received.length, 1);
      expect(ackTransport.sentBatches, isNotEmpty);
      final ackEvents = ackTransport.sentBatches
          .expand((batch) => batch)
          .where((event) => event.type == EventType.commPipeAck.wireValue)
          .toList();
      expect(ackEvents, isNotEmpty);
      expect(ackEvents.first.recipientAddr, 'sender1');
    });

    test('inbound message_ack does not generate ack send', () async {
      store.inbound.add(
        const InboundEntry(
          eventId: 'ack_in_1',
          eventName: 'message_ack',
          rawData: '{"acknowledgedEventUuids":["out1"]}',
          senderAddr: 'sender1',
          timestamp: 1000,
        ),
      );

      await pipe.processQueue();
      await Future<void>.delayed(const Duration(milliseconds: 30));

      final ackEvents = ackTransport.sentBatches
          .expand((batch) => batch)
          .where((event) => event.type == EventType.commPipeAck.wireValue)
          .toList();
      expect(ackEvents, isEmpty);
    });

    test('inbound message_ack marks referenced outbound events delivered', () async {
      final Map<String, SendTicket> tickets = await ackOutbound.enqueue(
        type: TestEventTypes.directMessage,
        payload: const <String, dynamic>{'text': 'hello'},
        recipients: const <String>['sender1'],
      );
      final SendTicket ticket = tickets['sender1']!;

      store.inbound.add(
        InboundEntry(
          eventId: 'ack_in_2',
          eventName: 'message_ack',
          rawData: '{"acknowledgedEventUuids":["${ticket.eventId}"]}',
          senderAddr: 'sender1',
          timestamp: 1000,
        ),
      );

      await pipe.processQueue();
      await Future<void>.delayed(const Duration(milliseconds: 30));

      expect(store.outbound.where((e) => e.eventId == ticket.eventId), isEmpty);
    });

    test('inbound message_ack removes only acknowledged eventId in multi-recipient send', () async {
      final Map<String, SendTicket> tickets = await ackOutbound.enqueue(
        type: TestEventTypes.directMessage,
        payload: const <String, dynamic>{'text': 'group-message'},
        recipients: const <String>['sender1', 'sender2'],
      );
      final SendTicket sender1Ticket = tickets['sender1']!;
      final SendTicket sender2Ticket = tickets['sender2']!;

      await ackOutbound.flush();
      expect(sender1Ticket.currentStatus, EventStatus.sent);
      expect(sender2Ticket.currentStatus, EventStatus.sent);

      store.inbound.add(
        InboundEntry(
          eventId: 'ack_in_2b',
          eventName: 'message_ack',
          rawData: '{"acknowledgedEventUuids":["${sender1Ticket.eventId}"]}',
          senderAddr: 'sender1',
          timestamp: 1000,
        ),
      );

      await pipe.processQueue();
      await Future<void>.delayed(const Duration(milliseconds: 30));

      expect(sender1Ticket.currentStatus, EventStatus.delivered);
      expect(store.outbound.where((e) => e.eventId == sender1Ticket.eventId), isEmpty);

      expect(sender2Ticket.currentStatus, EventStatus.sent);
      expect(store.outbound.where((e) => e.eventId == sender2Ticket.eventId), isNotEmpty);
    });

    test('inbound message_ack with unknown ids does not remove other outbound entries', () async {
      store.outbound.add(
        const OutboundEntry(
          eventId: 'out_existing',
          type: TestEventTypes.directMessage,
          recipientAddr: 'sender1',
          encodedPayload: '{}',
          createdAt: 1,
          status: EventStatus.sent,
        ),
      );

      store.inbound.add(
        const InboundEntry(
          eventId: 'ack_in_3',
          eventName: 'message_ack',
          rawData: '{"acknowledgedEventUuids":["out_missing"]}',
          senderAddr: 'sender1',
          timestamp: 1000,
        ),
      );

      await pipe.processQueue();
      await Future<void>.delayed(const Duration(milliseconds: 30));

      expect(store.outbound.where((e) => e.eventId == 'out_existing').length, 1);
    });

    test('inbound message_ack removes persisted outbound entry even when not tracked in memory', () async {
      store.outbound.add(
        const OutboundEntry(
          eventId: 'out_persisted_only',
          type: TestEventTypes.directMessage,
          recipientAddr: 'sender1',
          encodedPayload: '{}',
          createdAt: 1,
          status: EventStatus.sent,
        ),
      );

      store.inbound.add(
        const InboundEntry(
          eventId: 'ack_in_4',
          eventName: 'message_ack',
          rawData: '{"acknowledgedEventUuids":["out_persisted_only"]}',
          senderAddr: 'sender1',
          timestamp: 1000,
        ),
      );

      await pipe.processQueue();
      await Future<void>.delayed(const Duration(milliseconds: 30));

      expect(store.outbound.where((e) => e.eventId == 'out_persisted_only'), isEmpty);
    });

    // ── Subscribe ────────────────────────────────────────────────────

    test('subscribe filters by channel', () async {
      final msgEvents = <Envelope>[];
      final callEvents = <Envelope>[];
      pipe.subscribe(EventChannel.message).listen(msgEvents.add);
      pipe.subscribe(EventChannel.call).listen(callEvents.add);

      store.inbound.addAll([
        const InboundEntry(eventId: 'e1', eventName: 'direct_message', rawData: '{}', senderAddr: 's1', timestamp: 1000),
        const InboundEntry(eventId: 'e2', eventName: 'incoming_call', rawData: '{}', senderAddr: 's1', timestamp: 1001),
      ]);

      await pipe.processQueue();
      await Future<void>.delayed(const Duration(milliseconds: 20));

      expect(msgEvents.length, 1);
      expect(callEvents.length, 1);
      expect(msgEvents.first.type, TestEventTypes.directMessage);
      expect(callEvents.first.type, TestEventTypes.incomingCall);
    });

    test('subscribe filters by specific types', () async {
      final locationOnly = <Envelope>[];
      pipe.subscribe(EventChannel.message, types: {TestEventTypes.locationMessage}).listen(locationOnly.add);

      store.inbound.addAll([
        const InboundEntry(eventId: 'e1', eventName: 'direct_message', rawData: '{}', senderAddr: 's1', timestamp: 1000),
        const InboundEntry(eventId: 'e2', eventName: 'location_message', rawData: '{"lat":1}', senderAddr: 's1', timestamp: 1001),
      ]);

      await pipe.processQueue();
      await Future<void>.delayed(const Duration(milliseconds: 20));

      expect(locationOnly.length, 1);
      expect(locationOnly.first.type, TestEventTypes.locationMessage);
    });

    // ── Start / Stop ─────────────────────────────────────────────────

    test('stop cancels transport subscription', () async {
      await pipe.start(processInterval: const Duration(hours: 1));
      pipe.stop();

      transport.emit(const RawInboundEvent(id: 'late', name: 'direct_message', data: '{}', senderAddr: 's1', timestamp: 9999));

      await Future<void>.delayed(const Duration(milliseconds: 30));
      expect(store.inbound, isEmpty);
    });

    // ── Inbound seqno validation ────────────────────────────────────

    test('processQueue validates seqno for encrypted events in sequence', () async {
      store.inbound.addAll(const <InboundEntry>[
        InboundEntry(eventId: 'e1', eventName: 'direct_message', rawData: '{}', senderAddr: 's1', timestamp: 1000, seqno: 1),
        InboundEntry(eventId: 'e2', eventName: 'direct_message', rawData: '{}', senderAddr: 's1', timestamp: 1001, seqno: 2),
      ]);

      final List<String> logLines = <String>[];
      pipe = InboundPipe(
        transport: transport,
        store: store,
        codecs: codecs,
        dispatcher: dispatcher,
        ackOutbound: ackOutbound,
        clock: clock,
        registry: kTestEventTypeRegistry,
        onLog: (_, String msg) => logLines.add(msg),
      );

      await pipe.processQueue();

      expect(logLines.where((String l) => l.contains('seqno out of sequence')), isEmpty);
      expect(await store.getLastInboundSeqno('s1'), 2);
    });

    test('processQueue logs a warning (not error) for out-of-sequence seqno', () async {
      store.inbound.addAll(const <InboundEntry>[
        InboundEntry(eventId: 'e1', eventName: 'direct_message', rawData: '{}', senderAddr: 's1', timestamp: 1000, seqno: 1),
        InboundEntry(eventId: 'e3', eventName: 'direct_message', rawData: '{}', senderAddr: 's1', timestamp: 1002, seqno: 3),
      ]);

      int outOfSeqCount = 0;
      LogLevel? outOfSeqLevel;
      pipe = InboundPipe(
        transport: transport,
        store: store,
        codecs: codecs,
        dispatcher: dispatcher,
        ackOutbound: ackOutbound,
        clock: clock,
        registry: kTestEventTypeRegistry,
        onLog: (LogLevel level, String msg) {
          if (msg.contains('seqno out of sequence')) {
            outOfSeqCount++;
            outOfSeqLevel = level;
          }
        },
      );

      await pipe.processQueue();

      expect(outOfSeqCount, 1);
      // PRD-235B — a benign reorder/redelivery must be WARN, not ERROR, so a
      // genuine terminal loss stays the only escalated error on the fleet.
      expect(outOfSeqLevel, LogLevel.warn);
      expect(await store.getLastInboundSeqno('s1'), 3);
    });

    test('processQueue skips seqno validation for non-encrypted events', () async {
      store.inbound.add(
        const InboundEntry(
          eventId: 'e1',
          eventName: 'message_ack',
          rawData: '{"acknowledgedEventUuids":[]}',
          senderAddr: 's1',
          timestamp: 1000,
          seqno: 99,
        ),
      );

      final List<String> logLines = <String>[];
      pipe = InboundPipe(
        transport: transport,
        store: store,
        codecs: codecs,
        dispatcher: dispatcher,
        ackOutbound: ackOutbound,
        clock: clock,
        registry: kTestEventTypeRegistry,
        onLog: (_, String msg) => logLines.add(msg),
      );

      await pipe.processQueue();

      expect(logLines.where((String l) => l.contains('seqno out of sequence')), isEmpty);
      expect(await store.getLastInboundSeqno('s1'), 0);
    });

    test('processQueue skips seqno validation when seqno is null', () async {
      store.inbound.add(const InboundEntry(eventId: 'e1', eventName: 'direct_message', rawData: '{}', senderAddr: 's1', timestamp: 1000));

      final List<String> logLines = <String>[];
      pipe = InboundPipe(
        transport: transport,
        store: store,
        codecs: codecs,
        dispatcher: dispatcher,
        ackOutbound: ackOutbound,
        clock: clock,
        registry: kTestEventTypeRegistry,
        onLog: (_, String msg) => logLines.add(msg),
      );

      await pipe.processQueue();

      expect(logLines.where((String l) => l.contains('seqno out of sequence')), isEmpty);
      expect(await store.getLastInboundSeqno('s1'), 0);
    });

    test('processQueue validates seqno independently per sender', () async {
      store.inbound.addAll(const <InboundEntry>[
        InboundEntry(eventId: 'a1', eventName: 'direct_message', rawData: '{}', senderAddr: 'alice', timestamp: 1000, seqno: 1),
        InboundEntry(eventId: 'b1', eventName: 'direct_message', rawData: '{}', senderAddr: 'bob', timestamp: 1001, seqno: 1),
        InboundEntry(eventId: 'a2', eventName: 'direct_message', rawData: '{}', senderAddr: 'alice', timestamp: 1002, seqno: 2),
      ]);

      final List<String> logLines = <String>[];
      pipe = InboundPipe(
        transport: transport,
        store: store,
        codecs: codecs,
        dispatcher: dispatcher,
        ackOutbound: ackOutbound,
        clock: clock,
        registry: kTestEventTypeRegistry,
        onLog: (_, String msg) => logLines.add(msg),
      );

      await pipe.processQueue();

      expect(logLines.where((String l) => l.contains('seqno out of sequence')), isEmpty);
      expect(await store.getLastInboundSeqno('alice'), 2);
      expect(await store.getLastInboundSeqno('bob'), 1);
    });

    test('dispose closes dispatcher streams', () async {
      final stream = pipe.subscribe(EventChannel.message);
      pipe.dispose();

      await expectLater(stream, emitsDone);
    });

    // ── PRD-CP-38 — fetch transport auto-trigger ──────────────────

    test('PRD-CP-38: events drained by fetch transport are stored via the same path as realtime', () async {
      final MockFetchInboundTransport fetch = MockFetchInboundTransport();
      pipe.dispose();
      pipe = InboundPipe(
        transport: transport,
        fetchTransport: fetch,
        store: store,
        codecs: codecs,
        dispatcher: dispatcher,
        ackOutbound: ackOutbound,
        clock: clock,
        registry: kTestEventTypeRegistry,
      );
      // Pre-load the fetch transport before [start] so the
      // first-connect drain has events to emit. The fetch
      // subscription must already be in place — it is set up
      // inside [start] before [_maybeDrainFetchTransport] runs.
      fetch.enqueueBatch(<RawInboundEvent>[
        const RawInboundEvent(id: 'fetched1', name: 'direct_message', data: '{"text":"missed"}', senderAddr: 's1', timestamp: 9000),
      ]);

      await pipe.start(processInterval: const Duration(hours: 1));
      await Future<void>.delayed(const Duration(milliseconds: 30));

      expect(store.inbound.map((InboundEntry e) => e.eventId), contains('fetched1'));
      expect(fetch.drainCalls, hasLength(2));
      await fetch.dispose();
    });

    // ── AM-3011 — a late ACK must not flood the log ──
    //
    // The stale-id branch used to warn ONCE PER ID with the whole ACK payload
    // interpolated into the line. A peer returning from a long offline period,
    // or any ACK for a row the SUBMITTED TTL sweep has since purged, printed N
    // copies of the same payload into the Talker ring.
    Future<List<(LogLevel, String)>> receiveAck(String payload) async {
      final List<(LogLevel, String)> logs = <(LogLevel, String)>[];
      pipe.dispose();
      pipe = InboundPipe(
        transport: transport,
        store: store,
        codecs: codecs,
        dispatcher: dispatcher,
        ackOutbound: ackOutbound,
        clock: clock,
        registry: kTestEventTypeRegistry,
        onLog: (LogLevel level, String msg) => logs.add((level, msg)),
      );
      await pipe.start(processInterval: const Duration(milliseconds: 10));

      transport.emit(RawInboundEvent(id: 'late-ack', name: 'message_ack', data: payload, senderAddr: 'private-sender', timestamp: 1000));
      await Future<void>.delayed(const Duration(milliseconds: 150));
      return logs;
    }

    test('malformed ACK is diagnosed without exposing its contents', () async {
      final logs = await receiveAck('{"text":"private-text"}');
      expect(logs.where((l) => l.$1 == LogLevel.error && l.$2.contains('message_ack')), hasLength(1));
      expect(logs.toString(), isNot(contains('private-')));
    });

    test('AM-3011 — a message_ack full of unknown ids logs one short line, with no payload', () async {
      final logs = await receiveAck('{"acknowledgedEventUuids":["gone-1","gone-2","gone-3","gone-4","gone-5"]}');
      final List<(LogLevel, String)> staleLines = logs.where(((LogLevel, String) l) => l.$2.contains('no longer persisted')).toList();
      expect(staleLines, hasLength(1), reason: 'one aggregated line for the whole ACK, not one per id');
      expect(staleLines.single.$1, LogLevel.info, reason: 'a purged row is expected, not a fault');
      expect(staleLines.single.$2, contains('5 of 5'));
      expect(logs.toString(), isNot(contains('private-sender')));
      expect(logs.toString(), isNot(contains('gone-')));
      expect(logs.toString(), isNot(contains('acknowledgedEventUuids')));
    });

    // ── AM-2666 — the staged backlog waits for the first-connect fetch ──
    //
    // An NSE-staged message and a delete of it that only the server holds
    // must reach the app in ONE pass; draining the staged row first rendered
    // the message until the delete's tick.
    group('AM-2666 start-time backlog after the first-connect fetch', () {
      late MockFetchInboundTransport fetch;

      InboundPipe buildPipe({Duration startCatchUpWait = const Duration(seconds: 5), EventStore? storeOverride}) {
        pipe.dispose();
        return pipe = InboundPipe(
          transport: transport,
          fetchTransport: fetch,
          store: storeOverride ?? store,
          codecs: codecs,
          dispatcher: dispatcher,
          ackOutbound: ackOutbound,
          clock: clock,
          registry: kTestEventTypeRegistry,
          startCatchUpWait: startCatchUpWait,
        );
      }

      setUp(() {
        fetch = MockFetchInboundTransport();
        store.inbound.add(
          const InboundEntry(eventId: 'staged', eventName: 'direct_message', rawData: '{}', senderAddr: 's1', timestamp: 1000),
        );
      });

      tearDown(() => fetch.dispose());

      test('the staged row is held until the fetch has stored, then both go out in the one start-time pass', () async {
        fetch.delay = const Duration(milliseconds: 120);
        fetch.enqueueBatch(<RawInboundEvent>[
          const RawInboundEvent(id: 'fetched', name: 'direct_message', data: '{}', senderAddr: 's1', timestamp: 2000),
        ]);
        final InboundPipe held = buildPipe();
        final List<String> received = <String>[];
        dispatcher.subscribe(EventChannel.message).listen((Envelope e) => received.add(e.id));

        // No tick inside the test horizon: only the start-time drain delivers.
        await held.start(processInterval: const Duration(hours: 1));
        await Future<void>.delayed(const Duration(milliseconds: 60));
        expect(received, isEmpty, reason: 'the fetch is still in flight — the staged row must not render yet');

        await Future<void>.delayed(const Duration(milliseconds: 200));
        expect(received, <String>['staged', 'fetched']);
      });

      // A real (SQLite) store writes after `drainPending` has returned: the
      // fetch stream is broadcast and the ingestion awaits dedup + the write.
      // Releasing on the drain alone would dispatch the staged row without
      // the fetched one.
      test('the hold releases only once the fetched rows are actually stored', () async {
        final _SlowIngestStore slowStore = _SlowIngestStore(const Duration(milliseconds: 80));
        slowStore.inbound.add(
          const InboundEntry(eventId: 'staged', eventName: 'direct_message', rawData: '{}', senderAddr: 's1', timestamp: 1000),
        );
        fetch.enqueueBatch(<RawInboundEvent>[
          const RawInboundEvent(id: 'fetched', name: 'direct_message', data: '{}', senderAddr: 's1', timestamp: 2000),
        ]);
        final InboundPipe held = buildPipe(storeOverride: slowStore);
        final List<String> received = <String>[];
        dispatcher.subscribe(EventChannel.message).listen((Envelope e) => received.add(e.id));

        await held.start(processInterval: const Duration(hours: 1));
        await Future<void>.delayed(const Duration(milliseconds: 300));

        expect(received, <String>['staged', 'fetched'], reason: 'both must go out in the one start-time pass');
      });

      test('a fetch slower than the bound: the staged row still drains once the bound elapses', () async {
        fetch.delay = const Duration(seconds: 2);
        final InboundPipe held = buildPipe(startCatchUpWait: const Duration(milliseconds: 80));
        final List<String> received = <String>[];
        dispatcher.subscribe(EventChannel.message).listen((Envelope e) => received.add(e.id));

        await held.start(processInterval: const Duration(hours: 1));
        await Future<void>.delayed(const Duration(milliseconds: 200));

        expect(received, <String>['staged']);
      });

      test('the periodic tick does not run the pass ahead of the held start-time drain', () async {
        fetch.delay = const Duration(milliseconds: 250);
        final InboundPipe held = buildPipe();
        final List<String> received = <String>[];
        dispatcher.subscribe(EventChannel.message).listen((Envelope e) => received.add(e.id));

        await held.start(processInterval: const Duration(milliseconds: 20));
        await Future<void>.delayed(const Duration(milliseconds: 150));
        expect(received, isEmpty, reason: 'several ticks fired while the fetch was pending');

        await Future<void>.delayed(const Duration(milliseconds: 250));
        expect(received, <String>['staged']);
      });

      test('stop() while held: the start-time drain never runs', () async {
        fetch.delay = const Duration(milliseconds: 100);
        final InboundPipe held = buildPipe();
        final List<String> received = <String>[];
        dispatcher.subscribe(EventChannel.message).listen((Envelope e) => received.add(e.id));

        await held.start(processInterval: const Duration(hours: 1));
        held.stop();
        await Future<void>.delayed(const Duration(milliseconds: 250));

        expect(received, isEmpty);
      });
    });

    test('PRD-CP-38: start drains beside the connection and once more after it', () async {
      final MockFetchInboundTransport fetch = MockFetchInboundTransport();
      pipe.dispose();
      pipe = InboundPipe(
        transport: transport,
        fetchTransport: fetch,
        store: store,
        codecs: codecs,
        dispatcher: dispatcher,
        ackOutbound: ackOutbound,
        clock: clock,
        registry: kTestEventTypeRegistry,
      );

      await pipe.start(processInterval: const Duration(hours: 1));
      await Future<void>.delayed(const Duration(milliseconds: 20));

      expect(fetch.drainCalls, hasLength(2));
      await fetch.dispose();
    });

    test('PRD-CP-38: processQueue triggers a drain on a false → true reconnect transition', () async {
      final MockFetchInboundTransport fetch = MockFetchInboundTransport();
      pipe.dispose();
      pipe = InboundPipe(
        transport: transport,
        fetchTransport: fetch,
        store: store,
        codecs: codecs,
        dispatcher: dispatcher,
        ackOutbound: ackOutbound,
        clock: clock,
        registry: kTestEventTypeRegistry,
      );

      await pipe.start(processInterval: const Duration(hours: 1));
      await Future<void>.delayed(const Duration(milliseconds: 20));
      expect(fetch.drainCalls, hasLength(2), reason: 'the two of a start');

      // Simulate the realtime transport going down and coming back up
      // without the pipe's [start]/[stop] being involved (Pusher
      // activity timeout, network handover, etc.).
      transport.setConnected(false);
      await pipe.processQueue();
      await Future<void>.delayed(const Duration(milliseconds: 20));
      expect(fetch.drainCalls, hasLength(2), reason: 'still down → no new drain');

      transport.setConnected(true);
      await pipe.processQueue();
      await Future<void>.delayed(const Duration(milliseconds: 20));
      expect(fetch.drainCalls, hasLength(3), reason: 'rising edge → drain');

      await pipe.processQueue();
      await Future<void>.delayed(const Duration(milliseconds: 20));
      expect(fetch.drainCalls, hasLength(3), reason: 'still up → no new drain');

      await fetch.dispose();
    });

    test('PRD-CP-38: re-entrancy guard skips a drain while one is in flight', () async {
      final MockFetchInboundTransport fetch = MockFetchInboundTransport();
      fetch.delay = const Duration(milliseconds: 80);
      pipe.dispose();
      pipe = InboundPipe(
        transport: transport,
        fetchTransport: fetch,
        store: store,
        codecs: codecs,
        dispatcher: dispatcher,
        ackOutbound: ackOutbound,
        clock: clock,
        registry: kTestEventTypeRegistry,
      );

      await pipe.start(processInterval: const Duration(hours: 1));
      // first-connect drain is in-flight (delay = 80ms); fire a
      // simulated reconnect immediately.
      transport.setConnected(false);
      await pipe.processQueue();
      transport.setConnected(true);
      await pipe.processQueue();
      // Wait long enough for both putative drains to complete.
      await Future<void>.delayed(const Duration(milliseconds: 200));

      // Only the two drains of the start ran; the reconnect attempt was
      // suppressed by the in-flight guard.
      expect(fetch.drainCalls, hasLength(2));
      await fetch.dispose();
    });

    // ── AM-2711 — a reconnect the transport drives itself ─────────────
    //
    // The Pusher client's own reconnect (pong timeout, peer close) keeps
    // `isConnected == true` throughout, so the PRD-CP-38 tick edge never saw
    // it and nothing fetched what the server had pushed into the dead socket —
    // in the capture, the callee's `accepted_call`.
    group('AM-2711 catch-up drain on a transport-driven reconnect', () {
      late MockFetchInboundTransport fetch;

      // The channel's re-subscription ack, as the Pusher transport surfaces it.
      const RawInboundEvent subscribed = RawInboundEvent(
        id: 'sub-ok',
        name: 'pusher:subscription_succeeded',
        data: '{}',
        senderAddr: 'server',
        timestamp: 1500,
      );

      InboundPipe buildPipe(InboundTransport inboundTransport, {Duration reconnectDrainFallback = const Duration(hours: 1)}) {
        pipe.dispose();
        return pipe = InboundPipe(
          transport: inboundTransport,
          fetchTransport: fetch,
          store: store,
          codecs: codecs,
          dispatcher: dispatcher,
          ackOutbound: ackOutbound,
          clock: clock,
          registry: kTestEventTypeRegistry,
          reconnectDrainFallback: reconnectDrainFallback,
        );
      }

      setUp(() {
        fetch = MockFetchInboundTransport();
        buildPipe(transport);
      });

      tearDown(() => fetch.dispose());

      test('connecting → connected with isConnected never false fetches what the dead socket missed', () async {
        fetch
          ..enqueueBatch(<RawInboundEvent>[]) // beside the connection
          ..enqueueBatch(<RawInboundEvent>[]) // first-connect
          ..enqueueBatch(<RawInboundEvent>[
            const RawInboundEvent(id: 'missed', name: 'direct_message', data: '{}', senderAddr: 's1', timestamp: 2000),
          ]);
        // No tick inside the test horizon: only the lifecycle path can drain.
        await pipe.start(processInterval: const Duration(hours: 1));
        await Future<void>.delayed(const Duration(milliseconds: 20));
        expect(fetch.drainCalls, hasLength(2), reason: 'the two of a start');

        // reconnecting → pendingConnection → establishedConnection, with
        // `isConnected` left true the whole time (PRD-253 WS-3).
        transport.emitConnectionEvent(InboundTransportConnectionState.connecting);
        transport.emitConnectionEvent(InboundTransportConnectionState.connected);
        await Future<void>.delayed(const Duration(milliseconds: 20));
        expect(fetch.drainCalls, hasLength(2), reason: 'the channel is not re-subscribed yet — a drain now could miss events');

        transport.emit(subscribed);
        await Future<void>.delayed(const Duration(milliseconds: 20));

        expect(fetch.drainCalls, hasLength(3), reason: 'the reconnect must fetch what the dead socket missed');
        expect(store.inbound.map((InboundEntry e) => e.eventId), contains('missed'));
      });

      test('a channel that never confirms is still drained after the fallback', () async {
        buildPipe(transport, reconnectDrainFallback: const Duration(milliseconds: 30));
        await pipe.start(processInterval: const Duration(hours: 1));
        await Future<void>.delayed(const Duration(milliseconds: 20));

        transport.emitConnectionEvent(InboundTransportConnectionState.connecting);
        transport.emitConnectionEvent(InboundTransportConnectionState.connected);
        await Future<void>.delayed(const Duration(milliseconds: 80));

        expect(fetch.drainCalls, hasLength(3));
      });

      test('an armed reconnect drain does not survive stop()', () async {
        buildPipe(transport, reconnectDrainFallback: const Duration(milliseconds: 30));
        await pipe.start(processInterval: const Duration(hours: 1));
        await Future<void>.delayed(const Duration(milliseconds: 20));
        transport.emitConnectionEvent(InboundTransportConnectionState.connecting);
        transport.emitConnectionEvent(InboundTransportConnectionState.connected);
        await Future<void>.delayed(Duration.zero);

        pipe.stop();
        await pipe.start(processInterval: const Duration(hours: 1));
        await Future<void>.delayed(const Duration(milliseconds: 80));

        expect(fetch.drainCalls, hasLength(4), reason: 'the two of each start, no stale reconnect drain');
      });

      test('the initial connecting → connected lifecycle is not a reconnect', () async {
        final _LifecycleConnectTransport lifecycleTransport = _LifecycleConnectTransport();
        addTearDown(lifecycleTransport.dispose);
        buildPipe(lifecycleTransport);

        await pipe.start(processInterval: const Duration(hours: 1));
        lifecycleTransport.emit(subscribed);
        await Future<void>.delayed(const Duration(milliseconds: 20));

        expect(fetch.drainCalls, hasLength(2), reason: 'the two of a start only');
      });

      test('a disconnect the tick also sees drains once, not twice', () async {
        await pipe.start(processInterval: const Duration(hours: 1));
        await Future<void>.delayed(const Duration(milliseconds: 20));

        transport.setConnected(false);
        transport.emitConnectionEvent(InboundTransportConnectionState.disconnected);
        await Future<void>.delayed(Duration.zero);
        await pipe.processQueue(); // the tick reads isConnected == false
        transport.setConnected(true);
        transport.emitConnectionEvent(InboundTransportConnectionState.connected);
        await Future<void>.delayed(Duration.zero);
        transport.emit(subscribed);
        await Future<void>.delayed(const Duration(milliseconds: 20));
        await pipe.processQueue(); // the tick reads true: the same reconnect
        await Future<void>.delayed(const Duration(milliseconds: 20));

        expect(fetch.drainCalls, hasLength(3), reason: 'the two of a start + one reconnect drain');
      });

      test('an interruption before stop() does not leak a reconnect drain into the next start', () async {
        await pipe.start(processInterval: const Duration(hours: 1));
        await Future<void>.delayed(const Duration(milliseconds: 20));
        transport.emitConnectionEvent(InboundTransportConnectionState.connecting);
        await Future<void>.delayed(Duration.zero);

        pipe.stop();
        await pipe.start(processInterval: const Duration(hours: 1));
        await Future<void>.delayed(const Duration(milliseconds: 20));
        transport.emitConnectionEvent(InboundTransportConnectionState.connected);
        await Future<void>.delayed(Duration.zero);
        transport.emit(subscribed);
        await Future<void>.delayed(const Duration(milliseconds: 20));

        expect(fetch.drainCalls, hasLength(4), reason: 'the two of each start, no reconnect drain');
      });
    });

    test('PRD-CP-38: with no fetch transport configured, start() is a no-op for the fetch path', () async {
      pipe.dispose();
      pipe = InboundPipe(
        transport: transport,
        store: store,
        codecs: codecs,
        dispatcher: dispatcher,
        ackOutbound: ackOutbound,
        clock: clock,
        registry: kTestEventTypeRegistry,
      );

      await pipe.start(processInterval: const Duration(hours: 1));
      transport.setConnected(false);
      await pipe.processQueue();
      transport.setConnected(true);
      await pipe.processQueue();

      // No fetchTransport → no observable side-effect; the test
      // simply asserts these calls do not throw.
    });

    // ── PRD-CP-41 §A6 — EventChannel.unused skip path ────────────────

    test('PRD-CP-41 A6: events on EventChannel.unused are markProcessed-ed without dispatch or ACK', () async {
      // `online_contacts` is registered with `EventChannel.unused` in
      // the test catalogue. The pipe must absorb the row (so dedup
      // continues to function) but neither dispatch the envelope to
      // subscribers nor enqueue an ACK back to the sender.
      store.inbound.add(
        const InboundEntry(
          eventId: 'unused-1',
          eventName: 'online_contacts',
          rawData: '{"contacts":[]}',
          senderAddr: 'server',
          timestamp: 1000,
        ),
      );

      final List<Envelope> dispatched = <Envelope>[];
      // Subscribe across all channels so a misclassification would be
      // visible regardless of which channel the dispatcher used.
      dispatcher.subscribe(EventChannel.message).listen(dispatched.add);
      dispatcher.subscribe(EventChannel.system).listen(dispatched.add);
      dispatcher.subscribe(EventChannel.presence).listen(dispatched.add);
      dispatcher.subscribe(EventChannel.other).listen(dispatched.add);

      await pipe.processQueue();
      await Future<void>.delayed(const Duration(milliseconds: 30));

      expect(store.inbound, isEmpty, reason: 'unused event must be markProcessed-ed (removed)');
      expect(dispatched, isEmpty, reason: 'unused events must not reach subscribers');

      final List<OutboundEnvelope> ackEvents = ackTransport.sentBatches
          .expand((List<OutboundEnvelope> b) => b)
          .where((OutboundEnvelope e) => e.type == EventType.commPipeAck.wireValue)
          .toList();
      expect(ackEvents, isEmpty, reason: 'unused events must not trigger ACK');
    });

    // ── AM-2505 — zero-subscriber warning ────────────────────────────

    test('AM-2505: an ack delivered to no subscriber does not warn', () async {
      // An ack is consumed inside the pipe by `_markDeliveredFromAckPayload`
      // and no app subscriber is meant to exist for it, so `deliveredTo` is
      // always 0. Since the server acks essentially every inbound event, a
      // warning here would outnumber the genuine drops the line exists for.
      store.inbound.add(
        const InboundEntry(
          eventId: 'ack-1',
          eventName: 'message_ack',
          rawData: '{"acknowledgedEventUuids":[]}',
          senderAddr: 'server',
          timestamp: 1000,
        ),
      );

      final List<String> warnings = <String>[];
      pipe = InboundPipe(
        transport: transport,
        store: store,
        codecs: codecs,
        dispatcher: dispatcher,
        ackOutbound: ackOutbound,
        clock: clock,
        registry: kTestEventTypeRegistry,
        onLog: (LogLevel level, String msg) {
          if (level == LogLevel.warn) warnings.add(msg);
        },
      );

      await pipe.processQueue();

      expect(
        warnings.where((String l) => l.contains('NO subscriber')),
        isEmpty,
        reason: 'an unsubscribed ack is the designed outcome, not a dropped event',
      );
    });

    test('AM-2505: a non-ack event delivered to no subscriber still warns', () async {
      // The exemption must be exactly one event type wide. A real dropped
      // event is the whole reason this warning exists.
      store.inbound.add(
        const InboundEntry(
          eventId: 'dropped-1',
          eventName: 'direct_message',
          rawData: '{"text":"nobody is listening"}',
          senderAddr: 's1',
          timestamp: 1000,
        ),
      );

      final List<String> warnings = <String>[];
      pipe = InboundPipe(
        transport: transport,
        store: store,
        codecs: codecs,
        dispatcher: dispatcher,
        ackOutbound: ackOutbound,
        clock: clock,
        registry: kTestEventTypeRegistry,
        onLog: (LogLevel level, String msg) {
          if (level == LogLevel.warn) warnings.add(msg);
        },
      );

      await pipe.processQueue();

      expect(warnings.where((String l) => l.contains('NO subscriber')), hasLength(1));
    });

    // ── PRD-CP-41 §A7 — InboundPipe.shutdown lifecycle ───────────────

    test('PRD-CP-41 A7: shutdown cancels subscriptions and disposes fetch transport', () async {
      final MockFetchInboundTransport fetch = MockFetchInboundTransport();
      pipe.dispose();
      pipe = InboundPipe(
        transport: transport,
        fetchTransport: fetch,
        store: store,
        codecs: codecs,
        dispatcher: dispatcher,
        ackOutbound: ackOutbound,
        clock: clock,
        registry: kTestEventTypeRegistry,
      );

      await pipe.start(processInterval: const Duration(hours: 1));
      await pipe.shutdown();

      expect(fetch.disposed, isTrue, reason: 'fetch transport must be disposed by shutdown');

      // After shutdown, raw events emitted by the realtime transport
      // are dropped (the subscription was cancelled).
      transport.emit(const RawInboundEvent(id: 'post-shutdown', name: 'direct_message', data: '{}', senderAddr: 's1', timestamp: 9999));
      await Future<void>.delayed(const Duration(milliseconds: 30));
      expect(store.inbound, isEmpty);
    });

    test('PRD-CP-41 A7: shutdown is idempotent', () async {
      await pipe.start(processInterval: const Duration(hours: 1));
      await pipe.shutdown();
      // Second call must not throw "Bad state: Already cancelled" or
      // similar; all teardown is null-guarded.
      await expectLater(pipe.shutdown(), completes);
    });

    test('drainForSuspend returns true when no processQueue is running', () async {
      await pipe.start(processInterval: const Duration(hours: 1));
      expect(await pipe.drainForSuspend(), isTrue);
    });

    test('drainForSuspend waits for in-flight processQueue then returns true', () async {
      for (int i = 0; i < 10; i++) {
        store.inbound.add(
          InboundEntry(eventId: 'd$i', eventName: 'direct_message', rawData: '{"i":$i}', senderAddr: 's1', timestamp: i * 1000),
        );
      }
      await pipe.start(processInterval: const Duration(hours: 1));
      final Future<int> processFuture = pipe.processQueue();
      expect(await pipe.drainForSuspend(), isTrue);
      await processFuture;
    });

    test('drainForSuspend returns false when the in-flight pass exceeds timeout', () async {
      final _SlowPendingStore slowStore = _SlowPendingStore();
      pipe.dispose();
      pipe = InboundPipe(
        transport: transport,
        store: slowStore,
        codecs: codecs,
        dispatcher: dispatcher,
        ackOutbound: ackOutbound,
        clock: clock,
        registry: kTestEventTypeRegistry,
      );
      await pipe.start(processInterval: const Duration(hours: 1));
      final Future<int> processFuture = pipe.processQueue();
      await Future<void>.delayed(const Duration(milliseconds: 10));
      expect(await pipe.drainForSuspend(timeout: const Duration(milliseconds: 20)), isFalse);
      slowStore.release();
      await processFuture;
    });

    test('PRD-CP-41 A7: shutdown waits for in-flight processQueue to finish', () async {
      // Stage many entries so processQueue's loop is non-trivial; race
      // shutdown against processQueue and verify both terminate cleanly
      // (no "Bad state" from concurrent closure of shared resources).
      for (int i = 0; i < 20; i++) {
        store.inbound.add(
          InboundEntry(eventId: 'b$i', eventName: 'direct_message', rawData: '{"i":$i}', senderAddr: 's1', timestamp: i * 1000),
        );
      }
      await pipe.start(processInterval: const Duration(hours: 1));

      final Future<void> processFuture = pipe.processQueue();
      final Future<void> shutdownFuture = pipe.shutdown();

      await Future.wait(<Future<void>>[processFuture, shutdownFuture]);
      // The store entries either got processed or got marked-failed;
      // either way the shutdown completed without throwing on shared
      // state mid-tick.
    });

    // ── PRD-125 §9.2.1 / T5-i — forced drain bypasses realtime gating ─

    test('PRD-125 T5-i: drainPending() invokes the fetch transport regardless of realtime state', () async {
      final MockFetchInboundTransport fetch = MockFetchInboundTransport();
      pipe.dispose();
      pipe = InboundPipe(
        transport: transport,
        fetchTransport: fetch,
        store: store,
        codecs: codecs,
        dispatcher: dispatcher,
        ackOutbound: ackOutbound,
        clock: clock,
        registry: kTestEventTypeRegistry,
      );

      await pipe.start(processInterval: const Duration(hours: 1));
      await Future<void>.delayed(const Duration(milliseconds: 20));
      // The two drains of the start ran.
      expect(fetch.drainCalls, hasLength(2));

      // Realtime stays "connected" — no false→true edge would fire
      // a second auto-drain. The forced drain still runs.
      transport.setConnected(true);
      final int count = await pipe.drainPending(timeout: const Duration(seconds: 1));
      expect(fetch.drainCalls, hasLength(3));
      expect(count, 0, reason: 'no batch enqueued — emit count is 0');

      await fetch.dispose();
    });

    test('PRD-125 T5-i: drainPending() returns the emitted count from the fetch transport', () async {
      final MockFetchInboundTransport fetch = MockFetchInboundTransport()
        ..enqueueBatch(<RawInboundEvent>[]) // beside the connection → 0
        ..enqueueBatch(<RawInboundEvent>[]) // first-connect drain → 0
        ..enqueueBatch(<RawInboundEvent>[
          const RawInboundEvent(id: 'q-1', name: 'direct_message', data: '{}', senderAddr: 's1', timestamp: 1000),
          const RawInboundEvent(id: 'q-2', name: 'direct_message', data: '{}', senderAddr: 's1', timestamp: 1001),
        ]);
      pipe.dispose();
      pipe = InboundPipe(
        transport: transport,
        fetchTransport: fetch,
        store: store,
        codecs: codecs,
        dispatcher: dispatcher,
        ackOutbound: ackOutbound,
        clock: clock,
        registry: kTestEventTypeRegistry,
      );

      await pipe.start(processInterval: const Duration(hours: 1));
      await Future<void>.delayed(const Duration(milliseconds: 20));

      final int count = await pipe.drainPending();
      expect(count, 2, reason: 'forced drain reports the third batch size');
      await fetch.dispose();
    });

    test('PRD-125 T5-i: drainPending() coalesces concurrent callers onto a single in-flight drain', () async {
      final MockFetchInboundTransport fetch = MockFetchInboundTransport()
        ..delay = const Duration(milliseconds: 60)
        ..enqueueBatch(<RawInboundEvent>[]) // beside the connection
        ..enqueueBatch(<RawInboundEvent>[]) // first-connect drain
        ..enqueueBatch(<RawInboundEvent>[
          const RawInboundEvent(id: 'co-1', name: 'direct_message', data: '{}', senderAddr: 's1', timestamp: 1000),
        ]);
      pipe.dispose();
      pipe = InboundPipe(
        transport: transport,
        fetchTransport: fetch,
        store: store,
        codecs: codecs,
        dispatcher: dispatcher,
        ackOutbound: ackOutbound,
        clock: clock,
        registry: kTestEventTypeRegistry,
      );

      await pipe.start(processInterval: const Duration(hours: 1));
      // Wait for the two drains of the start to finish so the
      // forced drain is the only one in flight.
      await Future<void>.delayed(const Duration(milliseconds: 200));
      expect(fetch.drainCalls, hasLength(2));

      final Future<int> a = pipe.drainPending();
      final Future<int> b = pipe.drainPending();
      final List<int> results = await Future.wait(<Future<int>>[a, b]);

      expect(fetch.drainCalls, hasLength(3), reason: 'the second forced drain coalesces');
      expect(results, <int>[1, 1], reason: 'both callers see the same emit count');
      await fetch.dispose();
    });

    test('PRD-125 T5-i: drainPending() returns 0 when no fetch transport is configured', () async {
      // [pipe] in this test group has no fetchTransport.
      await pipe.start(processInterval: const Duration(hours: 1));
      final int count = await pipe.drainPending();
      expect(count, 0);
    });

    test('PRD-125 T5-i: drainPending() returns 0 when the pipe is shutting down', () async {
      final MockFetchInboundTransport fetch = MockFetchInboundTransport();
      pipe.dispose();
      pipe = InboundPipe(
        transport: transport,
        fetchTransport: fetch,
        store: store,
        codecs: codecs,
        dispatcher: dispatcher,
        ackOutbound: ackOutbound,
        clock: clock,
        registry: kTestEventTypeRegistry,
      );

      await pipe.start(processInterval: const Duration(hours: 1));
      // Let the transport's subscription confirmation and both initial fetches settle
      // before checking that shutdown suppresses every subsequent drain.
      await Future<void>.delayed(const Duration(milliseconds: 20));
      expect(fetch.drainCalls, hasLength(2));
      await pipe.shutdown();

      final int count = await pipe.drainPending();
      expect(count, 0);
      // No new fetch call after shutdown — only the two of the start.
      expect(fetch.drainCalls, hasLength(2));
    });

    // ── AM-4279 — no destructive fetch while nothing ingests it ─────────

    test('AM-4279: drainPending() on a pipe never started fetches nothing; the queue waits for start', () async {
      final MockFetchInboundTransport fetch = MockFetchInboundTransport()
        ..enqueueBatch(<RawInboundEvent>[
          const RawInboundEvent(id: 'ns-1', name: 'direct_message', data: '{}', senderAddr: 's1', timestamp: 1000),
        ]);
      pipe.dispose();
      pipe = InboundPipe(
        transport: transport,
        fetchTransport: fetch,
        store: store,
        codecs: codecs,
        dispatcher: dispatcher,
        ackOutbound: ackOutbound,
        clock: clock,
        registry: kTestEventTypeRegistry,
      );

      expect(await pipe.drainPending(), 0);
      expect(fetch.drainCalls, isEmpty, reason: 'the GET deletes what it reads, and nothing would ingest it');

      await pipe.start(processInterval: const Duration(hours: 1));
      await Future<void>.delayed(const Duration(milliseconds: 20));
      expect(fetch.drainCalls, hasLength(2), reason: 'the drains of the start take the queue');
      expect(store.inbound.map((InboundEntry e) => e.eventId), contains('ns-1'));
      await fetch.dispose();
    });

    test('AM-4279: drainPending() while start() awaits requeueInFlight fetches nothing; after start it fetches', () async {
      final MockFetchInboundTransport fetch = MockFetchInboundTransport();
      final _HeldRequeueStore held = _HeldRequeueStore(clock: clock);
      pipe.dispose();
      pipe = InboundPipe(
        transport: transport,
        fetchTransport: fetch,
        store: held,
        codecs: codecs,
        dispatcher: dispatcher,
        ackOutbound: ackOutbound,
        clock: clock,
        registry: kTestEventTypeRegistry,
      );

      final Future<void> starting = pipe.start(processInterval: const Duration(hours: 1));
      await held.requeueEntered.future;
      expect(await pipe.drainPending(), 0, reason: 'start() has cleared the stop flag but not subscribed yet');
      expect(fetch.drainCalls, isEmpty);

      held.releaseRequeue.complete();
      await starting;
      await Future<void>.delayed(const Duration(milliseconds: 20));
      expect(fetch.drainCalls, hasLength(2), reason: 'the two of the start');
      await pipe.drainPending();
      expect(fetch.drainCalls, hasLength(3), reason: 'a started pipe drains when asked');
      await fetch.dispose();
    });

    // ── PRD-224 C2/C3 — two-phase completion + start()-time backlog drain ─

    InboundPipe buildRestartedPipe() => InboundPipe(
      transport: MockInboundTransport(),
      store: store,
      codecs: codecs,
      dispatcher: dispatcher,
      ackOutbound: ackOutbound,
      clock: clock,
      registry: kTestEventTypeRegistry,
    );

    test('C2b: a dispatched-but-unswept row survives a crash and re-delivers on the next session', () async {
      store.inbound.add(
        const InboundEntry(eventId: 'crash1', eventName: 'direct_message', rawData: '{"text":"survive"}', senderAddr: 's1', timestamp: 1),
      );

      // Session 1 dispatches the row; the app "crashes" before the next
      // pass's sweep — the retained row is the only local trace.
      await pipe.processQueue();
      expect(store.inbound, hasLength(1), reason: 'the dispatched row must be retained through the grace window');

      // Session 2 (fresh pipe over the same store) requeues and re-delivers.
      final InboundPipe restarted = buildRestartedPipe();
      addTearDown(restarted.dispose);
      final received = <Envelope>[];
      dispatcher.subscribe(EventChannel.message).listen(received.add);

      await restarted.start(processInterval: const Duration(hours: 1));
      await Future<void>.delayed(const Duration(milliseconds: 50));

      expect(received.map((Envelope e) => e.id), contains('crash1'));
    });

    test('C2b: a row stuck in `processing` from a crashed session is requeued, not orphaned', () async {
      store.inbound.add(
        const InboundEntry(
          eventId: 'stuck1',
          eventName: 'direct_message',
          rawData: '{"text":"stuck"}',
          senderAddr: 's1',
          timestamp: 1,
          status: InboundEntryStatus.processing,
        ),
      );

      final InboundPipe restarted = buildRestartedPipe();
      addTearDown(restarted.dispose);
      final received = <Envelope>[];
      dispatcher.subscribe(EventChannel.message).listen(received.add);

      await restarted.start(processInterval: const Duration(hours: 1));
      await Future<void>.delayed(const Duration(milliseconds: 50));

      expect(received.map((Envelope e) => e.id), contains('stuck1'));
    });

    test('C3b: a 250-row staged backlog is fully drained at start() without timer ticks', () async {
      for (var i = 0; i < 250; i++) {
        store.inbound.add(InboundEntry(eventId: 'b$i', eventName: 'direct_message', rawData: '{"i":$i}', senderAddr: 's1', timestamp: i));
      }

      final received = <Envelope>[];
      dispatcher.subscribe(EventChannel.message).listen(received.add);

      // Interval far beyond the test horizon — only the start()-time drain
      // loop may deliver these.
      await pipe.start(processInterval: const Duration(hours: 1));
      await _untilReceived(received, 250);

      expect(received, hasLength(250));
      expect(store.inbound.where((e) => e.status == InboundEntryStatus.pending), isEmpty);
    });

    // ── PRD-229 B2 — wake-signal gating of the periodic process tick ──

    group('PRD-229 B2 wake-signal gating', () {
      late _CountingInboundStore countingStore;

      InboundPipe buildGatedPipe({MockFetchInboundTransport? fetch}) {
        pipe.dispose();
        return pipe = InboundPipe(
          transport: transport,
          fetchTransport: fetch,
          store: countingStore,
          codecs: codecs,
          dispatcher: dispatcher,
          ackOutbound: ackOutbound,
          clock: clock,
          registry: kTestEventTypeRegistry,
        );
      }

      setUp(() {
        countingStore = _CountingInboundStore();
      });

      test('idle ticks perform no store passes; ingestion wakes the pipe', () async {
        final InboundPipe gated = buildGatedPipe();

        // 40 ms ticks put the 30-tick forced pass at 1.2 s — beyond this
        // test's observation windows.
        await gated.start(processInterval: const Duration(milliseconds: 40));
        await Future<void>.delayed(const Duration(milliseconds: 150));

        final int passesAfterSettle = countingStore.getPendingInboundCalls;
        await Future<void>.delayed(const Duration(milliseconds: 400));
        expect(countingStore.getPendingInboundCalls, passesAfterSettle);

        transport.emit(
          const RawInboundEvent(id: 'wake1', name: 'direct_message', data: '{"text":"hi"}', senderAddr: 's1', timestamp: 1000),
        );
        await Future<void>.delayed(const Duration(milliseconds: 150));

        expect(countingStore.getPendingInboundCalls, greaterThan(passesAfterSettle));
        expect(countingStore.inbound.where((InboundEntry e) => e.status == InboundEntryStatus.pending), isEmpty);
      });

      test('the 30-tick forced safety pass still runs and sweeps dispatched rows', () async {
        final InboundPipe gated = buildGatedPipe();

        // 30 ms ticks put the forced pass at ~0.9 s, and later on a machine that is busy.
        await gated.start(processInterval: const Duration(milliseconds: 30));
        await Future<void>.delayed(const Duration(milliseconds: 150));

        final int sweepsAfterSettle = countingStore.deleteDispatchedCalls;
        final Stopwatch waited = Stopwatch()..start();
        while (countingStore.deleteDispatchedCalls == sweepsAfterSettle && waited.elapsed < const Duration(seconds: 15)) {
          await Future<void>.delayed(const Duration(milliseconds: 10));
        }

        expect(countingStore.deleteDispatchedCalls, greaterThan(sweepsAfterSettle));
      });

      test('reconnect edge triggers a fetch drain while the tick is idle', () async {
        final MockFetchInboundTransport fetch = MockFetchInboundTransport();
        final InboundPipe gated = buildGatedPipe(fetch: fetch);
        addTearDown(fetch.dispose);

        await gated.start(processInterval: const Duration(milliseconds: 40));
        await Future<void>.delayed(const Duration(milliseconds: 200));
        final int drainsAfterStart = fetch.drainCalls.length;

        // Silent reconnect: the transport drops and recovers without any
        // ingestion. The edge detector runs on EVERY tick — including gated
        // (idle) ones — and must fire the catch-up drain.
        transport.setConnected(false);
        await Future<void>.delayed(const Duration(milliseconds: 100));
        transport.setConnected(true);
        await Future<void>.delayed(const Duration(milliseconds: 150));

        expect(fetch.drainCalls.length, greaterThan(drainsAfterStart));
      });
    });

    group('PRD-235 IT-2b — ackAfterDecode flag', () {
      test('a needsAck event that FAILS to decode is NOT acked (left for redelivery)', () async {
        codecs.register(TestEventTypes.directMessage, _ThrowingCodec());
        final InboundPipe flagPipe = InboundPipe(
          transport: transport,
          store: store,
          codecs: codecs,
          dispatcher: dispatcher,
          ackOutbound: ackOutbound,
          clock: clock,
          registry: kTestEventTypeRegistry,
          ackAfterDecode: () => true,
        );
        store.inbound.add(
          const InboundEntry(eventId: 'ad-fail', eventName: 'direct_message', rawData: '{}', senderAddr: 's1', timestamp: 1000),
        );

        await flagPipe.processQueue();
        await Future<void>.delayed(const Duration(milliseconds: 20));

        final ackEvents = ackTransport.sentBatches
            .expand((batch) => batch)
            .where((event) => event.type == EventType.commPipeAck.wireValue)
            .toList();
        expect(ackEvents, isEmpty, reason: 'decode threw → no ACK → the server redelivers instead of the event being lost');
        flagPipe.dispose();
      });

      test('a needsAck event that decodes IS acked (after decode)', () async {
        final InboundPipe flagPipe = InboundPipe(
          transport: transport,
          store: store,
          codecs: codecs,
          dispatcher: dispatcher,
          ackOutbound: ackOutbound,
          clock: clock,
          registry: kTestEventTypeRegistry,
          ackAfterDecode: () => true,
        );
        store.inbound.add(
          const InboundEntry(
            eventId: 'ad-ok',
            eventName: 'direct_message',
            rawData: '{"text":"ok"}',
            senderAddr: 'sender1',
            timestamp: 1000,
          ),
        );

        await flagPipe.processQueue();
        await Future<void>.delayed(const Duration(milliseconds: 20));

        final ackEvents = ackTransport.sentBatches
            .expand((batch) => batch)
            .where((event) => event.type == EventType.commPipeAck.wireValue)
            .toList();
        expect(ackEvents, isNotEmpty, reason: 'decode succeeded → ACK sent after decode');
        flagPipe.dispose();
      });

      List<Object?> ackEventsSent() =>
          ackTransport.sentBatches.expand((batch) => batch).where((event) => event.type == EventType.commPipeAck.wireValue).toList();

      test('PRD-235D IT-3 — a genuine quarantine hole IS acked on quarantine (stops redelivery of a dead ciphertext)', () async {
        codecs.register(TestEventTypes.directMessage, _QuarantineCodec());
        final InboundPipe flagPipe = InboundPipe(
          transport: transport,
          store: store,
          codecs: codecs,
          dispatcher: dispatcher,
          ackOutbound: ackOutbound,
          clock: clock,
          registry: kTestEventTypeRegistry,
          ackAfterDecode: () => true,
        );
        store.inbound.add(
          const InboundEntry(eventId: 'q-ack', eventName: 'direct_message', rawData: '{}', senderAddr: 's1', timestamp: 1000),
        );

        await flagPipe.processQueue();
        await Future<void>.delayed(const Duration(milliseconds: 20));

        expect(ackEventsSent(), isNotEmpty, reason: 'terminal hole handed to Layer B → ACK so the server stops redelivering');
        flagPipe.dispose();
      });

      test('PRD-235D IT-3 — a duplicate is NOT acked (not a hole; could be a commit-failed row — never seal it)', () async {
        codecs.register(TestEventTypes.directMessage, _DuplicateCodec());
        final InboundPipe flagPipe = InboundPipe(
          transport: transport,
          store: store,
          codecs: codecs,
          dispatcher: dispatcher,
          ackOutbound: ackOutbound,
          clock: clock,
          registry: kTestEventTypeRegistry,
          ackAfterDecode: () => true,
        );
        store.inbound.add(
          const InboundEntry(eventId: 'dup-ack', eventName: 'direct_message', rawData: '{}', senderAddr: 's1', timestamp: 1000),
        );

        await flagPipe.processQueue();
        await Future<void>.delayed(const Duration(milliseconds: 20));

        expect(ackEventsSent(), isEmpty, reason: 'a duplicate is not handed to Layer B and is not provably benign → do not ACK');
        flagPipe.dispose();
      });

      test('PRD-235D IT-3 — a retryable event IS acked once it EXHAUSTS its retries (but not while still retrying)', () async {
        codecs.register(TestEventTypes.directMessage, _DecryptFailureCodec(InboundRetryClass.retryable));
        final InboundPipe flagPipe = InboundPipe(
          transport: transport,
          store: store,
          codecs: codecs,
          dispatcher: dispatcher,
          ackOutbound: ackOutbound,
          clock: clock,
          registry: kTestEventTypeRegistry,
          ackAfterDecode: () => true,
        );
        store.inbound.add(
          const InboundEntry(eventId: 'rx-ack', eventName: 'direct_message', rawData: '{}', senderAddr: 's1', timestamp: 1000),
        );

        // First pass: rescheduled (still retrying) → must NOT ack yet.
        await flagPipe.processQueue();
        await Future<void>.delayed(const Duration(milliseconds: 20));
        expect(ackEventsSent(), isEmpty, reason: 'still retrying (a heal may yet decode a redelivery) → no ACK');

        // Drain past each backoff until the attempt cap quarantines it.
        for (int i = 0; i < 12; i++) {
          if (store.inbound.single.status == InboundEntryStatus.failed) break;
          clock.advance(const Duration(minutes: 10));
          await flagPipe.processQueue();
        }
        await Future<void>.delayed(const Duration(milliseconds: 20));

        expect(store.inbound.single.status, InboundEntryStatus.failed);
        expect(ackEventsSent(), isNotEmpty, reason: 'exhausted → terminal → ACK to stop redelivering a ciphertext that never decoded');
        flagPipe.dispose();
      });
    });

    group('AM-5664 — an event over the size limit is refused for good', () {
      InboundPipe build(
        List<QuarantinedInboundEvent> before,
        List<QuarantinedInboundEvent> reported, {
        bool Function()? isFailing,
        void Function()? onReported,
      }) => InboundPipe(
        transport: transport,
        store: store,
        codecs: codecs,
        dispatcher: dispatcher,
        ackOutbound: ackOutbound,
        clock: clock,
        registry: kTestEventTypeRegistry,
        ackAfterDecode: () => true,
        awaitInboundCommit: (EventType t) => t == TestEventTypes.directMessage,
        wasContentCommitted: (String _) async => false,
        beforeQuarantine: (QuarantinedInboundEvent e) async {
          before.add(e);
          if (isFailing?.call() ?? false) throw StateError('placeholder write failed');
        },
        onQuarantined: (QuarantinedInboundEvent e) {
          reported.add(e);
          onReported?.call();
        },
      );
      InboundEntry event(String id, {String data = 'large', int attempts = 0}) => InboundEntry(
        eventId: id,
        eventName: 'direct_message',
        rawData: data,
        senderAddr: 'peer::d1',
        timestamp: clock.nowMs,
        attempts: attempts,
        cleartextChatId: 'c1',
      );
      InboundEntry row(String id) => store.inbound.singleWhere((InboundEntry e) => e.eventId == id);
      List<String> acked() => <String>[
        for (final batch in ackTransport.sentBatches)
          for (final ack in batch)
            if (ack.type == EventType.commPipeAck.wireValue) ack.encodedPayload,
      ];

      test('it is reported once as final, set aside and acknowledged, and what follows it is handed over', () async {
        codecs.register(TestEventTypes.directMessage, _TooLargeCodec());
        final List<QuarantinedInboundEvent> before = <QuarantinedInboundEvent>[];
        final List<QuarantinedInboundEvent> reported = <QuarantinedInboundEvent>[];
        final List<String> received = <String>[];
        dispatcher.subscribe(EventChannel.message).listen((Envelope e) => received.add(e.id));
        final InboundPipe pipe2 = build(before, reported);
        store.inbound.addAll(<InboundEntry>[event('big'), event('next', data: '{"text":"ok"}')]);

        await pipe2.processQueue();
        await Future<void>.delayed(const Duration(milliseconds: 20));

        for (final List<QuarantinedInboundEvent> told in <List<QuarantinedInboundEvent>>[before, reported]) {
          expect(told.single.eventId, 'big');
          expect(told.single.isFinal, isTrue);
          expect(told.single.cleartextChatId, 'c1');
        }
        expect(row('big').status, InboundEntryStatus.failed);
        expect(row('big').attempts, 0, reason: 'never tried again');
        expect(received, <String>['next']);
        expect(acked().join(), contains('big'), reason: 'the server need not send it again');

        clock.advance(const Duration(hours: 1));
        await pipe2.processQueue();
        expect(before, hasLength(1));
        pipe2.dispose();
      });

      test('a host that cannot write yet is asked again, nothing is acknowledged before, and what follows is handed over', () async {
        codecs.register(TestEventTypes.directMessage, _TooLargeCodec());
        final List<QuarantinedInboundEvent> before = <QuarantinedInboundEvent>[];
        final List<QuarantinedInboundEvent> reported = <QuarantinedInboundEvent>[];
        bool failing = true;
        final InboundPipe pipe2 = build(before, reported, isFailing: () => failing);
        final List<String> received = <String>[];
        dispatcher.subscribe(EventChannel.message).listen((Envelope e) => received.add(e.id));
        store.inbound.addAll(<InboundEntry>[event('big'), event('next', data: '{"text":"ok"}')]);

        for (int pass = 0; pass < 12; pass++) {
          await pipe2.processQueue();
          expect(row('big').status, InboundEntryStatus.pending, reason: 'kept while the host fails, pass $pass');
          clock.advance(const Duration(hours: 1));
        }
        expect(reported, isEmpty);
        expect(received, <String>['next']);
        expect(acked().join(), isNot(contains('big')));

        failing = false;
        await pipe2.processQueue();
        expect(before, hasLength(13));
        expect(before.every((QuarantinedInboundEvent e) => e.isFinal), isTrue);
        expect(reported.single.isFinal, isTrue);
        expect(row('big').status, InboundEntryStatus.failed);
        await Future<void>.delayed(const Duration(milliseconds: 20));
        expect(acked().join(), contains('big'));
        pipe2.dispose();
      });

      test('one that waited long for another reason gets its own tries', () async {
        codecs.register(TestEventTypes.directMessage, _TooLargeCodec());
        final List<QuarantinedInboundEvent> before = <QuarantinedInboundEvent>[];
        final InboundPipe pipe2 = build(before, <QuarantinedInboundEvent>[], isFailing: () => true);
        store.inbound.add(event('big', attempts: 7));
        clock.advance(const Duration(days: 8));

        for (int tries = 1; tries <= 7; tries++) {
          await pipe2.processQueue();
          expect(before, hasLength(tries));
          expect(row('big').status, InboundEntryStatus.pending, reason: 'try $tries');
          clock.advance(const Duration(hours: 1));
        }
        await pipe2.processQueue();
        expect(before, hasLength(8));
        expect(row('big').status, InboundEntryStatus.failed);
        pipe2.dispose();
      });

      test('that it is refused is on its row before the host is asked, and the next pipe asks without a decode', () async {
        final _TooLargeCodec codec = _TooLargeCodec();
        codecs.register(TestEventTypes.directMessage, codec);
        store.inbound.add(event('big'));
        final Completer<String?> asked = Completer<String?>();
        final InboundPipe ended = build(
          <QuarantinedInboundEvent>[],
          <QuarantinedInboundEvent>[],
          isFailing: () {
            asked.complete(row('big').lastError);
            return true;
          },
        );
        await ended.processQueue();
        expect(await asked.future, contains('refused'));
        ended.dispose();
        clock.advance(const Duration(hours: 1));

        final List<QuarantinedInboundEvent> before = <QuarantinedInboundEvent>[];
        final InboundPipe pipe2 = build(before, <QuarantinedInboundEvent>[]);
        await pipe2.processQueue();
        expect(before.single.isFinal, isTrue);
        expect(codec.decodes, 1);
        pipe2.dispose();
      });

      test('a store that fails as it is set aside changes nothing: it stays refused, and is final when it works again', () async {
        final _FailingQuarantine failing = store = _FailingQuarantine();
        final _TooLargeCodec codec = _TooLargeCodec();
        codecs.register(TestEventTypes.directMessage, codec);
        final List<QuarantinedInboundEvent> before = <QuarantinedInboundEvent>[];
        final List<QuarantinedInboundEvent> reported = <QuarantinedInboundEvent>[];
        bool isHostFailing = true;
        final InboundPipe pipe2 = build(before, reported, isFailing: () => isHostFailing);
        store.inbound.add(event('big'));
        await pipe2.processQueue();
        isHostFailing = false;
        for (int pass = 0; pass < 10; pass++) {
          clock.advance(const Duration(hours: 1));
          await pipe2.processQueue();
          expect(row('big').status, InboundEntryStatus.pending, reason: 'pass $pass');
        }
        failing.isFailing = false;
        clock.advance(const Duration(hours: 1));
        await pipe2.processQueue();
        expect(codec.decodes, 1);
        expect(before.every((QuarantinedInboundEvent e) => e.isFinal), isTrue);
        expect(reported.single.isFinal, isTrue);
        expect(row('big').status, InboundEntryStatus.failed);
        pipe2.dispose();
      });

      for (final (String span, int failures) in <(String, int)>[('for one write', 1), ('for a while', 1 << 30)]) {
        test('a store that fails $span at the very first refusal: it goes on when the store works again, without a restart', () async {
          final _FailingWrites failing = store = _FailingWrites();
          final _TooLargeCodec codec = _TooLargeCodec();
          codecs.register(TestEventTypes.directMessage, codec);
          final List<QuarantinedInboundEvent> before = <QuarantinedInboundEvent>[];
          final List<QuarantinedInboundEvent> reported = <QuarantinedInboundEvent>[];
          final List<String> received = <String>[];
          dispatcher.subscribe(EventChannel.message).listen((Envelope e) => received.add(e.id));
          final InboundPipe pipe2 = build(before, reported);
          store.inbound.addAll(<InboundEntry>[event('big'), event('next', data: '{"text":"ok"}')]);

          failing.failures = failures;
          for (int pass = 0; pass < 3; pass++) {
            await pipe2.processQueue();
            clock.advance(const Duration(hours: 1));
          }
          if (failures > 3) {
            expect(before, isEmpty, reason: 'nobody is told before it is on its row');
            expect(acked().join(), isNot(contains('big')));
            failing.failures = 0;
            for (int pass = 0; pass < 2; pass++) {
              await pipe2.processQueue();
              clock.advance(const Duration(hours: 1));
            }
          }

          expect(codec.decodes, 1, reason: 'never opened again');
          expect(before.single.isFinal, isTrue);
          expect(reported.single.isFinal, isTrue);
          expect(row('big').status, InboundEntryStatus.failed);
          await Future<void>.delayed(const Duration(milliseconds: 20));
          expect(received, <String>['next']);
          expect(acked().join(), contains('big'));
          pipe2.dispose();
        });
      }

      test('a pipe that is started again before the store took a word about it does not open it again', () async {
        final _FailingWrites failing = store = _FailingWrites()..failures = 1 << 30;
        final _TooLargeCodec codec = _TooLargeCodec();
        codecs.register(TestEventTypes.directMessage, codec);
        final List<QuarantinedInboundEvent> reported = <QuarantinedInboundEvent>[];
        final InboundPipe pipe2 = build(<QuarantinedInboundEvent>[], reported);
        store.inbound.add(event('big'));
        await pipe2.processQueue();

        // The store still fails at the start, and works a moment later.
        await pipe2.start();
        await pipe2.processQueue();
        expect(codec.decodes, 1);
        failing.failures = 0;
        for (int pass = 0; pass < 2; pass++) {
          await pipe2.processQueue();
          clock.advance(const Duration(hours: 1));
        }
        await pipe2.processQueue();
        expect(codec.decodes, 1, reason: 'never opened again');
        expect(reported.single.isFinal, isTrue);
        expect(row('big').status, InboundEntryStatus.failed);
        pipe2.dispose();
      });

      test('one the store took no word about is forgotten when the store is cleared', () async {
        final _FailingWrites failing = store = _FailingWrites()..failures = 1 << 30;
        codecs.register(TestEventTypes.directMessage, _TooLargeCodec());
        final InboundPipe pipe2 = build(<QuarantinedInboundEvent>[], <QuarantinedInboundEvent>[]);
        store.inbound.add(event('big'));
        await pipe2.processQueue();
        expect(failing.asked, contains('big'));

        // Once in the middle of a try that fails, and nothing of it comes back.
        final Future<void> pass = pipe2.processQueue();
        failing.onAsked = pipe2.discardRunning;
        await pass;
        failing
          ..onAsked = null
          ..asked.clear();
        await pipe2.processQueue();
        expect(failing.asked, isEmpty, reason: 'it belongs to nobody any more');
        pipe2.dispose();
      });

      test('one whose store is cleared as it is set aside is told to nobody and not acknowledged', () async {
        final _FailingWrites clearing = store = _FailingWrites();
        codecs.register(TestEventTypes.directMessage, _TooLargeCodec());
        final List<QuarantinedInboundEvent> reported = <QuarantinedInboundEvent>[];
        final InboundPipe pipe2 = build(<QuarantinedInboundEvent>[], reported);
        store.inbound.add(event('big'));
        // The second write is the one that sets it aside.
        clearing.onAsked = () {
          if (clearing.asked.length == 2) pipe2.discardRunning();
        };

        await pipe2.processQueue();
        await ackOutbound.flush();
        await Future<void>.delayed(const Duration(milliseconds: 20));
        expect(clearing.asked, hasLength(2));
        expect(reported, isEmpty);
        expect(acked(), isEmpty);
        pipe2.dispose();
      });

      test('one whose store is cleared while the host writes it down is not written, told or acknowledged', () async {
        for (final bool isFailing in <bool>[false, true]) {
          final _FailingWrites watched = store = _FailingWrites();
          codecs.register(TestEventTypes.directMessage, _TooLargeCodec());
          final List<QuarantinedInboundEvent> reported = <QuarantinedInboundEvent>[];
          late final InboundPipe pipe2;
          pipe2 = build(
            <QuarantinedInboundEvent>[],
            reported,
            isFailing: () {
              pipe2.discardRunning();
              return isFailing;
            },
          );
          store.inbound.add(event('big'));

          await pipe2.processQueue();
          await Future<void>.delayed(const Duration(milliseconds: 20));
          expect(watched.asked, hasLength(1), reason: 'only that it is refused, before the host was asked');
          expect(reported, isEmpty);
          expect(acked(), isEmpty);
          pipe2.dispose();
        }
      });

      test('a host that clears the store when it is told gets no acknowledgement sent', () async {
        codecs.register(TestEventTypes.directMessage, _TooLargeCodec());
        final List<QuarantinedInboundEvent> reported = <QuarantinedInboundEvent>[];
        late final InboundPipe pipe2;
        pipe2 = build(<QuarantinedInboundEvent>[], reported, onReported: () => pipe2.discardRunning());
        store.inbound.add(event('big'));

        await pipe2.processQueue();
        await Future<void>.delayed(const Duration(milliseconds: 20));
        expect(reported, hasLength(1));
        expect(acked(), isEmpty);
        pipe2.dispose();
      });

      test('a store that fails before the host is asked uses up none of its tries', () async {
        store = _FailingWrites()..failures = 2;
        codecs.register(TestEventTypes.directMessage, _TooLargeCodec());
        final List<QuarantinedInboundEvent> before = <QuarantinedInboundEvent>[];
        final InboundPipe pipe2 = build(before, <QuarantinedInboundEvent>[], isFailing: () => true);
        store.inbound.add(event('big'));
        clock.advance(const Duration(days: 8));
        for (int pass = 0; pass < 12; pass++) {
          await pipe2.processQueue();
          clock.advance(const Duration(hours: 1));
        }
        expect(before, hasLength(8));
        expect(store.inbound, isEmpty, reason: 'set aside, and older than what is kept');
        pipe2.dispose();
      });

      test('a store that fails altogether at a later try: it goes on when the store works again, without a restart', () async {
        final _FailingWrites failing = store = _FailingWrites();
        final _TooLargeCodec codec = _TooLargeCodec();
        codecs.register(TestEventTypes.directMessage, codec);
        final List<QuarantinedInboundEvent> before = <QuarantinedInboundEvent>[];
        final List<QuarantinedInboundEvent> reported = <QuarantinedInboundEvent>[];
        bool isHostFailing = true;
        final InboundPipe pipe2 = build(before, reported, isFailing: () => isHostFailing);
        store.inbound.add(event('big'));
        await pipe2.processQueue();
        expect(row('big').lastError, contains('refused'));

        isHostFailing = false;
        failing.failures = 1 << 30;
        for (int pass = 0; pass < 3; pass++) {
          clock.advance(const Duration(hours: 1));
          await pipe2.processQueue();
        }
        expect(reported, isEmpty);
        failing.failures = 0;
        for (int pass = 0; pass < 2; pass++) {
          clock.advance(const Duration(hours: 1));
          await pipe2.processQueue();
        }
        expect(codec.decodes, 1);
        expect(reported.single.isFinal, isTrue);
        expect(row('big').status, InboundEntryStatus.failed);
        pipe2.dispose();
      });

      test('a host that never can is not asked for ever: after seven days it is set aside', () async {
        codecs.register(TestEventTypes.directMessage, _TooLargeCodec());
        final List<QuarantinedInboundEvent> before = <QuarantinedInboundEvent>[];
        final InboundPipe pipe2 = build(before, <QuarantinedInboundEvent>[], isFailing: () => true);
        store.inbound.add(event('big'));

        for (int pass = 0; pass < 10; pass++) {
          await pipe2.processQueue();
          clock.advance(const Duration(hours: 1));
        }
        expect(before, hasLength(10));
        expect(row('big').status, InboundEntryStatus.pending);

        clock.advance(const Duration(days: 7));
        await pipe2.processQueue();
        await Future<void>.delayed(const Duration(milliseconds: 20));
        expect(before, hasLength(11));
        expect(row('big').status, InboundEntryStatus.failed);
        expect(acked().join(), contains('big'));
        pipe2.dispose();
      });

      test('any other lost event is not final', () async {
        codecs.register(TestEventTypes.directMessage, _QuarantineCodec());
        final List<QuarantinedInboundEvent> before = <QuarantinedInboundEvent>[];
        final InboundPipe pipe2 = build(before, <QuarantinedInboundEvent>[]);
        store.inbound.add(event('lost'));
        await pipe2.processQueue();
        expect(before.single.isFinal, isFalse);
        pipe2.dispose();
      });
    });

    group('PRD-235 IT-8 — onQuarantined callback', () {
      test('fires for a decrypt-quarantine, carrying the event id + sender + timestamp', () async {
        final List<QuarantinedInboundEvent> quarantined = <QuarantinedInboundEvent>[];
        codecs.register(TestEventTypes.directMessage, _QuarantineCodec());
        final InboundPipe pipe2 = InboundPipe(
          transport: transport,
          store: store,
          codecs: codecs,
          dispatcher: dispatcher,
          ackOutbound: ackOutbound,
          clock: clock,
          registry: kTestEventTypeRegistry,
          onQuarantined: quarantined.add,
        );
        store.inbound.add(
          const InboundEntry(eventId: 'q1', eventName: 'direct_message', rawData: '{}', senderAddr: 'peer::d1', timestamp: 1000),
        );

        await pipe2.processQueue();
        await Future<void>.delayed(const Duration(milliseconds: 20));

        expect(quarantined, hasLength(1));
        expect(quarantined.single.eventId, 'q1');
        expect(quarantined.single.senderAddr, 'peer::d1');
        expect(quarantined.single.timestamp, 1000);
        pipe2.dispose();
      });

      test('does NOT fire for a duplicate-class failure (already-received content, not a hole)', () async {
        final List<QuarantinedInboundEvent> quarantined = <QuarantinedInboundEvent>[];
        codecs.register(TestEventTypes.directMessage, _DuplicateCodec());
        final InboundPipe pipe2 = InboundPipe(
          transport: transport,
          store: store,
          codecs: codecs,
          dispatcher: dispatcher,
          ackOutbound: ackOutbound,
          clock: clock,
          registry: kTestEventTypeRegistry,
          onQuarantined: quarantined.add,
        );
        store.inbound.add(
          const InboundEntry(eventId: 'dup1', eventName: 'direct_message', rawData: '{}', senderAddr: 'peer::d1', timestamp: 1000),
        );

        await pipe2.processQueue();
        await Future<void>.delayed(const Duration(milliseconds: 20));

        expect(quarantined, isEmpty);
        pipe2.dispose();
      });

      test('PRD-235D IT-1 — fires on retryable EXHAUSTION so a retried-to-death hole is not silently dropped', () async {
        final List<QuarantinedInboundEvent> quarantined = <QuarantinedInboundEvent>[];
        codecs.register(TestEventTypes.directMessage, _DecryptFailureCodec(InboundRetryClass.retryable));
        final InboundPipe pipe2 = InboundPipe(
          transport: transport,
          store: store,
          codecs: codecs,
          dispatcher: dispatcher,
          ackOutbound: ackOutbound,
          clock: clock,
          registry: kTestEventTypeRegistry,
          onQuarantined: quarantined.add,
        );
        store.inbound.add(
          const InboundEntry(eventId: 'rx1', eventName: 'direct_message', rawData: '{}', senderAddr: 'peer::d1', timestamp: 1000),
        );

        // Drain past each backoff until the attempt cap converts the retry into a
        // quarantine (mirrors the IT-2a exhaustion test).
        for (int i = 0; i < 12; i++) {
          await pipe2.processQueue();
          if (store.inbound.single.status == InboundEntryStatus.failed) break;
          clock.advance(const Duration(minutes: 10));
        }
        await Future<void>.delayed(const Duration(milliseconds: 20));

        expect(store.inbound.single.status, InboundEntryStatus.failed, reason: 'exhausted → quarantined (kept, never deleted)');
        // Before IT-1 the exhaustion path only markQuarantined'd — a silent drop.
        expect(quarantined, hasLength(1), reason: 'exhaustion must surface a placeholder + nack, not a silent hole');
        expect(quarantined.single.eventId, 'rx1');
        expect(quarantined.single.senderAddr, 'peer::d1');
        expect(quarantined.single.timestamp, 1000);
        expect(quarantined.single.reason, contains('retries-exhausted'));
        expect(quarantined.single.groupId, isNull, reason: 'the retryable class is pairwise-only');
        pipe2.dispose();
      });

      test('PRD-241 IT-0 — forwards the cleartext groupId for a GROUP (Sender-Key) hole', () async {
        final List<QuarantinedInboundEvent> quarantined = <QuarantinedInboundEvent>[];
        codecs.register(TestEventTypes.directMessage, _GroupQuarantineCodec('group-xyz'));
        final InboundPipe pipe2 = InboundPipe(
          transport: transport,
          store: store,
          codecs: codecs,
          dispatcher: dispatcher,
          ackOutbound: ackOutbound,
          clock: clock,
          registry: kTestEventTypeRegistry,
          onQuarantined: quarantined.add,
        );
        store.inbound.add(
          const InboundEntry(eventId: 'g1', eventName: 'direct_message', rawData: '{}', senderAddr: 'peer::d1', timestamp: 1000),
        );

        await pipe2.processQueue();
        await Future<void>.delayed(const Duration(milliseconds: 20));

        expect(quarantined, hasLength(1));
        // The group id (cleartext, from the group frame) reaches the app so it can
        // place the placeholder in the group and nack the sender for a re-exchange.
        expect(quarantined.single.groupId, 'group-xyz');
        pipe2.dispose();
      });

      test('PRD-241 IT-0 — a pairwise (non-group) quarantine has a null groupId', () async {
        final List<QuarantinedInboundEvent> quarantined = <QuarantinedInboundEvent>[];
        codecs.register(TestEventTypes.directMessage, _QuarantineCodec());
        final InboundPipe pipe2 = InboundPipe(
          transport: transport,
          store: store,
          codecs: codecs,
          dispatcher: dispatcher,
          ackOutbound: ackOutbound,
          clock: clock,
          registry: kTestEventTypeRegistry,
          onQuarantined: quarantined.add,
        );
        store.inbound.add(
          const InboundEntry(eventId: 'p1', eventName: 'direct_message', rawData: '{}', senderAddr: 'peer::d1', timestamp: 1000),
        );

        await pipe2.processQueue();
        await Future<void>.delayed(const Duration(milliseconds: 20));

        expect(quarantined, hasLength(1));
        expect(quarantined.single.groupId, isNull);
        pipe2.dispose();
      });

      test('PRD-261 IT-3 — forwards the cleartext chat id for a PAIRWISE hole (payload opaque, no group frame)', () async {
        final List<QuarantinedInboundEvent> quarantined = <QuarantinedInboundEvent>[];
        // A pairwise decoder → groupId is null (no group frame to read), but the
        // wire carried a cleartext `into` chat id, persisted on the entry.
        codecs.register(TestEventTypes.directMessage, _QuarantineCodec());
        final InboundPipe pipe2 = InboundPipe(
          transport: transport,
          store: store,
          codecs: codecs,
          dispatcher: dispatcher,
          ackOutbound: ackOutbound,
          clock: clock,
          registry: kTestEventTypeRegistry,
          onQuarantined: quarantined.add,
        );
        store.inbound.add(
          const InboundEntry(
            eventId: 'pg1',
            eventName: 'direct_message',
            rawData: '{}',
            senderAddr: 'peer::d1',
            timestamp: 1000,
            cleartextChatId: 'group-pairwise',
          ),
        );

        await pipe2.processQueue();
        await Future<void>.delayed(const Duration(milliseconds: 20));

        expect(quarantined, hasLength(1));
        // groupId stays null (nothing decrypted), but the routing hint reaches the
        // app so it can nack in the group instead of a phantom 1:1 (D1).
        expect(quarantined.single.groupId, isNull);
        expect(quarantined.single.cleartextChatId, 'group-pairwise');
        pipe2.dispose();
      });
    });

    group('AM-2611 — beforeQuarantine is awaited before a hole is retired', () {
      InboundPipe build({
        required List<String> order,
        Future<void> Function(QuarantinedInboundEvent)? before,
        Future<bool> Function(String)? wasContentCommitted,
      }) => InboundPipe(
        transport: transport,
        store: store,
        codecs: codecs,
        dispatcher: dispatcher,
        ackOutbound: ackOutbound,
        clock: clock,
        registry: kTestEventTypeRegistry,
        onQuarantined: (QuarantinedInboundEvent e) => order.add('onQuarantined ${e.eventId}'),
        beforeQuarantine: before,
        wasContentCommitted: wasContentCommitted,
        awaitInboundCommit: (EventType t) => t == TestEventTypes.directMessage,
      );
      InboundEntryStatus statusOf(String id) => store.inbound.singleWhere((InboundEntry e) => e.eventId == id).status;

      test('a decrypt-quarantine: the hook runs while the row is still un-retired, then the row is retired and reported', () async {
        final List<String> order = <String>[];
        codecs.register(TestEventTypes.directMessage, _QuarantineCodec());
        final InboundPipe pipe2 = build(
          order: order,
          before: (QuarantinedInboundEvent e) async {
            order.add('before ${e.eventId} row=${statusOf(e.eventId).name}');
            await Future<void>.delayed(const Duration(milliseconds: 5));
          },
        );
        store.inbound.add(
          const InboundEntry(eventId: 'bq1', eventName: 'direct_message', rawData: '{}', senderAddr: 'peer::d1', timestamp: 1000),
        );

        await pipe2.processQueue();

        expect(order, <String>['before bq1 row=processing', 'onQuarantined bq1'], reason: 'awaited before the retirement, then reported');
        expect(statusOf('bq1'), InboundEntryStatus.failed);
        pipe2.dispose();
      });

      test('a hook that throws leaves the row un-retired and rescheduled; the next pass reports it again and retires it', () async {
        final List<String> order = <String>[];
        bool failing = true;
        codecs.register(TestEventTypes.directMessage, _QuarantineCodec());
        final InboundPipe pipe2 = build(
          order: order,
          before: (QuarantinedInboundEvent e) async {
            order.add('before ${e.eventId}');
            if (failing) {
              throw StateError('placeholder write failed');
            }
          },
        );
        store.inbound.add(
          const InboundEntry(eventId: 'bq2', eventName: 'direct_message', rawData: '{}', senderAddr: 'peer::d1', timestamp: 1000),
        );

        await pipe2.processQueue();

        final InboundEntry kept = store.inbound.single;
        expect(kept.status, InboundEntryStatus.pending, reason: 'not retired: rescheduled like a processing failure');
        expect(kept.attempts, 1);
        expect(kept.lastError, contains('before-quarantine failed'));
        expect(order, <String>['before bq2'], reason: 'never reported as retired');

        failing = false;
        clock.advance(const Duration(hours: 1));
        await pipe2.processQueue();
        expect(order, <String>['before bq2', 'before bq2', 'onQuarantined bq2']);
        expect(statusOf('bq2'), InboundEntryStatus.failed);
        pipe2.dispose();
      });

      test('at the retry cap a throwing hook reschedules without counting; the row is never retired while it throws', () async {
        final List<String> order = <String>[];
        codecs.register(TestEventTypes.directMessage, _DecryptFailureCodec(InboundRetryClass.retryable));
        final InboundPipe pipe2 = build(
          order: order,
          before: (QuarantinedInboundEvent e) async {
            order.add('before ${e.eventId} row=${statusOf(e.eventId).name}');
            throw StateError('placeholder write failed');
          },
        );
        store.inbound.add(
          const InboundEntry(
            eventId: 'bq3',
            eventName: 'direct_message',
            rawData: '{}',
            senderAddr: 'peer::d1',
            timestamp: 1000,
            attempts: 7,
          ),
        );

        await pipe2.processQueue();

        final InboundEntry kept = store.inbound.single;
        expect(kept.status, InboundEntryStatus.pending);
        expect(kept.attempts, 7, reason: 'rescheduled at the cap without counting');
        expect(order, <String>['before bq3 row=processing']);
        pipe2.dispose();
      });

      test(
        'a downstream failure (confirmFailed): the hook first; if it throws the row is rescheduled, not retired, where it can be reported again',
        () async {
          final List<String> order = <String>[];
          bool failing = true;
          final InboundPipe pipe2 = build(
            order: order,
            wasContentCommitted: (String _) async => false,
            before: (QuarantinedInboundEvent e) async {
              order.add('before ${e.eventId} row=${statusOf(e.eventId).name}');
              if (failing) {
                throw StateError('placeholder write failed');
              }
            },
          );
          store.inbound.add(
            const InboundEntry(eventId: 'bq4', eventName: 'direct_message', rawData: '{}', senderAddr: 'peer::d1', timestamp: 1000),
          );
          store.inbound.add(
            const InboundEntry(eventId: 'bq5', eventName: 'direct_message', rawData: '{}', senderAddr: 'peer::d1', timestamp: 1001),
          );
          await pipe2.processQueue();
          expect(statusOf('bq4'), InboundEntryStatus.processing);

          await pipe2.confirmFailed('bq4', 'disk full');
          expect(statusOf('bq4'), InboundEntryStatus.pending, reason: 'not retired');
          expect(order, <String>['before bq4 row=processing']);

          failing = false;
          await pipe2.confirmFailed('bq5', 'disk full');
          expect(order, <String>['before bq4 row=processing', 'before bq5 row=processing', 'onQuarantined bq5']);
          expect(statusOf('bq5'), InboundEntryStatus.failed);
          pipe2.dispose();
        },
      );

      test('no hook: unchanged — retired and reported', () async {
        final List<String> order = <String>[];
        codecs.register(TestEventTypes.directMessage, _QuarantineCodec());
        final InboundPipe pipe2 = build(order: order);
        store.inbound.add(
          const InboundEntry(eventId: 'bq6', eventName: 'direct_message', rawData: '{}', senderAddr: 'peer::d1', timestamp: 1000),
        );

        await pipe2.processQueue();
        await pipe2.confirmFailed('nothing', 'x');

        expect(order, <String>['onQuarantined bq6']);
        expect(statusOf('bq6'), InboundEntryStatus.failed);
        pipe2.dispose();
      });
    });

    group('PRD-261 IT-1 — a group `duplicate` is promoted ONLY when an ATOMIC marker proves it was never committed', () {
      // Commit-ledger ON for the durable content type + an injected atomic
      // committed marker (mirrors the app's wasContentCommitted). The pipe never
      // consults the racy comm_pipe dedup ledger for this decision (that ledger
      // is written post-commit, so it read false in the crash window and deleted
      // a healthy chain — the reverted-G2 loss).
      InboundPipe buildLedgerPipe(
        List<QuarantinedInboundEvent> quarantined, {
        Future<bool> Function(String eventId)? wasContentCommitted,
      }) => InboundPipe(
        transport: transport,
        store: store,
        codecs: codecs,
        dispatcher: dispatcher,
        ackOutbound: ackOutbound,
        clock: clock,
        registry: kTestEventTypeRegistry,
        onQuarantined: quarantined.add,
        ackAfterDecode: () => true,
        awaitInboundCommit: (EventType t) => t == TestEventTypes.directMessage,
        wasContentCommitted: wasContentCommitted,
      );

      List<Object?> ackEventsSent() => ackTransport.sentBatches
          .expand((List<OutboundEnvelope> batch) => batch)
          .where((OutboundEnvelope event) => event.type == EventType.commPipeAck.wireValue)
          .toList();

      test('NO atomic marker wired (production posture) → a group duplicate is NOT promoted (never deletes a healthy chain)', () async {
        final List<QuarantinedInboundEvent> quarantined = <QuarantinedInboundEvent>[];
        codecs.register(TestEventTypes.directMessage, _GroupDuplicateCodec('group-x'));
        // wasContentCommitted == null: we cannot PROVE never-committed, so we must
        // not promote (a false "never-committed" would nack → delete a healthy
        // chain in the [content-commit, marker-write) crash window). This is the
        // must-fix: the old code consulted the racy dedup ledger and DID promote.
        final InboundPipe pipe2 = buildLedgerPipe(quarantined);
        store.inbound.add(
          const InboundEntry(eventId: 'dup-noatomic', eventName: 'direct_message', rawData: '{}', senderAddr: 'peer::d1', timestamp: 1000),
        );

        await pipe2.processQueue();
        await Future<void>.delayed(const Duration(milliseconds: 20));

        expect(quarantined, isEmpty, reason: 'without an atomic committed marker the promotion must NOT fire (no destructive nack)');
        expect(ackEventsSent(), isEmpty);
        pipe2.dispose();
      });

      test('atomic marker says NEVER committed → the group duplicate is promoted (placeholder + nack WITH groupId + ACK)', () async {
        final List<QuarantinedInboundEvent> quarantined = <QuarantinedInboundEvent>[];
        codecs.register(TestEventTypes.directMessage, _GroupDuplicateCodec('group-behind-chain'));
        final InboundPipe pipe2 = buildLedgerPipe(quarantined, wasContentCommitted: (String _) async => false);
        store.inbound.add(
          const InboundEntry(eventId: 'dup-hole', eventName: 'direct_message', rawData: '{}', senderAddr: 'peer::d1', timestamp: 1000),
        );

        await pipe2.processQueue();
        await Future<void>.delayed(const Duration(milliseconds: 20));

        expect(quarantined, hasLength(1), reason: 'a provably never-committed behind-chain duplicate is a hole');
        expect(quarantined.single.eventId, 'dup-hole');
        expect(quarantined.single.groupId, 'group-behind-chain');
        expect(ackEventsSent(), isNotEmpty, reason: 'terminal hole handed to recovery → ACK');
        pipe2.dispose();
      });

      test('RIGHT WINDOW — atomic marker says COMMITTED (crash after content commit, before ledger) → benign no-op', () async {
        final List<QuarantinedInboundEvent> quarantined = <QuarantinedInboundEvent>[];
        codecs.register(TestEventTypes.directMessage, _GroupDuplicateCodec('group-healthy'));
        // The content committed (the atomic marker keyed by wire eventId is set),
        // even though the comm_pipe dedup ledger was NOT yet written (recordProcessed
        // never called) — the exact crash window. The atomic marker says committed
        // → NO promotion, NO nack, NO deleteGroupSenderKey on the healthy chain.
        final InboundPipe pipe2 = buildLedgerPipe(quarantined, wasContentCommitted: (String id) async => id == 'dup-committed');
        store.inbound.add(
          const InboundEntry(eventId: 'dup-committed', eventName: 'direct_message', rawData: '{}', senderAddr: 'peer::d1', timestamp: 1000),
        );

        await pipe2.processQueue();
        await Future<void>.delayed(const Duration(milliseconds: 20));

        expect(
          quarantined,
          isEmpty,
          reason: 'a committed replay in the crash window must NOT nack — the atomic marker keeps G1 from deleting a healthy chain',
        );
        expect(ackEventsSent(), isEmpty, reason: 'a committed replay is left the benign no-op it was pre-IT-1');
        pipe2.dispose();
      });

      test('with the commit-ledger OFF, a group duplicate stays benign (gating preserved)', () async {
        final List<QuarantinedInboundEvent> quarantined = <QuarantinedInboundEvent>[];
        codecs.register(TestEventTypes.directMessage, _GroupDuplicateCodec('group-x'));
        // awaitInboundCommit defaults OFF → the promotion is never considered,
        // even if an atomic marker were provided.
        final InboundPipe pipe2 = InboundPipe(
          transport: transport,
          store: store,
          codecs: codecs,
          dispatcher: dispatcher,
          ackOutbound: ackOutbound,
          clock: clock,
          registry: kTestEventTypeRegistry,
          onQuarantined: quarantined.add,
          wasContentCommitted: (String _) async => false,
        );
        store.inbound.add(
          const InboundEntry(eventId: 'dup-off', eventName: 'direct_message', rawData: '{}', senderAddr: 'peer::d1', timestamp: 1000),
        );

        await pipe2.processQueue();
        await Future<void>.delayed(const Duration(milliseconds: 20));

        expect(quarantined, isEmpty, reason: 'IT-1 only acts when the commit-ledger is on (its precondition)');
        pipe2.dispose();
      });
    });

    group('PRD-235B Phase C — commit-ledger + awaitable dispatch', () {
      // A pipe that treats `direct_message` (only) as a DURABLE event: its row
      // is kept `processing` until the app confirms a durable commit.
      InboundPipe buildDurablePipe() => InboundPipe(
        transport: transport,
        store: store,
        codecs: codecs,
        dispatcher: dispatcher,
        ackOutbound: ackOutbound,
        clock: clock,
        registry: kTestEventTypeRegistry,
        awaitInboundCommit: (EventType t) => t == TestEventTypes.directMessage,
      );

      // AM-2066 — the retain decision must reach the subscriber as DATA.
      // Previously the pipe decided here and the app re-derived the same
      // decision from a live flag; a flip in between orphaned the row.
      test('the dispatched envelope carries the retain decision the pipe acted on', () async {
        final InboundPipe durablePipe = buildDurablePipe();
        final List<Envelope> received = <Envelope>[];
        dispatcher.subscribe(EventChannel.message).listen(received.add);
        store.inbound.add(const InboundEntry(eventId: 'c1', eventName: 'direct_message', rawData: '{}', senderAddr: 's1', timestamp: 1000));
        store.inbound.add(
          const InboundEntry(eventId: 'c2', eventName: 'location_message', rawData: '{}', senderAddr: 's1', timestamp: 1001),
        );

        await durablePipe.processQueue();
        await Future<void>.delayed(const Duration(milliseconds: 20));

        expect(received.singleWhere((Envelope e) => e.id == 'c1').awaitsDurableCommit, isTrue);
        expect(
          received.singleWhere((Envelope e) => e.id == 'c2').awaitsDurableCommit,
          isFalse,
          reason: 'this pipe only treats direct_message as durable',
        );
        durablePipe.dispose();
      });

      // AM-2066 — the ingest→dispatch flip. Ingest with the ledger ON defers
      // the dedup record to the commit confirmation; if the ledger is OFF by
      // the time the row is dispatched, the row is swept on the legacy grace
      // path and the id would be left in NO ledger at all — permanently
      // re-ingestible, and re-processable by any later redelivery.
      test('a durable-content id dispatched down the non-durable branch is still deduped', () async {
        bool ledgerOn = true;
        final InboundPipe flipPipe = InboundPipe(
          transport: transport,
          store: store,
          codecs: codecs,
          dispatcher: dispatcher,
          ackOutbound: ackOutbound,
          clock: clock,
          registry: kTestEventTypeRegistry,
          awaitInboundCommit: (EventType t) => ledgerOn && t == TestEventTypes.directMessage,
          isDurableContent: (EventType t) => t == TestEventTypes.directMessage,
        );
        // Stored while the ledger was on → the dedup record was deferred.
        store.inbound.add(
          const InboundEntry(eventId: 'flip', eventName: 'direct_message', rawData: '{}', senderAddr: 's1', timestamp: 1000),
        );
        expect(await store.isDuplicate('flip'), isFalse);

        ledgerOn = false; // the server flips the flag between ingest and dispatch
        await flipPipe.processQueue();
        await Future<void>.delayed(const Duration(milliseconds: 20));

        expect(
          await store.isDuplicate('flip'),
          isTrue,
          reason: 'the row is about to be swept — its id must not be left unrecorded in every ledger',
        );
        flipPipe.dispose();
      });

      test('a durable event is dispatched but its row is kept PROCESSING until commit-confirmed', () async {
        final InboundPipe durablePipe = buildDurablePipe();
        final List<Envelope> received = <Envelope>[];
        dispatcher.subscribe(EventChannel.message).listen(received.add);
        store.inbound.add(
          const InboundEntry(eventId: 'd1', eventName: 'direct_message', rawData: '{"text":"hi"}', senderAddr: 's1', timestamp: 1000),
        );

        await durablePipe.processQueue();
        await Future<void>.delayed(const Duration(milliseconds: 20));

        // Dispatched to subscribers...
        expect(received.map((Envelope e) => e.id), <String>['d1']);
        // ...but the row is retained as PROCESSING (not `processed`), so the
        // grace sweep can never remove it before the app confirms the commit.
        expect(store.inbound.single.status, InboundEntryStatus.processing);

        // A second pass runs deleteDispatched at its start; the durable row
        // survives it and is NOT re-dispatched within the session.
        await durablePipe.processQueue();
        expect(store.inbound, hasLength(1));
        expect(received, hasLength(1));
        durablePipe.dispose();
      });

      test('confirmCommitted deletes the retained row and records the dedup ledger', () async {
        final InboundPipe durablePipe = buildDurablePipe();
        store.inbound.add(const InboundEntry(eventId: 'd2', eventName: 'direct_message', rawData: '{}', senderAddr: 's1', timestamp: 1000));

        await durablePipe.processQueue();
        expect(store.inbound.single.status, InboundEntryStatus.processing);
        // The ledger is empty pre-commit — a redelivery now would NOT be deduped.
        expect(await store.isDuplicate('d2'), isFalse);

        await durablePipe.confirmCommitted('d2');

        expect(store.inbound, isEmpty); // row removed on confirmed commit
        expect(await store.isDuplicate('d2'), isTrue); // ledger recorded post-commit
        durablePipe.dispose();
      });

      // AM-1925 — a downstream commit FAILURE must retire the row with its real
      // reason instead of leaving it to be re-decrypted into a false duplicate.
      group('AM-1925 — confirmFailed', () {
        InboundPipe buildDurablePipeWithQuarantine(List<QuarantinedInboundEvent> quarantined) => InboundPipe(
          transport: transport,
          store: store,
          codecs: codecs,
          dispatcher: dispatcher,
          ackOutbound: ackOutbound,
          clock: clock,
          registry: kTestEventTypeRegistry,
          onQuarantined: quarantined.add,
          awaitInboundCommit: (EventType t) => t == TestEventTypes.directMessage,
        );

        test('retires the row as FAILED carrying the real downstream reason', () async {
          final List<QuarantinedInboundEvent> quarantined = <QuarantinedInboundEvent>[];
          final InboundPipe durablePipe = buildDurablePipeWithQuarantine(quarantined);
          store.inbound.add(
            const InboundEntry(eventId: 'df1', eventName: 'direct_message', rawData: '{}', senderAddr: 's1', timestamp: 1000),
          );

          await durablePipe.processQueue();
          expect(store.inbound.single.status, InboundEntryStatus.processing);

          await durablePipe.confirmFailed('df1', "type 'Null' is not a subtype of type 'String' in type cast");

          final InboundEntry row = store.inbound.single;
          expect(row.status, InboundEntryStatus.failed);
          expect(row.lastError, contains("type 'Null' is not a subtype"));
          expect(
            row.lastError,
            isNot(contains('duplicate')),
            reason: 'the whole point: the breadcrumb names the real failure, not decrypt-duplicate',
          );
          durablePipe.dispose();
        });

        test('surfaces the event as a hole so the app can place a placeholder', () async {
          final List<QuarantinedInboundEvent> quarantined = <QuarantinedInboundEvent>[];
          final InboundPipe durablePipe = buildDurablePipeWithQuarantine(quarantined);
          store.inbound.add(
            const InboundEntry(
              eventId: 'df2',
              eventName: 'direct_message',
              rawData: '{}',
              senderAddr: 'peer::d1',
              timestamp: 1000,
              cleartextChatId: 'chat-7',
            ),
          );

          await durablePipe.processQueue();
          await durablePipe.confirmFailed('df2', 'disk full');

          expect(quarantined, hasLength(1), reason: 'a silent quarantine is exactly what AM-1925 is about');
          expect(quarantined.single.eventId, 'df2');
          expect(quarantined.single.senderAddr, 'peer::d1');
          // PRD-261 IT-3 — routes the placeholder to the right chat.
          expect(quarantined.single.cleartextChatId, 'chat-7');
          expect(quarantined.single.reason, contains('disk full'));
          // The quarantine transition itself must not drop the routing columns:
          // a later reader (a placeholder re-route, a forensic dump) still needs
          // them. The SQLite store only UPDATEs the status, so the in-memory
          // fake must behave the same way.
          final InboundEntry row = store.inbound.single;
          expect(row.status, InboundEntryStatus.failed);
          expect(row.cleartextChatId, 'chat-7', reason: 'a status transition must preserve persisted columns');
          durablePipe.dispose();
        });

        test('the retired row is never re-dispatched, even across a requeue', () async {
          final List<QuarantinedInboundEvent> quarantined = <QuarantinedInboundEvent>[];
          final InboundPipe durablePipe = buildDurablePipeWithQuarantine(quarantined);
          final List<Envelope> received = <Envelope>[];
          dispatcher.subscribe(EventChannel.message).listen(received.add);
          store.inbound.add(
            const InboundEntry(eventId: 'df3', eventName: 'direct_message', rawData: '{"text":"hi"}', senderAddr: 's1', timestamp: 1000),
          );

          await durablePipe.processQueue();
          await Future<void>.delayed(const Duration(milliseconds: 20));
          expect(received, hasLength(1));

          await durablePipe.confirmFailed('df3', 'boom');
          // The pre-fix behaviour: requeueInFlight pulls in-flight rows back and
          // the next pass re-decrypts an already-advanced ratchet. A terminal row
          // must not be caught by that.
          await store.requeueInFlight();
          await durablePipe.processQueue();
          await Future<void>.delayed(const Duration(milliseconds: 20));

          expect(received, hasLength(1), reason: 'a terminal row must never re-enter the decrypt stage');
          durablePipe.dispose();
        });

        test('a stray call for an unknown event id is a safe no-op', () async {
          final List<QuarantinedInboundEvent> quarantined = <QuarantinedInboundEvent>[];
          final InboundPipe durablePipe = buildDurablePipeWithQuarantine(quarantined);

          await durablePipe.confirmFailed('never-seen', 'boom');

          expect(quarantined, isEmpty, reason: 'no row means nothing to route a placeholder against');
          durablePipe.dispose();
        });

        test('a repeated confirmFailed surfaces the hole only once', () async {
          final List<QuarantinedInboundEvent> quarantined = <QuarantinedInboundEvent>[];
          final InboundPipe durablePipe = buildDurablePipeWithQuarantine(quarantined);
          store.inbound.add(
            const InboundEntry(
              eventId: 'df4',
              eventName: 'direct_message',
              rawData: '{}',
              senderAddr: 'peer::d1',
              timestamp: 1000,
              cleartextChatId: 'chat-7',
            ),
          );

          await durablePipe.processQueue();
          await durablePipe.confirmFailed('df4', 'disk full');
          await durablePipe.confirmFailed('df4', 'disk full (late repeat)');

          // Not cosmetic: QuarantinePlaceholderService sends its group_key_nack
          // BEFORE the by-eventId placeholder idempotency check, so a duplicate
          // hole costs a real Sender-Key re-exchange and double-counts the
          // `quarantine_hole` canary.
          expect(quarantined, hasLength(1), reason: 'a duplicate hole re-sends the group_key_nack');
          final InboundEntry row = store.inbound.single;
          expect(row.status, InboundEntryStatus.failed);
          expect(row.lastError, contains('disk full'));
          expect(
            row.lastError,
            isNot(contains('late repeat')),
            reason: 'markQuarantined is PROCESSING-guarded, so the repeat wrote nothing',
          );
          durablePipe.dispose();
        });

        test('a row left PROCESSED by a mid-session ledger-flag flip still surfaces its hole', () async {
          final List<QuarantinedInboundEvent> quarantined = <QuarantinedInboundEvent>[];
          // Flag OFF at dispatch: the row takes the non-durable branch, and is
          // `processed` once its grace period is over.
          final InboundPipe nonDurablePipe = InboundPipe(
            transport: transport,
            store: store,
            codecs: codecs,
            dispatcher: dispatcher,
            ackOutbound: ackOutbound,
            clock: clock,
            registry: kTestEventTypeRegistry,
          );
          store.inbound.add(
            const InboundEntry(eventId: 'df5', eventName: 'direct_message', rawData: '{}', senderAddr: 'peer::d1', timestamp: 1000),
          );

          await nonDurablePipe.processQueue();
          await store.markDispatched('df5');
          expect(store.inbound.single.status, InboundEntryStatus.processed);
          nonDurablePipe.dispose();

          // `awaitInboundCommit` is read live, so the flag can be ON by the time
          // the app reports its commit failure. markQuarantined cannot retire a
          // PROCESSED row, so the content is genuinely lost — that hole is the
          // one thing left that can tell anyone.
          final InboundPipe durablePipe = buildDurablePipeWithQuarantine(quarantined);
          await durablePipe.confirmFailed('df5', 'disk full');

          expect(quarantined, hasLength(1), reason: 'suppressing this is the exact silence AM-1925 exists to end');
          expect(quarantined.single.eventId, 'df5');
          durablePipe.dispose();
        });
      });

      test('dedup ledger is deferred to commit for a durable event but recorded at receive for others', () async {
        final InboundPipe durablePipe = buildDurablePipe();
        await durablePipe.start(processInterval: const Duration(hours: 1));

        // Durable: stored but the ledger stays empty (deferred to confirmCommitted).
        transport.emit(const RawInboundEvent(id: 'd3', name: 'direct_message', data: '{}', senderAddr: 's1', timestamp: 1000));
        // Non-durable: dedup recorded at receive, exactly as before.
        transport.emit(const RawInboundEvent(id: 'p1', name: 'user_online', data: '{}', senderAddr: 's1', timestamp: 1000));
        await Future<void>.delayed(const Duration(milliseconds: 40));

        expect(store.inbound.any((InboundEntry e) => e.eventId == 'd3'), isTrue);
        expect(await store.isDuplicate('d3'), isFalse, reason: 'durable event: dedup deferred to post-commit');
        expect(await store.isDuplicate('p1'), isTrue, reason: 'non-durable event: dedup recorded at receive');
        durablePipe.dispose();
      });

      test('an un-confirmed durable row is requeued on restart and re-dispatched (no loss)', () async {
        final InboundPipe durablePipe = buildDurablePipe();
        final List<Envelope> received = <Envelope>[];
        dispatcher.subscribe(EventChannel.message).listen(received.add);
        store.inbound.add(const InboundEntry(eventId: 'd4', eventName: 'direct_message', rawData: '{}', senderAddr: 's1', timestamp: 1000));

        await durablePipe.processQueue(); // dispatch #1; row left PROCESSING
        await Future<void>.delayed(const Duration(milliseconds: 20));
        expect(received, hasLength(1));
        expect(store.inbound.single.status, InboundEntryStatus.processing);

        // Simulate a crash before the app's commit: relaunch's requeueInFlight
        // moves the PROCESSING row back to PENDING so it is re-delivered.
        expect(await store.requeueInFlight(), 1);

        await durablePipe.processQueue(); // dispatch #2 — the event is NOT lost
        await Future<void>.delayed(const Duration(milliseconds: 20));
        expect(received, hasLength(2));
        expect(received.every((Envelope e) => e.id == 'd4'), isTrue);
        durablePipe.dispose();
      });
    });

    // ── PRD-240 A2 — adaptive backlog drain ─────────────────────────

    group('PRD-240 A2 adaptive backlog drain', () {
      /// Seeds [count] pending noAck/plaintext rows directly into the store
      /// (bypassing the transport, so the wake signal is NOT set).
      void seedBacklog(int count) {
        for (int i = 0; i < count; i++) {
          store.inbound.add(
            InboundEntry(eventId: 'bulk-$i', eventName: 'user_online', rawData: '{}', senderAddr: 's1', timestamp: 1000 + i),
          );
        }
      }

      test('start-time drain clears a backlog beyond the old 50-batch cap in one burst', () async {
        // 5150 rows = 52 batches — over the previous maxBatches=50 bound.
        // The fixed test clock never advances, so the wall-time budget never
        // elapses and the burst must run to idle.
        seedBacklog(5150);
        final List<Envelope> received = <Envelope>[];
        dispatcher.subscribe(EventChannel.presence).listen(received.add);

        await pipe.start(processInterval: const Duration(hours: 1));
        await _untilReceived(received, 5150);

        expect(received, hasLength(5150), reason: 'no ticks fired — the start-time burst alone must drain all 52 batches');
      });

      test('one gated tick pass drains a multi-batch backlog instead of one batch per tick', () async {
        await pipe.start(processInterval: const Duration(seconds: 2));
        await Future<void>.delayed(const Duration(milliseconds: 50)); // let the (empty) start-drain settle

        final List<Envelope> received = <Envelope>[];
        dispatcher.subscribe(EventChannel.presence).listen(received.add);
        seedBacklog(550);
        // The transport ingest sets the wake signal the seeded rows bypass.
        transport.emit(const RawInboundEvent(id: 'wake', name: 'user_online', data: '{}', senderAddr: 's1', timestamp: 2000));

        // The old one-batch-per-tick pass needed six ticks for the 551 rows,
        // twelve seconds, and the wait ends after ten; the adaptive pass
        // drains them all on the first tick.
        await _untilReceived(received, 551);
        expect(received, hasLength(551));
      });

      test('the drain stops when the wall-time budget elapses and re-arms the wake signal', () async {
        final List<String> logLines = <String>[];
        // Replace the setUp pipe with a zero-budget one; dispose the old pipe
        // (which also disposes the shared dispatcher) and give the new pipe a
        // fresh dispatcher so tearDown cleans everything up exactly once.
        pipe.dispose();
        dispatcher = Dispatcher();
        pipe = InboundPipe(
          transport: transport,
          store: store,
          codecs: codecs,
          dispatcher: dispatcher,
          ackOutbound: ackOutbound,
          clock: clock,
          registry: kTestEventTypeRegistry,
          drainBudget: Duration.zero,
          onLog: (_, String msg) => logLines.add(msg),
        );
        seedBacklog(250);
        final List<Envelope> received = <Envelope>[];
        dispatcher.subscribe(EventChannel.presence).listen(received.add);

        // No ticks (1 h interval): the start-time burst runs one full batch,
        // then the zero budget stops it with 150 rows still pending.
        await pipe.start(processInterval: const Duration(hours: 1));
        await _untilReceived(received, 100);
        await Future<void>.delayed(const Duration(milliseconds: 200));

        expect(received, hasLength(100), reason: 'zero budget ⇒ exactly one batch per burst');
        expect(store.inbound.where((InboundEntry e) => e.status == InboundEntryStatus.pending), hasLength(150));
        expect(logLines.where((String l) => l.contains('adaptive drain budget exhausted')), isNotEmpty);
      });

      test('a budget-exhausted drain is resumed by the periodic tick until idle', () async {
        // Same replace-the-setUp-pipe pattern as above: dispose, then rebuild
        // with a fresh dispatcher so no stream controllers leak.
        pipe.dispose();
        dispatcher = Dispatcher();
        pipe = InboundPipe(
          transport: transport,
          store: store,
          codecs: codecs,
          dispatcher: dispatcher,
          ackOutbound: ackOutbound,
          clock: clock,
          registry: kTestEventTypeRegistry,
          drainBudget: Duration.zero,
        );
        seedBacklog(250);
        final List<Envelope> received = <Envelope>[];
        dispatcher.subscribe(EventChannel.presence).listen(received.add);

        // Zero budget caps each burst at one batch, but every exhausted burst
        // re-sets the wake signal, so successive 100 ms ticks finish the job.
        await pipe.start(processInterval: const Duration(milliseconds: 100));
        await _untilReceived(received, 250);

        expect(received, hasLength(250));
        expect(store.inbound.where((InboundEntry e) => e.status == InboundEntryStatus.pending), isEmpty);
      });
    });

    group('PRD-240 A4 batched dispatch fallback', () {
      test('a failed batched markDispatchedMany falls back to per-row updates in the same sweep', () async {
        final _FailingBatchDispatchStore failingStore = _FailingBatchDispatchStore();
        pipe.dispose();
        dispatcher = Dispatcher();
        pipe = InboundPipe(
          transport: transport,
          store: failingStore,
          codecs: codecs,
          dispatcher: dispatcher,
          ackOutbound: ackOutbound,
          clock: clock,
          registry: kTestEventTypeRegistry,
          handOverGrace: Duration.zero,
        );
        failingStore.inbound.addAll(const <InboundEntry>[
          InboundEntry(eventId: 'fb1', eventName: 'direct_message', rawData: '{"text":"a"}', senderAddr: 's1', timestamp: 1000),
          InboundEntry(eventId: 'fb2', eventName: 'direct_message', rawData: '{"text":"b"}', senderAddr: 's1', timestamp: 2000),
        ]);

        await pipe.processQueue();
        await pipe.processQueue();

        expect(failingStore.markDispatchedManyCalls, 1, reason: 'the batched variant was attempted first');
        expect(
          failingStore.inbound,
          isEmpty,
          reason: 'the per-row fallback advanced every dispatched row — none stays stuck PROCESSING for the session',
        );
      });
    });

    // ── AM-3269 — a failed catch-up drain must not read as an empty queue ──
    //
    // `fetch drain done: reason=… emitted=0` was written for a 524, a timeout
    // and a healthy empty queue alike, so no log filter and no dashboard could
    // tell a catch-up that never happened from one that found nothing.
    group('AM-3269: the pipe reports the drain outcome', () {
      late MockFetchInboundTransport fetch;
      late List<(LogLevel, String)> logs;
      late List<(FetchDrainResult, String)> seen;

      /// Builds the pipe AND STARTS it, then clears what the first-connect
      /// drain wrote. Started is not optional here: `_fetchSub` is created by
      /// [InboundPipe.start], and a drain with no live ingest is — correctly,
      /// since AM-3269 — reported as `truncated`.
      Future<InboundPipe> buildDrainPipe({FetchDrainObserver? observer}) async {
        pipe.dispose();
        pipe = InboundPipe(
          transport: transport,
          fetchTransport: fetch,
          store: store,
          codecs: codecs,
          dispatcher: dispatcher,
          ackOutbound: ackOutbound,
          clock: clock,
          registry: kTestEventTypeRegistry,
          onLog: (LogLevel level, String message) => logs.add((level, message)),
          onFetchDrain: observer,
        );
        await pipe.start(processInterval: const Duration(hours: 1));
        // The first-connect drain is fired unawaited inside [start]; let it
        // settle, then forget it so each test asserts on its own drain.
        await Future<void>.delayed(const Duration(milliseconds: 30));
        logs.clear();
        seen.clear();
        fetch.drainCalls.clear();
        return pipe;
      }

      List<RawInboundEvent> drainEvents(int count) => <RawInboundEvent>[
        for (int i = 1; i <= count; i++)
          RawInboundEvent(id: 'drain-$i', name: 'direct_message', data: '{}', senderAddr: 's1', timestamp: 1000 + i),
      ];

      setUp(() {
        fetch = MockFetchInboundTransport();
        logs = <(LogLevel, String)>[];
        seen = <(FetchDrainResult, String)>[];
      });

      tearDown(() async {
        await fetch.dispose();
      });

      test('T14: a failed drain logs INCOMPLETE and keeps the reason= label', () async {
        final InboundPipe drainPipe = await buildDrainPipe();
        fetch.nextResult = const FetchDrainResult(outcome: FetchDrainOutcome.timedOut);

        await drainPipe.drainPending();

        expect(fetch.drainCalls, hasLength(1), reason: 'the drain must actually reach the transport');
        final List<String> lines = logs.map(((LogLevel, String) l) => l.$2).toList();
        expect(lines.where((String l) => l.contains('fetch drain INCOMPLETE: reason=forced')), hasLength(1), reason: '$lines');
        expect(lines.singleWhere((String l) => l.contains('fetch drain INCOMPLETE')), contains('outcome=timedOut'));
        // The whole point: the completed-drain line a dashboard counts must
        // NOT be written for a drain that did not complete.
        expect(lines.where((String l) => l.contains('fetch drain done')), isEmpty, reason: '$lines');
        expect(
          logs.singleWhere(((LogLevel, String) l) => l.$2.contains('fetch drain INCOMPLETE')).$1,
          LogLevel.warn,
          reason: 'an invisible failure is the defect; it must be greppable at warn or above',
        );
      });

      test('T15: a completed drain keeps the fetch drain done: reason=… emitted=… shape', () async {
        final InboundPipe drainPipe = await buildDrainPipe();
        fetch.enqueueBatch(drainEvents(2));

        await drainPipe.drainPending();

        final List<String> lines = logs.map(((LogLevel, String) l) => l.$2).toList();
        final String done = lines.singleWhere((String l) => l.contains('fetch drain done'), orElse: () => '');
        // Existing log analysis greps these two fields — keep them.
        expect(done, contains('fetch drain done: reason=forced'));
        expect(done, contains('emitted=2'));
        expect(done, contains('outcome=drained'));
        expect(lines.where((String l) => l.contains('fetch drain INCOMPLETE')), isEmpty);
      });

      test('T16: the observer is called exactly once with the outcome and the reason', () async {
        final InboundPipe drainPipe = await buildDrainPipe(observer: (FetchDrainResult r, String reason) => seen.add((r, reason)));
        fetch.nextResult = const FetchDrainResult(outcome: FetchDrainOutcome.httpError, statusCode: 524);

        await drainPipe.drainPending();

        expect(seen, hasLength(1));
        expect(seen.single.$1.outcome, FetchDrainOutcome.httpError);
        expect(seen.single.$1.statusCode, 524);
        expect(seen.single.$2, 'forced');
      });

      test('T16b: the observer fires for a COMPLETED drain too — one per drain, not one per failure', () async {
        final InboundPipe drainPipe = await buildDrainPipe(observer: (FetchDrainResult r, String reason) => seen.add((r, reason)));
        fetch.enqueueBatch(drainEvents(2));

        await drainPipe.drainPending();

        expect(seen, hasLength(1));
        expect(seen.single.$1.outcome, FetchDrainOutcome.drained);
        expect(seen.single.$1.emitted, 2);
        expect(seen.single.$1.isComplete, isTrue);
        expect(seen.single.$2, 'forced');
      });

      test('T17: a throwing observer does not break the drain', () async {
        final InboundPipe drainPipe = await buildDrainPipe(observer: (FetchDrainResult _, String __) => throw StateError('sink down'));
        fetch.enqueueBatch(drainEvents(1));

        // A `Logger()` that is not yet initialised at cold start must never
        // take down the first-connect drain — the most important one there is.
        expect(await drainPipe.drainPending(), 1);
      });

      test('T18: InboundPipe.drainPending still returns the emitted count', () async {
        final InboundPipe drainPipe = await buildDrainPipe();
        fetch.enqueueBatch(drainEvents(3));

        expect(await drainPipe.drainPending(), 3);
      });

      test('T20: a transport that THROWS is still reported once, and the drain still answers 0', () async {
        final InboundPipe drainPipe = await buildDrainPipe(observer: (FetchDrainResult r, String reason) => seen.add((r, reason)));
        fetch.throwOnDrain = StateError('transport exploded');

        expect(await drainPipe.drainPending(), 0);

        expect(seen, hasLength(1), reason: 'the pipe catches for belt-and-braces; the drain must still be counted');
        expect(seen.single.$1.outcome, FetchDrainOutcome.transportError);
        expect(seen.single.$1.errorKind, 'StateError');
        expect(seen.single.$1.isComplete, isFalse);
        expect(seen.single.$2, 'forced');
        final List<String> lines = logs.map(((LogLevel, String) l) => l.$2).toList();
        expect(lines.where((String l) => l.contains('fetch drain done')), isEmpty, reason: '$lines');
      });

      // ── F1 — the loss window the outcome type exists to make visible ──
      //
      // `stop()` cancels the pipe's fetch subscription and leaves the
      // transport alive. The GET has already taken those events off the
      // server's channel for this device; the broadcast stream then drops
      // every one of them on the floor, and before this the drain said
      // `done … emitted=3`. The property asserted is the one that matters:
      // EMITTED EVENTS THAT NEVER REACHED THE STORE ARE NOT REPORTED AS A
      // COMPLETED DRAIN.
      test('T21: a stop() mid-drain does not report the dropped events as a completed catch-up', () async {
        final InboundPipe drainPipe = await buildDrainPipe(observer: (FetchDrainResult r, String reason) => seen.add((r, reason)));
        // The answer lands AFTER the stop, which is the production shape: an
        // OS suspension or a connectivity drop while the GET is outstanding.
        fetch.delay = const Duration(milliseconds: 40);
        fetch.enqueueBatch(drainEvents(3));

        final Future<int> drain = drainPipe.drainPending();
        await Future<void>.delayed(const Duration(milliseconds: 10));
        drainPipe.stop();
        final int emitted = await drain;
        await Future<void>.delayed(const Duration(milliseconds: 20));

        // Ground truth first: the events really are gone.
        expect(
          store.inbound.map((InboundEntry e) => e.eventId),
          isNot(anyElement(startsWith('drain-'))),
          reason: 'the fetch subscription was cancelled, so nothing was ingested',
        );
        // …and the drain says so, rather than claiming a completed catch-up.
        expect(seen, hasLength(1));
        expect(seen.single.$1.isComplete, isFalse, reason: 'this is the whole defect: a lossy drain reading as done');
        expect(seen.single.$1.outcome, FetchDrainOutcome.truncated);
        expect(seen.single.$1.emitted, 0, reason: 'nothing reached the inbound stream');
        expect(seen.single.$1.available, 3, reason: 'three events were taken from the server and lost');
        final List<String> lines = logs.map(((LogLevel, String) l) => l.$2).toList();
        expect(lines.where((String l) => l.contains('fetch drain done')), isEmpty, reason: '$lines');
        expect(lines.where((String l) => l.contains('fetch drain INCOMPLETE')), hasLength(1), reason: '$lines');
        // The count the pipe answers has always meant "envelopes emitted to
        // the INBOUND stream", and none were.
        expect(emitted, 0);
      });

      // The subscription is compared by IDENTITY, and this is the only test
      // that can tell `identical(_fetchSub, ingestAtStart)` from the weaker
      // `_fetchSub != null`: T21 stops and never restarts, so `_fetchSub` is
      // null there and both forms agree.
      //
      // Deliberately conservative. A stop followed by a start inside ONE
      // outstanding GET means some window of that answer had no subscriber,
      // and at the moment of decision the pipe cannot know which events fell
      // in it — only that the subscription it started with is gone. It
      // reports incomplete. In this test the whole batch happens to land
      // after the restart, so nothing is actually lost; the real split case
      // loses the events emitted before the new `listen`, and the two are
      // indistinguishable from here. Over-reporting a drain as incomplete is
      // the safe direction for a ticket about invisible loss.
      test('T23: a stop() AND a restart inside one drain is still reported incomplete', () async {
        final InboundPipe drainPipe = await buildDrainPipe(observer: (FetchDrainResult r, String reason) => seen.add((r, reason)));
        fetch.delay = const Duration(milliseconds: 40);
        fetch.enqueueBatch(drainEvents(3));

        final Future<int> drain = drainPipe.drainPending();
        await Future<void>.delayed(const Duration(milliseconds: 5));
        drainPipe.stop();
        // A connectivity flap: offline, then back, while the GET is still out.
        await drainPipe.start(processInterval: const Duration(hours: 1));
        await drain;
        await Future<void>.delayed(const Duration(milliseconds: 20));

        final FetchDrainResult reported = seen.firstWhere(((FetchDrainResult, String) e) => e.$2 == 'forced').$1;
        expect(
          reported.isComplete,
          isFalse,
          reason: 'the subscription that started the drain was cancelled; what it missed is unknowable from here',
        );
        expect(reported.outcome, FetchDrainOutcome.truncated);
      });

      test('T22: a drain whose events DO reach the pipe is still a completed drain', () async {
        final InboundPipe drainPipe = await buildDrainPipe(observer: (FetchDrainResult r, String reason) => seen.add((r, reason)));
        fetch.enqueueBatch(drainEvents(2));

        final int emitted = await drainPipe.drainPending();
        await Future<void>.delayed(const Duration(milliseconds: 20));

        // The mirror of T21: the ingest guard must not fire on a healthy
        // drain, or every catch-up would read as a loss.
        expect(store.inbound.map((InboundEntry e) => e.eventId), containsAll(<String>['drain-1', 'drain-2']));
        expect(seen.single.$1.outcome, FetchDrainOutcome.drained);
        expect(seen.single.$1.isComplete, isTrue);
        expect(emitted, 2);
      });

      test('T19: a failed drain still answers 0, exactly as before — no caller behaviour changes', () async {
        final InboundPipe drainPipe = await buildDrainPipe();
        fetch.nextResult = const FetchDrainResult(outcome: FetchDrainOutcome.httpError, statusCode: 500);

        expect(await drainPipe.drainPending(), 0);
      });
    });
  });
}

/// AM-2711 — reports its initial establishment the way the Pusher runtime
/// does: `connecting` while the socket opens, then `connected`, and only then
/// returns from [connect] — after its `onConnected` hook (the channel
/// subscription) has run, which is real time after the `connected` event.
class _LifecycleConnectTransport extends MockInboundTransport {
  @override
  Future<void> connect() async {
    emitConnectionEvent(InboundTransportConnectionState.connecting);
    await Future<void>.delayed(Duration.zero);
    setConnected(true);
    emitConnectionEvent(InboundTransportConnectionState.connected);
    await Future<void>.delayed(const Duration(milliseconds: 10));
  }
}

/// Holds [getPendingInbound] until [release] so [drainForSuspend] can time out.
class _SlowPendingStore extends InMemoryEventStore {
  final Completer<void> _gate = Completer<void>();

  void release() {
    if (!_gate.isCompleted) {
      _gate.complete();
    }
  }

  @override
  Future<List<InboundEntry>> getPendingInbound({int limit = 100, int? nowMs}) async {
    await _gate.future;
    return super.getPendingInbound(limit: limit, nowMs: nowMs);
  }
}

/// [InMemoryEventStore] that counts the store calls the PRD-229 B2 gate is
/// supposed to eliminate at idle.
class _CountingInboundStore extends InMemoryEventStore {
  int getPendingInboundCalls = 0;
  int deleteDispatchedCalls = 0;

  @override
  Future<List<InboundEntry>> getPendingInbound({int limit = 100, int? nowMs}) {
    getPendingInboundCalls++;
    return super.getPendingInbound(limit: limit, nowMs: nowMs);
  }

  @override
  Future<int> deleteDispatched() {
    deleteDispatchedCalls++;
    return super.deleteDispatched();
  }
}

/// PRD-240 A4 — [InMemoryEventStore] whose batched dispatch update always
/// throws, forcing the pipe onto the per-row fallback path.
class _FailingBatchDispatchStore extends InMemoryEventStore {
  int markDispatchedManyCalls = 0;

  @override
  Future<void> markDispatchedMany(List<String> eventIds) {
    markDispatchedManyCalls++;
    throw StateError('forced batch dispatch failure');
  }
}

class _ThrowingCodec implements EventCodec {
  @override
  Future<String> encode(Map<String, dynamic> payload, {required String recipientId, required EventType type}) async =>
      throw Exception('encode error');

  @override
  Future<Map<String, dynamic>> decode(
    String encodedPayload, {
    required String senderId,
    required EventType type,
    String? encryptionType,
  }) async => throw Exception('decode error');
}

/// Decodes always into a decrypt-quarantine (PRD-235 IT-8) — the class the
/// `onQuarantined` callback must surface.
class _QuarantineCodec implements EventCodec {
  @override
  Future<String> encode(Map<String, dynamic> payload, {required String recipientId, required EventType type}) async =>
      throw UnimplementedError();

  @override
  Future<Map<String, dynamic>> decode(
    String encodedPayload, {
    required String senderId,
    required EventType type,
    String? encryptionType,
  }) async => throw const CodecDecryptFailure(retryClass: InboundRetryClass.quarantine, reason: 'no-session');
}

/// PRD-241 §4.0 IT-0 — decodes into a decrypt-quarantine that carries a cleartext
/// [CodecDecryptFailure.groupId], as a GROUP (Sender-Key) hole does. Lets the test
/// pin that the pipe forwards the group id into [QuarantinedInboundEvent].
class _GroupQuarantineCodec implements EventCodec {
  _GroupQuarantineCodec(this.groupId);
  final String groupId;

  @override
  Future<String> encode(Map<String, dynamic> payload, {required String recipientId, required EventType type}) async =>
      throw UnimplementedError();

  @override
  Future<Map<String, dynamic>> decode(
    String encodedPayload, {
    required String senderId,
    required EventType type,
    String? encryptionType,
  }) async => throw CodecDecryptFailure(retryClass: InboundRetryClass.quarantine, reason: 'group-no-key', groupId: groupId);
}

/// Decodes into a `duplicate`-class failure — quarantined for durability but
/// NOT a hole, so it must never fire `onQuarantined`.
class _DuplicateCodec implements EventCodec {
  @override
  Future<String> encode(Map<String, dynamic> payload, {required String recipientId, required EventType type}) async =>
      throw UnimplementedError();

  @override
  Future<Map<String, dynamic>> decode(
    String encodedPayload, {
    required String senderId,
    required EventType type,
    String? encryptionType,
  }) async => throw const CodecDecryptFailure(retryClass: InboundRetryClass.duplicate, reason: 'dup');
}

/// PRD-261 IT-1 — a `duplicate`-class failure carrying a cleartext
/// [CodecDecryptFailure.groupId], exactly as a GROUP (Sender-Key)
/// DuplicateMessageException does (SignalEventCodec.groupFailureRetryClass).
/// Lets a test drive the behind-chain-hole-vs-committed-replay decision.
class _GroupDuplicateCodec implements EventCodec {
  _GroupDuplicateCodec(this.groupId);
  final String groupId;

  @override
  Future<String> encode(Map<String, dynamic> payload, {required String recipientId, required EventType type}) async =>
      throw UnimplementedError();

  @override
  Future<Map<String, dynamic>> decode(
    String encodedPayload, {
    required String senderId,
    required EventType type,
    String? encryptionType,
  }) async => throw CodecDecryptFailure(retryClass: InboundRetryClass.duplicate, reason: 'group-dup', groupId: groupId);
}

/// Refuses `large` as too large each time. Anything else is JSON.
final class _FailingQuarantine extends InMemoryEventStore {
  bool isFailing = true;

  @override
  Future<void> markQuarantined(String eventId, {required String lastError}) async {
    if (isFailing) throw StateError('the store cannot write');
    return super.markQuarantined(eventId, lastError: lastError);
  }
}

/// Claims an event and then takes no word about it, [failures] times.
final class _FailingWrites extends InMemoryEventStore {
  int failures = 0;

  final List<String> asked = <String>[];
  void Function()? onAsked;

  void _fail(String eventId) {
    asked.add(eventId);
    onAsked?.call();
    if (failures > 0) {
      failures--;
      throw StateError('the store cannot write');
    }
  }

  @override
  Future<void> markRetryable(String eventId, {required int attempts, required int nextAttemptAt, required String lastError}) async {
    _fail(eventId);
    return super.markRetryable(eventId, attempts: attempts, nextAttemptAt: nextAttemptAt, lastError: lastError);
  }

  @override
  Future<void> markQuarantined(String eventId, {required String lastError}) async {
    _fail(eventId);
    return super.markQuarantined(eventId, lastError: lastError);
  }
}

/// Its key is used by the first decode, as on a store without transactions.
class _TooLargeCodec implements EventCodec {
  int decodes = 0;

  @override
  Future<String> encode(Map<String, dynamic> payload, {required String recipientId, required EventType type}) async => '{}';

  @override
  Future<Map<String, dynamic>> decode(
    String encodedPayload, {
    required String senderId,
    required EventType type,
    String? encryptionType,
  }) async {
    if (encodedPayload != 'large') return jsonDecode(encodedPayload) as Map<String, dynamic>;
    if (++decodes > 1) throw const CodecDecryptFailure(retryClass: InboundRetryClass.duplicate, reason: 'decrypted before');
    throw DecodeRejectedException(reason: DecodeRejectionReason.tooLarge, eventType: type.wireValue);
  }
}

class _RejectionCodec implements EventCodec {
  @override
  Future<String> encode(Map<String, dynamic> payload, {required String recipientId, required EventType type}) async => '{}';

  @override
  Future<Map<String, dynamic>> decode(
    String encodedPayload, {
    required String senderId,
    required EventType type,
    String? encryptionType,
  }) async {
    throw DecodeRejectedException(reason: DecodeRejectionReason.plaintextOnEncryptedType, eventType: type.wireValue);
  }
}

final class _MutableClock implements Clock {
  _MutableClock(this._now);

  DateTime _now;

  void advance(Duration d) => _now = _now.add(d);

  int get nowMs => _now.millisecondsSinceEpoch;

  @override
  Future<DateTime> now() async => _now;
}

/// Codec that always throws a classified [CodecDecryptFailure] (PRD-235 IT-2a),
/// so the pipe's retry/quarantine routing can be tested without the crypto layer.
class _DecryptFailureCodec implements EventCodec {
  _DecryptFailureCodec(this.retryClass);
  final InboundRetryClass retryClass;

  @override
  Future<String> encode(Map<String, dynamic> payload, {required String recipientId, required EventType type}) async => '{}';

  @override
  Future<Map<String, dynamic>> decode(
    String encodedPayload, {
    required String senderId,
    required EventType type,
    String? encryptionType,
  }) async => throw CodecDecryptFailure(retryClass: retryClass, reason: 'test-$retryClass');
}

/// AM-2666 — an inbound store whose writes complete after a delay, as a real
/// SQLite write does relative to the fetch transport returning.
class _SlowIngestStore extends InMemoryEventStore {
  _SlowIngestStore(this.writeDelay);

  final Duration writeDelay;

  @override
  Future<void> storeInbound(InboundEntry entry) async {
    await Future<void>.delayed(writeDelay);
    await super.storeInbound(entry);
  }

  @override
  Future<void> storeInboundRecordingProcessed(InboundEntry entry) async {
    await Future<void>.delayed(writeDelay);
    await super.storeInboundRecordingProcessed(entry);
  }
}

class _CheckedSettlementStore extends InMemoryEventStore implements DurableInboundQueueSettlementStore {
  InboundQueueSettlementResult result = InboundQueueSettlementResult.settled;
  Object? failure;
  String? lastId;

  @override
  Future<InboundQueueSettlementResult> settleInboundQueueDurably(String eventId) async {
    lastId = eventId;
    final Object? error = failure;
    if (error != null) throw error;
    return result;
  }
}
