import 'dart:async';
import 'dart:convert';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:fake_async/fake_async.dart';
import 'fixtures/test_event_types.dart';
import 'package:test/test.dart';

import 'helpers.dart';
import 'own_time.dart';

void main() {
  group('OutboundPipe', () {
    late InMemoryEventStore store;
    late MockOutboundTransport transport;
    late CodecRegistry codecs;
    late StatusTracker tracker;
    late OutboundPipe pipe;
    late Clock clock;
    late List<String> logs;

    setUp(() {
      store = InMemoryEventStore();
      transport = MockOutboundTransport();
      codecs = CodecRegistry();
      tracker = StatusTracker();
      clock = OwnClock();
      logs = <String>[];
      pipe = OutboundPipe(
        store: store,
        transport: transport,
        codecs: codecs,
        statusTracker: tracker,
        batchInterval: const Duration(milliseconds: 9999),
        clock: clock,
        registry: kTestEventTypeRegistry,
        onLog: (level, message) => logs.add(message),
      );
    });

    tearDown(() => pipe.dispose());

    test('enqueue encodes payload and persists to store', () async {
      final tickets = await pipe.enqueue(type: TestEventTypes.directMessage, payload: {'text': 'hello'}, recipients: ['r1']);
      final ticket = tickets['r1']!;

      expect(store.outbound.length, 1);
      expect(store.outbound.first.encodedPayload, contains('hello'));
      expect(ticket.currentStatus, EventStatus.queued);
    });

    test('enqueue creates one store entry per recipient', () async {
      await pipe.enqueue(type: TestEventTypes.directMessage, payload: {'text': 'group'}, recipients: ['r1', 'r2', 'r3']);

      expect(store.outbound.length, 3);
      expect(store.outbound.map((e) => e.recipientAddr).toSet(), {'r1', 'r2', 'r3'});
    });

    test('PRD-235 IT-6 — a per-recipient encode failure marks that recipient FAILED and does NOT abort the fan-out', () async {
      codecs.register(TestEventTypes.directMessage, _SelectiveEncodeFailureCodec('r2'));
      final List<StatusChangeEvent> statusEvents = <StatusChangeEvent>[];
      final sub = tracker.changes.listen(statusEvents.add);
      addTearDown(sub.cancel);

      // Before the fix this threw out of enqueue at r2, so r3 was never
      // enqueued (the "group message reached only one recipient" report).
      final Map<String, SendTicket> tickets = await pipe.enqueue(
        type: TestEventTypes.directMessage,
        payload: <String, dynamic>{'text': 'group'},
        recipients: <String>['r1', 'r2', 'r3'],
      );
      await Future<void>.delayed(Duration.zero); // flush the broadcast microtask

      // r1 and r3 are enqueued despite r2's encode failure — nobody is dropped.
      expect(store.outbound.map((e) => e.recipientAddr).toSet(), <String>{'r1', 'r3'});
      // r2 is surfaced as terminally FAILED on the central `changes` stream
      // (which the app bridges to markRecipientFailed).
      expect(statusEvents.where((StatusChangeEvent e) => e.recipientAddr == 'r2' && e.status == EventStatus.failed), hasLength(1));
      expect(tickets['r2']!.currentStatus, EventStatus.failed);
      final failure = logs.singleWhere((line) => line.startsWith('outbound encode failed'));
      expect(failure, contains('StateError'));
      expect(failure, isNot(contains('r2')));
      expect(failure, isNot(contains('simulated')));
      expect(tickets.keys.toSet(), <String>{'r1', 'r2', 'r3'}, reason: 'every recipient still gets a ticket');
    });

    test('enqueue uses per-send codec override', () async {
      final customCodec = _ReverseCodec();
      await pipe.enqueue(
        type: TestEventTypes.directMessage,
        payload: {'text': 'abc'},
        recipients: ['r1'],
        options: SendOptions(codec: customCodec),
      );

      expect(store.outbound.first.encodedPayload, 'REVERSED');
    });

    test('enqueue respects priority from SendOptions', () async {
      await pipe.enqueue(
        type: TestEventTypes.incomingCall,
        payload: {'sdp': '...'},
        recipients: ['r1'],
        options: const SendOptions(priority: Priority.high),
      );

      expect(store.outbound.first.priority, Priority.high);
    });

    test('enqueue passes metadata through', () async {
      await pipe.enqueue(
        type: TestEventTypes.directMessage,
        payload: {'text': 'hi'},
        recipients: ['r1'],
        metadata: {'chatId': 'c123', 'isGroup': true},
      );

      expect(store.outbound.first.metadata['chatId'], 'c123');
      expect(store.outbound.first.metadata['isGroup'], true);
    });

    testOnOwnTime('flush sends batch and advances status to sent', () async {
      final tickets = await pipe.enqueue(type: TestEventTypes.directMessage, payload: {'text': 'flush me'}, recipients: ['r1']);
      final ticket = tickets['r1']!;

      final statuses = <EventStatus>[];
      ticket.status.listen(statuses.add);

      await pipe.flush();
      await Future<void>.delayed(const Duration(milliseconds: 20));

      expect(transport.sentBatches.length, 1);
      expect(statuses, contains(EventStatus.sending));
      expect(statuses, contains(EventStatus.sent));
    });

    test('flush is a no-op when store is empty', () async {
      await pipe.flush();
      expect(transport.sentBatches, isEmpty);
    });

    testOnOwnTime('flush marks offline recipients as sent (server accepted and queued)', () async {
      transport.resultBuilder = (events) => BatchResult(
        serverTimestamp: 1000,
        recipientResults: events.map((e) => RecipientResult(recipientAddr: e.recipientAddr, isOnline: false)).toList(),
        success: true,
      );

      final tickets = await pipe.enqueue(type: TestEventTypes.directMessage, payload: {'text': 'offline'}, recipients: ['r1']);
      final statuses = <EventStatus>[];
      tickets['r1']!.status.listen(statuses.add);

      await pipe.flush();
      await Future<void>.delayed(const Duration(milliseconds: 20));

      final entry = store.outbound.first;
      expect(entry.status, EventStatus.sent);
      expect(statuses, contains(EventStatus.sent));
    });

    testOnOwnTime('transient batch failure re-queues the ticket (does not mark failed)', () async {
      transport.resultBuilder = (_) => const BatchResult(serverTimestamp: 0, recipientResults: [], success: false, error: 'server error');

      final tickets = await pipe.enqueue(type: TestEventTypes.directMessage, payload: {'text': 'fail'}, recipients: ['r1']);
      final ticket = tickets['r1']!;

      final statuses = <EventStatus>[];
      ticket.status.listen(statuses.add);

      await pipe.flush();
      await Future<void>.delayed(const Duration(milliseconds: 20));

      // Default maxAttempts is 5. First failure must keep the ticket open
      // (re-queued) so subsequent retries can still drive it to `sent`.
      expect(statuses, contains(EventStatus.sending));
      expect(statuses, contains(EventStatus.queued));
      expect(statuses, isNot(contains(EventStatus.failed)));
      expect(ticket.currentStatus, EventStatus.queued);
    });

    testOnOwnTime('flush updates statuses per recipient without cross-recipient sent', () async {
      transport.resultBuilder = (events) => BatchResult(
        serverTimestamp: 1000,
        recipientResults: events.map((e) => RecipientResult(recipientAddr: e.recipientAddr, isOnline: e.recipientAddr == 'r1')).toList(),
        success: true,
      );

      final tickets = await pipe.enqueue(type: TestEventTypes.directMessage, payload: {'text': 'mixed-online'}, recipients: ['r1', 'r2']);
      final r1Statuses = <EventStatus>[];
      final r2Statuses = <EventStatus>[];
      tickets['r1']!.status.listen(r1Statuses.add);
      tickets['r2']!.status.listen(r2Statuses.add);

      await pipe.flush();
      await Future<void>.delayed(const Duration(milliseconds: 20));

      expect(r1Statuses, contains(EventStatus.sending));
      expect(r1Statuses, contains(EventStatus.sent));
      expect(r2Statuses, contains(EventStatus.sending));
      expect(r2Statuses, contains(EventStatus.sent));
      final r2Entry = store.outbound.firstWhere((e) => e.recipientAddr == 'r2');
      expect(r2Entry.status, EventStatus.sent);
    });

    testOnOwnTime('batch failure affects only recipients in current batch', () async {
      final limitedPipe = OutboundPipe(
        store: store,
        transport: transport,
        codecs: codecs,
        statusTracker: tracker,
        // maxAttempts: 1 → first transient failure is permanent, so we can
        // still observe the per-recipient distinction on a single flush.
        batchConfig: const BatchConfig(maxBatchSize: 1, maxAttempts: 1),
        batchInterval: const Duration(milliseconds: 9999),
        clock: clock,
        registry: kTestEventTypeRegistry,
      );
      transport.resultBuilder = (_) => const BatchResult(serverTimestamp: 0, recipientResults: [], success: false, error: 'forced failure');

      final tickets = await limitedPipe.enqueue(
        type: TestEventTypes.directMessage,
        payload: {'text': 'partial-fail'},
        recipients: ['r1', 'r2'],
      );

      await limitedPipe.flush();
      await Future<void>.delayed(const Duration(milliseconds: 20));

      expect(transport.sentBatches, hasLength(1));
      expect(transport.sentBatches.first, hasLength(1));
      final failedRecipient = transport.sentBatches.first.single.recipientAddr;
      final untouchedRecipient = failedRecipient == 'r1' ? 'r2' : 'r1';

      expect(tickets[failedRecipient]!.currentStatus, EventStatus.failed);
      expect(tickets[untouchedRecipient]!.currentStatus, EventStatus.queued);

      limitedPipe.dispose();
    });

    testOnOwnTime('noAck events transition to deliveredNoAck and are removed', () async {
      final tickets = await pipe.enqueue(
        type: EventType.commPipeAck,
        payload: const <String, dynamic>{
          'acknowledgedEventUuids': <String>['x'],
        },
        recipients: ['r1'],
      );
      final ticket = tickets['r1']!;

      final statuses = <EventStatus>[];
      ticket.status.listen(statuses.add);

      await pipe.flush();
      await Future<void>.delayed(const Duration(milliseconds: 20));

      expect(statuses, contains(EventStatus.sent));
      expect(statuses, contains(EventStatus.deliveredNoAck));
      expect(store.outbound.where((e) => e.eventId == ticket.eventId), isEmpty);
    });

    // PRD-125 — `endCall` and `rejectCall` are needsAck. After server
    // confirms the batch send the ticket parks at `sent` and the row
    // stays in the store; `onDelivered` (driven by the peer's
    // `commPipeAck` arriving on `EventChannel.system`) is what
    // promotes it to `delivered` and clears the row. Mirrors the
    // pre-existing `directMessage` coverage but locks the call-channel
    // contract independently so a future ack-flag drift fails here.
    testOnOwnTime('PRD-125: end_call ticket stays at sent until onDelivered, then becomes delivered', () async {
      final Map<String, SendTicket> tickets = await pipe.enqueue(
        type: TestEventTypes.endCall,
        payload: const <String, dynamic>{'call_message_id': 'call-PRD125-end'},
        recipients: <String>['r1'],
      );
      final SendTicket ticket = tickets['r1']!;

      final List<EventStatus> statuses = <EventStatus>[];
      ticket.status.listen(statuses.add);

      await pipe.flush();
      await Future<void>.delayed(const Duration(milliseconds: 20));

      expect(statuses, contains(EventStatus.sent));
      expect(
        statuses,
        isNot(contains(EventStatus.deliveredNoAck)),
        reason: 'PRD-125: needsAck path must not park the ticket in deliveredNoAck',
      );
      expect(
        store.outbound.where((OutboundEntry e) => e.eventId == ticket.eventId),
        hasLength(1),
        reason: 'PRD-125: needsAck row stays in the outbound store until peer ack arrives',
      );
      expect(ticket.currentStatus, EventStatus.sent);

      await pipe.onDelivered(ticket.eventId);
      await Future<void>.delayed(const Duration(milliseconds: 10));

      expect(ticket.currentStatus, EventStatus.delivered);
      expect(store.outbound.where((OutboundEntry e) => e.eventId == ticket.eventId), isEmpty);
    });

    testOnOwnTime('PRD-125: reject_call ticket stays at sent until onDelivered, then becomes delivered', () async {
      final Map<String, SendTicket> tickets = await pipe.enqueue(
        type: TestEventTypes.rejectCall,
        payload: const <String, dynamic>{'call_message_id': 'call-PRD125-reject', 'reason': 'user_decline'},
        recipients: <String>['r1'],
      );
      final SendTicket ticket = tickets['r1']!;

      final List<EventStatus> statuses = <EventStatus>[];
      ticket.status.listen(statuses.add);

      await pipe.flush();
      await Future<void>.delayed(const Duration(milliseconds: 20));

      expect(statuses, contains(EventStatus.sent));
      expect(
        statuses,
        isNot(contains(EventStatus.deliveredNoAck)),
        reason: 'PRD-125: needsAck path must not park the ticket in deliveredNoAck',
      );
      expect(
        store.outbound.where((OutboundEntry e) => e.eventId == ticket.eventId),
        hasLength(1),
        reason: 'PRD-125: needsAck row stays in the outbound store until peer ack arrives',
      );
      expect(ticket.currentStatus, EventStatus.sent);

      await pipe.onDelivered(ticket.eventId);
      await Future<void>.delayed(const Duration(milliseconds: 10));

      expect(ticket.currentStatus, EventStatus.delivered);
      expect(store.outbound.where((OutboundEntry e) => e.eventId == ticket.eventId), isEmpty);
    });

    test('concurrent flushes are serialized (guard flag)', () async {
      await pipe.enqueue(type: TestEventTypes.directMessage, payload: {'text': '1'}, recipients: ['r1']);

      final f1 = pipe.flush();
      final f2 = pipe.flush();
      await Future.wait([f1, f2]);

      expect(transport.sentBatches.length, 1);
    });

    testOnOwnTime('onDelivered advances tracker and removes from store', () async {
      final tickets = await pipe.enqueue(type: TestEventTypes.directMessage, payload: {'text': 'deliver'}, recipients: ['r1']);
      final ticket = tickets['r1']!;

      await pipe.flush();

      await pipe.onDelivered(ticket.eventId);
      await Future<void>.delayed(const Duration(milliseconds: 10));

      expect(ticket.currentStatus, EventStatus.delivered);
      expect(store.outbound.where((e) => e.eventId == ticket.eventId), isEmpty);
    });

    testOnOwnTime('cancelled queued ticket is not sent on flush', () async {
      final tickets = await pipe.enqueue(type: TestEventTypes.directMessage, payload: {'text': 'cancel me'}, recipients: ['r1']);
      final ticket = tickets['r1']!;

      expect(ticket.cancel(), isTrue);
      await Future<void>.delayed(const Duration(milliseconds: 10));
      await pipe.flush();

      expect(ticket.currentStatus, EventStatus.cancelled);
      expect(transport.sentBatches, isEmpty);
      expect(store.outbound.where((e) => e.eventId == ticket.eventId), isEmpty);
    });

    testOnOwnTime('cancelling one recipient does not cancel others', () async {
      final tickets = await pipe.enqueue(type: TestEventTypes.directMessage, payload: {'text': 'cancel-one'}, recipients: ['r1', 'r2']);
      final r1Ticket = tickets['r1']!;
      final r2Ticket = tickets['r2']!;

      expect(r1Ticket.cancel(), isTrue);
      await Future<void>.delayed(const Duration(milliseconds: 10));
      await pipe.flush();
      await Future<void>.delayed(const Duration(milliseconds: 20));

      final sentRecipients = transport.sentBatches.expand((batch) => batch).map((event) => event.recipientAddr).toSet();
      expect(sentRecipients, {'r2'});
      expect(r1Ticket.currentStatus, EventStatus.cancelled);
      expect(r2Ticket.currentStatus, isNot(EventStatus.cancelled));
      expect(store.outbound.where((e) => e.eventId == r1Ticket.eventId), isEmpty);
    });

    group('cancelPendingByMetadata', () {
      test('drops every queued entry for the message across recipients', () async {
        final Map<String, SendTicket> tickets = await pipe.enqueue(
          type: TestEventTypes.directMessage,
          payload: <String, dynamic>{'text': 'deleted locally'},
          recipients: <String>['r1', 'r2'],
          metadata: <String, dynamic>{'messageId': 'msg-1'},
        );

        final int cancelled = await pipe.cancelPendingByMetadata('messageId', 'msg-1');
        await pipe.flush();

        expect(cancelled, 2);
        expect(store.outbound, isEmpty);
        expect(transport.sentBatches, isEmpty);
        expect(tickets['r1']!.currentStatus, EventStatus.cancelled);
        expect(tickets['r2']!.currentStatus, EventStatus.cancelled);
      });

      test('leaves entries belonging to other messages queued', () async {
        await pipe.enqueue(
          type: TestEventTypes.directMessage,
          payload: <String, dynamic>{'text': 'keep me'},
          recipients: <String>['r1'],
          metadata: <String, dynamic>{'messageId': 'msg-2'},
        );

        final int cancelled = await pipe.cancelPendingByMetadata('messageId', 'msg-1');

        expect(cancelled, 0);
        expect(store.outbound, hasLength(1));
      });

      testOnOwnTime('does not recall an entry already built into an in-flight batch', () async {
        transport.sendDelay = const Duration(milliseconds: 200);

        await pipe.enqueue(
          type: TestEventTypes.directMessage,
          payload: <String, dynamic>{'text': 'in-flight'},
          recipients: <String>['r1'],
          metadata: <String, dynamic>{'messageId': 'msg-1'},
        );

        final Future<void> flushFuture = pipe.flush();
        await Future<void>.delayed(const Duration(milliseconds: 20));

        final int cancelled = await pipe.cancelPendingByMetadata('messageId', 'msg-1');
        expect(cancelled, 0);

        await flushFuture;
        expect(transport.sentBatches, isNotEmpty);
      });

      group('during its request', () {
        late Map<String, SendTicket> tickets;
        late Future<void> flushed;

        BatchResult failure(List<OutboundEnvelope> _) =>
            const BatchResult(serverTimestamp: 0, recipientResults: <RecipientResult>[], success: false, error: 'HTTP 503');

        /// Queues msg-1 for r1 and msg-2 for r2 on [on], starts their request and cancels msg-1. The gate ends the request.
        Future<void> cancelDuringRequest(OutboundPipe on) async {
          transport.gate = Completer<void>();
          tickets = <String, SendTicket>{
            for (final (String recipient, String message) in <(String, String)>[('r1', 'msg-1'), ('r2', 'msg-2')])
              ...await on.enqueue(
                type: TestEventTypes.directMessage,
                payload: <String, dynamic>{'text': 'hello'},
                recipients: <String>[recipient],
                metadata: <String, dynamic>{'messageId': message},
              ),
          };
          flushed = on.flush();
          await transport.sendStarted.future;
          expect(await on.cancelPendingByMetadata('messageId', 'msg-1'), 0);
        }

        for (final (String what, EventDisposition? disposition) in <(String, EventDisposition?)>[
          ('fails', null),
          ('leaves it for the next one', EventDisposition.deferred),
        ]) {
          test('stays cancelled when the request $what', () async {
            transport.resultBuilder = (List<OutboundEnvelope> events) => disposition == null
                ? failure(events)
                : BatchResult(
                    serverTimestamp: 0,
                    recipientResults: const <RecipientResult>[],
                    eventResults: <EventResult>[
                      for (final OutboundEnvelope e in events) EventResult(eventId: e.eventId, disposition: disposition),
                    ],
                    success: true,
                  );
            await cancelDuringRequest(pipe);
            transport.gate!.complete();
            await flushed;

            expect(tickets['r1']!.currentStatus, EventStatus.cancelled);
            expect(tickets['r2']!.currentStatus, EventStatus.queued);

            transport.resultBuilder = null;
            await pipe.flush();
            expect(transport.sentBatches.last.map((OutboundEnvelope e) => e.recipientAddr), <String>['r2']);
            expect(store.outbound.map((OutboundEntry e) => e.recipientAddr), <String>['r2']);
          });
        }

        for (final bool isAlone in <bool>[true, false]) {
          test('does not leave when its batch was still waiting, ${isAlone ? 'alone' : 'beside another event'}', () async {
            final Completer<void> settled = Completer<void>();
            final OutboundPipe waiting = OutboundPipe(
              store: store,
              transport: transport,
              codecs: codecs,
              statusTracker: tracker,
              batchInterval: const Duration(milliseconds: 9999),
              clock: clock,
              registry: kTestEventTypeRegistry,
              settleEncoded: () => settled.future,
            );
            addTearDown(waiting.dispose);
            final Map<String, SendTicket> tickets = <String, SendTicket>{
              for (final String recipient in <String>['r1', if (!isAlone) 'r2'])
                ...await waiting.enqueue(
                  type: TestEventTypes.directMessage,
                  payload: <String, dynamic>{'text': 'hello'},
                  recipients: <String>[recipient],
                  metadata: <String, dynamic>{'messageId': recipient},
                ),
            };
            final Future<void> flushed = waiting.flush();
            await tickets['r1']!.waitFor(EventStatus.sending);
            await waiting.cancelPendingByMetadata('messageId', 'r1');
            settled.complete();
            await flushed;

            final List<String> others = <String>[if (!isAlone) 'r2'];
            expect(tickets['r1']!.currentStatus, EventStatus.cancelled);
            expect(transport.sentBatches, hasLength(others.length));
            expect(transport.sentBatches.expand((List<OutboundEnvelope> b) => b).map((OutboundEnvelope e) => e.recipientAddr), others);
            expect(store.outbound.map((OutboundEntry e) => e.recipientAddr), others);
          });
        }

        test('is cancelled and not failed when that was its last attempt', () async {
          final OutboundPipe once = OutboundPipe(
            store: store,
            transport: transport,
            codecs: codecs,
            statusTracker: tracker,
            batchInterval: const Duration(milliseconds: 9999),
            clock: clock,
            registry: kTestEventTypeRegistry,
            batchConfig: const BatchConfig(maxAttempts: 1),
          );
          addTearDown(once.dispose);
          transport.resultBuilder = failure;
          await cancelDuringRequest(once);
          transport.gate!.complete();
          await flushed;

          expect(tickets['r1']!.currentStatus, EventStatus.cancelled);
          expect(tickets['r2']!.currentStatus, EventStatus.failed);
          expect(store.outbound, isEmpty);
        });

        test('is sent and delivered as ever when the request succeeds', () async {
          await cancelDuringRequest(pipe);
          transport.gate!.complete();
          await flushed;
          expect(tickets['r1']!.currentStatus, EventStatus.sent);

          await pipe.onDelivered(tickets['r1']!.eventId);
          expect(tickets['r1']!.currentStatus, EventStatus.delivered);
          expect(store.outbound.map((OutboundEntry e) => e.recipientAddr), <String>['r2']);
        });

        test('is not sent by the next process when this one ends before the answer', () async {
          await cancelDuringRequest(pipe);

          final MockOutboundTransport next = MockOutboundTransport();
          final OutboundPipe restarted = OutboundPipe(
            store: store,
            transport: next,
            codecs: codecs,
            statusTracker: StatusTracker(),
            batchInterval: const Duration(milliseconds: 9999),
            clock: clock,
            registry: kTestEventTypeRegistry,
          );
          addTearDown(restarted.dispose);
          await restarted.flush();

          expect(next.sentBatches.single.map((OutboundEnvelope e) => e.recipientAddr), <String>['r2']);
        });

        test('is cancelled at once when the request is over and only the host is still busy with it', () async {
          transport.resultBuilder = failure;
          await pipe.enqueue(
            type: TestEventTypes.directMessage,
            payload: <String, dynamic>{'text': 'hello'},
            recipients: <String>['r1'],
            metadata: <String, dynamic>{'messageId': 'msg-1'},
          );
          int? cancelled;
          pipe.onPostFlush = (_, _) async => cancelled = await pipe.cancelPendingByMetadata('messageId', 'msg-1');
          await pipe.flush();

          expect(cancelled, 1);
          expect(store.outbound, isEmpty);
        });
      });
    });

    group('replace-by-key', () {
      const String replaceKey = 'direct_message:msg-1';
      const SendOptions replaceOptions = SendOptions(replaceKey: replaceKey);

      test('three enqueues with the same key leave one store row', () async {
        final Map<String, SendTicket> first = await pipe.enqueue(
          type: TestEventTypes.directMessage,
          payload: <String, dynamic>{'text': 'v1'},
          recipients: <String>['r1'],
          options: replaceOptions,
        );
        final Map<String, SendTicket> second = await pipe.enqueue(
          type: TestEventTypes.directMessage,
          payload: <String, dynamic>{'text': 'v2'},
          recipients: <String>['r1'],
          options: replaceOptions,
        );
        final Map<String, SendTicket> third = await pipe.enqueue(
          type: TestEventTypes.directMessage,
          payload: <String, dynamic>{'text': 'v3'},
          recipients: <String>['r1'],
          options: replaceOptions,
        );

        expect(store.outbound, hasLength(1));
        expect(store.outbound.single.encodedPayload, contains('v3'));
        expect(store.outbound.single.replaceKey, replaceKey);
        expect(first['r1']!.currentStatus, EventStatus.cancelled);
        expect(second['r1']!.currentStatus, EventStatus.cancelled);
        expect(third['r1']!.currentStatus, EventStatus.queued);
      });

      testOnOwnTime('replacement inherits the earliest createdAt (FIFO position)', () async {
        await pipe.enqueue(
          type: TestEventTypes.directMessage,
          payload: <String, dynamic>{'text': 'first'},
          recipients: <String>['r1'],
          options: replaceOptions,
        );
        final int originalCreatedAt = store.outbound.single.createdAt;

        await Future<void>.delayed(const Duration(milliseconds: 5));
        await pipe.enqueue(
          type: TestEventTypes.directMessage,
          payload: <String, dynamic>{'text': 'replacement'},
          recipients: <String>['r1'],
          options: replaceOptions,
        );

        expect(store.outbound, hasLength(1));
        expect(store.outbound.single.createdAt, originalCreatedAt);
        expect(store.outbound.single.encodedPayload, contains('replacement'));
      });

      test('without replaceKey, duplicate enqueues accumulate', () async {
        await pipe.enqueue(type: TestEventTypes.directMessage, payload: <String, dynamic>{'text': 'a'}, recipients: <String>['r1']);
        await pipe.enqueue(type: TestEventTypes.directMessage, payload: <String, dynamic>{'text': 'b'}, recipients: <String>['r1']);

        expect(store.outbound, hasLength(2));
      });

      testOnOwnTime('in-flight row is not superseded while flush transport is pending', () async {
        transport.sendDelay = const Duration(milliseconds: 200);

        await pipe.enqueue(
          type: TestEventTypes.directMessage,
          payload: <String, dynamic>{'text': 'in-flight'},
          recipients: <String>['r1'],
          options: replaceOptions,
        );
        final String inFlightEventId = store.outbound.single.eventId;

        final Future<void> flushFuture = pipe.flush();
        await Future<void>.delayed(const Duration(milliseconds: 20));

        await pipe.enqueue(
          type: TestEventTypes.directMessage,
          payload: <String, dynamic>{'text': 'while-sending'},
          recipients: <String>['r1'],
          options: replaceOptions,
        );

        // In-flight row stays (cannot cancel a send already built into the batch);
        // the replacement is an additional queued row.
        expect(store.outbound.map((OutboundEntry e) => e.eventId), contains(inFlightEventId));
        expect(store.outbound.where((OutboundEntry e) => e.replaceKey == replaceKey), hasLength(2));

        await flushFuture;
        // After flush the in-flight needsAck row becomes SUBMITTED (kept) or is
        // removed for noAck; either way the replacement remains queued.
        expect(store.outbound.where((OutboundEntry e) => e.encodedPayload.contains('while-sending')), isNotEmpty);
      });

      group('AM-5438 — while the older one is on its way', () {
        late SendTicket older;
        late SendTicket newer;
        late Future<void> flushed;

        BatchResult failure(List<OutboundEnvelope> _) =>
            const BatchResult(serverTimestamp: 0, recipientResults: <RecipientResult>[], success: false, error: 'HTTP 503');

        Future<SendTicket> enqueue(String text) async => (await pipe.enqueue(
          type: TestEventTypes.directMessage,
          payload: <String, dynamic>{'text': text},
          recipients: <String>['r1'],
          options: replaceOptions,
        ))['r1']!;

        /// The gate ends the older one's request.
        Future<void> replaceDuringRequest() async {
          transport.gate = Completer<void>();
          older = await enqueue('older');
          flushed = pipe.flush();
          await transport.sendStarted.future;
          newer = await enqueue('newer');
        }

        List<String> texts(MockOutboundTransport of) => <String>[
          for (final OutboundEnvelope e in of.sentBatches.expand((List<OutboundEnvelope> b) => b))
            (jsonDecode(e.encodedPayload) as Map<String, dynamic>)['text'] as String,
        ];

        for (final (String what, EventDisposition? disposition) in <(String, EventDisposition?)>[
          ('fails', null),
          ('leaves it for the next one', EventDisposition.deferred),
        ]) {
          test('it is not sent again when the request $what', () async {
            transport.resultBuilder = (List<OutboundEnvelope> events) => disposition == null
                ? failure(events)
                : BatchResult(
                    serverTimestamp: 0,
                    recipientResults: const <RecipientResult>[],
                    eventResults: <EventResult>[
                      for (final OutboundEnvelope e in events) EventResult(eventId: e.eventId, disposition: disposition),
                    ],
                    success: true,
                  );
            await replaceDuringRequest();
            transport.gate!.complete();
            await flushed;

            expect(older.currentStatus, EventStatus.cancelled);
            expect(newer.currentStatus, EventStatus.queued);
            transport.resultBuilder = null;
            await pipe.flush();
            expect(texts(transport), <String>['older', 'newer']);
            expect(store.outbound.single.eventId, newer.eventId);
          });
        }

        test('it counts as sent when the request succeeds, and the newer one follows', () async {
          await replaceDuringRequest();
          transport.gate!.complete();
          await flushed;
          expect(older.currentStatus, EventStatus.sent);
          await pipe.onDelivered(older.eventId);
          expect(older.currentStatus, EventStatus.delivered);

          await pipe.flush();
          expect(texts(transport), <String>['older', 'newer']);
          expect(newer.currentStatus, EventStatus.sent);
        });

        test('an acknowledgement of it does no harm when only the answer to its request was lost', () async {
          transport.resultBuilder = failure;
          await replaceDuringRequest();
          transport.gate!.complete();
          await flushed;

          await pipe.onDelivered(older.eventId);
          expect(older.currentStatus, EventStatus.cancelled);
          expect(newer.currentStatus, EventStatus.queued);
          expect(store.outbound.single.eventId, newer.eventId);
        });

        test('the next process sends only the newer one when this one ends before the answer', () async {
          await replaceDuringRequest();

          final MockOutboundTransport next = MockOutboundTransport();
          final OutboundPipe restarted = OutboundPipe(
            store: store,
            transport: next,
            codecs: codecs,
            statusTracker: StatusTracker(),
            batchInterval: const Duration(milliseconds: 9999),
            clock: clock,
            registry: kTestEventTypeRegistry,
          );
          addTearDown(restarted.dispose);
          await restarted.flush();
          transport.gate!.complete();
          await flushed;

          expect(texts(next), <String>['newer']);
        });

        for (final bool success in <bool>[false, true]) {
          test('the request ends while the newer one is being stored, and ${success ? 'succeeds' : 'fails'}', () async {
            if (!success) transport.resultBuilder = failure;
            transport.gate = Completer<void>();
            older = await enqueue('older');
            flushed = pipe.flush();
            await transport.sendStarted.future;
            store.beforeEnqueue = () async {
              transport.gate!.complete();
              await flushed;
            };
            newer = await enqueue('newer');

            expect(older.currentStatus, success ? EventStatus.sent : EventStatus.cancelled);
            expect(store.outbound.map((OutboundEntry e) => e.eventId), <String>[if (success) older.eventId, newer.eventId]);
          });
        }

        test('it stays and is tried again when the newer one cannot be stored', () async {
          transport.resultBuilder = failure;
          transport.gate = Completer<void>();
          older = await enqueue('older');
          flushed = pipe.flush();
          await transport.sendStarted.future;
          store.beforeEnqueue = () async => throw StateError('disk full');
          await expectLater(enqueue('newer'), throwsStateError);
          transport.gate!.complete();
          await flushed;

          expect(older.currentStatus, EventStatus.queued);
          await pipe.flush();
          expect(texts(transport), <String>['older', 'older']);
        });
      });

      test('flush after replace sends only the latest payload once', () async {
        await pipe.enqueue(
          type: TestEventTypes.directMessage,
          payload: <String, dynamic>{'text': 'old'},
          recipients: <String>['r1'],
          options: replaceOptions,
        );
        await pipe.enqueue(
          type: TestEventTypes.directMessage,
          payload: <String, dynamic>{'text': 'new'},
          recipients: <String>['r1'],
          options: replaceOptions,
        );

        await pipe.flush();

        final List<OutboundEnvelope> sent = transport.sentBatches.expand((List<OutboundEnvelope> b) => b).toList();
        expect(sent, hasLength(1));
        expect(sent.single.encodedPayload, contains('new'));
      });
    });

    test('onPostFlush is called after successful batch send', () async {
      List<OutboundEnvelope>? callbackBatch;
      BatchResult? callbackResult;

      pipe.onPostFlush = (batch, result) async {
        callbackBatch = batch;
        callbackResult = result;
      };

      await pipe.enqueue(type: TestEventTypes.directMessage, payload: {'text': 'post-flush'}, recipients: ['r1']);

      await pipe.flush();

      expect(callbackBatch, isNotNull);
      expect(callbackBatch!.length, 1);
      expect(callbackResult, isNotNull);
      expect(callbackResult!.success, isTrue);
    });

    test('onPostFlush is called on batch failure', () async {
      bool callbackInvoked = false;

      transport.resultBuilder = (_) => const BatchResult(serverTimestamp: 0, recipientResults: [], success: false, error: 'failed');

      pipe.onPostFlush = (batch, result) async {
        callbackInvoked = true;
      };

      await pipe.enqueue(type: TestEventTypes.directMessage, payload: {'text': 'fail'}, recipients: ['r1']);

      await pipe.flush();

      expect(callbackInvoked, isTrue);
    });

    test('onPostFlush exception does not break flush cycle', () async {
      pipe.onPostFlush = (batch, result) async {
        throw Exception('callback boom');
      };

      final tickets = await pipe.enqueue(type: TestEventTypes.directMessage, payload: {'text': 'survive'}, recipients: ['r1']);

      await pipe.flush();

      expect(tickets['r1']!.currentStatus, EventStatus.sent);
    });

    test('onPostFlush receives correct batch and result data', () async {
      transport.resultBuilder = (events) => BatchResult(
        serverTimestamp: 42000,
        recipientResults: events.map((e) => RecipientResult(recipientAddr: e.recipientAddr, isOnline: true)).toList(),
        success: true,
        responseData: <String, dynamic>{'r1': true},
      );

      BatchResult? callbackResult;
      pipe.onPostFlush = (batch, result) async {
        callbackResult = result;
      };

      await pipe.enqueue(type: TestEventTypes.directMessage, payload: {'text': 'data'}, recipients: ['r1']);

      await pipe.flush();

      expect(callbackResult!.serverTimestamp, 42000);
      expect(callbackResult!.responseData, isNotNull);
      expect(callbackResult!.responseData!['r1'], isTrue);
    });

    testOnOwnTime('eventResults are passed through to onPostFlush', () async {
      transport.resultBuilder = (List<OutboundEnvelope> events) => BatchResult(
        serverTimestamp: 1000,
        recipientResults: events.map((OutboundEnvelope e) => RecipientResult(recipientAddr: e.recipientAddr, isOnline: true)).toList(),
        eventResults: events.map((OutboundEnvelope e) => EventResult(eventId: e.eventId, disposition: EventDisposition.accepted)).toList(),
        success: true,
      );

      BatchResult? callbackResult;
      pipe.onPostFlush = (List<OutboundEnvelope> batch, BatchResult result) async {
        callbackResult = result;
      };

      await pipe.enqueue(type: TestEventTypes.directMessage, payload: {'text': 'event-results'}, recipients: ['r1']);

      await pipe.flush();
      await Future<void>.delayed(const Duration(milliseconds: 20));

      expect(callbackResult, isNotNull);
      expect(callbackResult!.eventResults.length, 1);
      expect(callbackResult!.eventResults.first.disposition, EventDisposition.accepted);
    });

    testOnOwnTime('rejected disposition removes event from store and marks failed', () async {
      transport.resultBuilder = (List<OutboundEnvelope> events) => BatchResult(
        serverTimestamp: 1000,
        recipientResults: events.map((OutboundEnvelope e) => RecipientResult(recipientAddr: e.recipientAddr, isOnline: true)).toList(),
        eventResults: events.map((OutboundEnvelope e) => EventResult(eventId: e.eventId, disposition: EventDisposition.rejected)).toList(),
        success: true,
      );

      final tickets = await pipe.enqueue(type: TestEventTypes.directMessage, payload: {'text': 'rejected'}, recipients: ['r1']);
      final ticket = tickets['r1']!;

      final statuses = <EventStatus>[];
      ticket.status.listen(statuses.add);

      await pipe.flush();
      await Future<void>.delayed(const Duration(milliseconds: 20));

      expect(statuses, contains(EventStatus.failed));
      expect(store.outbound.where((e) => e.eventId == ticket.eventId), isEmpty);
    });

    testOnOwnTime('AM-3697: deferred events stay queued without an attempt and go out on the next flush', () async {
      int call = 0;
      transport.resultBuilder = (List<OutboundEnvelope> events) {
        call++;
        if (call == 1) {
          // First flush: the transport sent r1 and held r2 back for the body limit.
          return BatchResult(
            serverTimestamp: 1000,
            recipientResults: const <RecipientResult>[],
            eventResults: <EventResult>[
              for (final OutboundEnvelope e in events)
                if (e.recipientAddr == 'r2') EventResult(eventId: e.eventId, disposition: EventDisposition.deferred),
            ],
            success: true,
          );
        }
        return const BatchResult(serverTimestamp: 2000, recipientResults: <RecipientResult>[], success: true);
      };

      final tickets = await pipe.enqueue(type: TestEventTypes.directMessage, payload: {'text': 'big'}, recipients: ['r1', 'r2']);

      await pipe.flush();
      await Future<void>.delayed(const Duration(milliseconds: 20));

      expect(tickets['r1']!.currentStatus, EventStatus.sent);
      expect(tickets['r2']!.currentStatus, EventStatus.queued);
      final OutboundEntry deferred = store.outbound.firstWhere((OutboundEntry e) => e.recipientAddr == 'r2');
      expect(deferred.status, EventStatus.queued);
      expect(deferred.sendAttempts, 0);
      expect(deferred.lastAttemptAt, isNull);

      await pipe.flush();
      await Future<void>.delayed(const Duration(milliseconds: 20));

      expect(transport.sentBatches.last.map((OutboundEnvelope e) => e.recipientAddr), <String>['r2']);
      expect(tickets['r2']!.currentStatus, EventStatus.sent);
    });

    testOnOwnTime('AM-3697: deferred events on a failed batch do not spend an attempt', () async {
      transport.resultBuilder = (List<OutboundEnvelope> events) => BatchResult(
        serverTimestamp: 0,
        recipientResults: const <RecipientResult>[],
        eventResults: <EventResult>[
          for (final OutboundEnvelope e in events)
            if (e.recipientAddr == 'r2') EventResult(eventId: e.eventId, disposition: EventDisposition.deferred),
        ],
        success: false,
        error: 'Batch request failed: HTTP 413',
      );

      await pipe.enqueue(type: TestEventTypes.directMessage, payload: {'text': 'big'}, recipients: ['r1', 'r2']);
      await pipe.flush();
      await Future<void>.delayed(const Duration(milliseconds: 20));

      final OutboundEntry sent = store.outbound.firstWhere((OutboundEntry e) => e.recipientAddr == 'r1');
      final OutboundEntry deferred = store.outbound.firstWhere((OutboundEntry e) => e.recipientAddr == 'r2');
      expect(sent.sendAttempts, 1);
      expect(deferred.sendAttempts, 0);
    });

    test('a decision about one event holds when the rest of its batch fails', () async {
      transport.resultBuilder = (List<OutboundEnvelope> events) => BatchResult(
        serverTimestamp: 0,
        recipientResults: const <RecipientResult>[],
        eventResults: <EventResult>[
          for (final OutboundEnvelope e in events)
            if (e.recipientAddr == 'r1')
              EventResult(eventId: e.eventId, disposition: EventDisposition.rejected)
            else if (e.recipientAddr == 'r3')
              EventResult(eventId: e.eventId, disposition: EventDisposition.deferred),
        ],
        success: false,
        error: 'Batch request failed: HTTP 503',
      );

      final Map<String, SendTicket> tickets = await pipe.enqueue(
        type: TestEventTypes.directMessage,
        payload: <String, dynamic>{'text': 'hello'},
        recipients: <String>['r1', 'r2', 'r3'],
      );
      final Future<List<EventStatus>> seen = tickets['r1']!.status.toList();
      await pipe.flush();
      Map<String, int> attempts() => <String, int>{for (final OutboundEntry e in store.outbound) e.recipientAddr: e.sendAttempts};

      expect(tickets['r1']!.currentStatus, EventStatus.failed);
      expect(attempts(), <String, int>{'r2': 1, 'r3': 0});
      expect(tickets['r2']!.currentStatus, EventStatus.queued);
      expect(tickets['r3']!.currentStatus, EventStatus.queued);

      transport.resultBuilder = null;
      await pipe.flush();
      expect(transport.sentBatches.last.map((OutboundEnvelope e) => e.recipientAddr), <String>['r2', 'r3']);
      expect(await seen, <EventStatus>[EventStatus.sending, EventStatus.failed]);
    });

    testOnOwnTime('events with no disposition are marked sent (server accepted implicitly)', () async {
      transport.resultBuilder = (List<OutboundEnvelope> events) => BatchResult(
        serverTimestamp: 1000,
        recipientResults: events.map((OutboundEnvelope e) => RecipientResult(recipientAddr: e.recipientAddr, isOnline: true)).toList(),
        eventResults: const <EventResult>[],
        success: true,
      );

      final tickets = await pipe.enqueue(type: TestEventTypes.directMessage, payload: {'text': 'no-disposition'}, recipients: ['r1', 'r2']);

      await pipe.flush();
      await Future<void>.delayed(const Duration(milliseconds: 20));

      expect(tickets['r1']!.currentStatus, EventStatus.sent);
      expect(tickets['r2']!.currentStatus, EventStatus.sent);

      final r2Entry = store.outbound.firstWhere((OutboundEntry e) => e.recipientAddr == 'r2');
      expect(r2Entry.status, EventStatus.sent);
    });

    testOnOwnTime('start/stop: stop prevents pending flush from firing', () async {
      final timedPipe = OutboundPipe(
        store: store,
        transport: transport,
        codecs: codecs,
        statusTracker: tracker,
        batchInterval: const Duration(milliseconds: 100),
        clock: clock,
        registry: kTestEventTypeRegistry,
      );

      await timedPipe.enqueue(type: TestEventTypes.directMessage, payload: {'text': 'periodic'}, recipients: ['r1']);

      timedPipe.start();
      timedPipe.stop();

      await Future<void>.delayed(const Duration(milliseconds: 250));
      expect(transport.sentBatches, isEmpty);

      timedPipe.dispose();
    });

    // ── PRD-CP-41 §A8 — shutdown blocks on in-flight flush ──────────

    testOnOwnTime('PRD-CP-41 A8: shutdown blocks until in-flight flush completes', () async {
      // The test holds the request itself: shutdown may only be through
      // once the request is.
      final Completer<void> request = transport.gate = Completer<void>();

      await pipe.enqueue(type: TestEventTypes.directMessage, payload: {'text': 'in-flight'}, recipients: ['r1']);

      final Future<void> flushFuture = pipe.flush();
      await transport.sendStarted.future;

      bool isDown = false;
      final Future<void> shutdown = pipe.shutdown().whenComplete(() => isDown = true);
      await Future<void>.delayed(const Duration(seconds: 4));
      expect(isDown, isFalse, reason: 'the request is still under way');

      request.complete();
      await shutdown;
      // The flush future itself must already be complete by now.
      await expectLater(flushFuture, completes);
      expect(transport.sentBatches, hasLength(1));
    });

    test('PRD-CP-41 A8: shutdown is idempotent when nothing is in flight', () async {
      await pipe.shutdown();
      await expectLater(pipe.shutdown(), completes);
    });

    // ── PRD-CP-41 §A9 — encrypted vs plaintext seqno discriminator ───

    test('PRD-CP-41 A9: encrypted types get a non-null seqno on enqueue', () async {
      // `directMessage` and `messageReaction` are both `encrypt: true`.
      await pipe.enqueue(type: TestEventTypes.directMessage, payload: {'text': 'with-seqno'}, recipients: ['r1']);
      await pipe.enqueue(type: TestEventTypes.messageReaction, payload: {'emoji': '👍'}, recipients: ['r1']);

      final List<int?> seqnos = store.outbound.map((OutboundEntry e) => e.seqno).toList();
      expect(seqnos, everyElement(isNotNull));
      // Per-recipient seqno must be monotonically increasing — the
      // first enqueue allocates 1, the second 2.
      expect(seqnos, <int?>[1, 2]);
    });

    test('PRD-CP-41 A9: plaintext types get a null seqno on enqueue', () async {
      // commPipeAck (`encrypt: false`), messageDeleted (`encrypt: false`),
      // and incomingCall (`encrypt: false`) all bypass seqno allocation
      // because plaintext events do not participate in the
      // gap-detection invariant.
      await pipe.enqueue(
        type: EventType.commPipeAck,
        payload: const <String, dynamic>{
          'acknowledgedEventUuids': <String>['x'],
        },
        recipients: ['r1'],
      );
      await pipe.enqueue(type: TestEventTypes.messageDeleted, payload: {'id': 'm1'}, recipients: ['r1']);
      await pipe.enqueue(type: TestEventTypes.incomingCall, payload: {'sdp': 's'}, recipients: ['r1']);

      expect(store.outbound, hasLength(3));
      expect(store.outbound.map((OutboundEntry e) => e.seqno).toList(), <int?>[null, null, null]);
    });

    test('PRD-CP-41 A9: per-recipient seqno counters are independent', () async {
      await pipe.enqueue(type: TestEventTypes.directMessage, payload: {'i': 1}, recipients: ['alice', 'bob']);
      await pipe.enqueue(type: TestEventTypes.directMessage, payload: {'i': 2}, recipients: ['alice']);

      final List<int?> aliceSeqnos = store.outbound
          .where((OutboundEntry e) => e.recipientAddr == 'alice')
          .map((OutboundEntry e) => e.seqno)
          .toList();
      final List<int?> bobSeqnos = store.outbound
          .where((OutboundEntry e) => e.recipientAddr == 'bob')
          .map((OutboundEntry e) => e.seqno)
          .toList();
      expect(aliceSeqnos, <int?>[1, 2]);
      expect(bobSeqnos, <int?>[1]);
    });

    // ── macos-outbound-wedge-hung-batch-post ─────────────────────────────────
    // A batch POST that never returns wedges the ENTIRE outbound queue until
    // the process restarts.
    //
    // Prod root cause: the app's injected batch `post`
    // (`lib/di/secure_messenger_module.dart`) ignores the comm_pipe timeout and
    // `HttpClientRaw` sets none, so after a macOS sleep / network change a
    // half-open keep-alive connection makes the POST hang forever. `_flush`
    // sets `_sending = true` and awaits `sendBatch`; the await never returns, so
    // the `finally { _sending = false }` never runs. Every later `flush()`
    // early-returns on `if (_sending) …`, and `start()` never resets `_sending`
    // — only a fresh OutboundPipe (app restart) clears it. Matches the live
    // repro: "sends stuck until I restarted; switching the network back did not
    // help."
    //
    // Fixed: `_flush` now bounds the send with `.timeout(_sendTimeout)` and the
    // app's injected `post` honours the transport timeout. A stalled send
    // becomes a whole-batch failure, `_sending` is released in `finally`, and
    // later messages still get their attempt — the queue can no longer wedge.
    test('a stalled sendBatch is bounded by sendTimeout — the pipe recovers instead of wedging', () async {
      final _HangingOutboundTransport hanging = _HangingOutboundTransport();
      final OutboundPipe pipe = OutboundPipe(
        store: store,
        transport: hanging,
        codecs: codecs,
        statusTracker: tracker,
        batchInterval: const Duration(milliseconds: 9999),
        // Short backstop so the test drives the timeout path deterministically.
        // Production keeps the ~30s default, well above the ~10s POST timeout.
        sendTimeout: const Duration(milliseconds: 80),
        clock: clock,
        registry: kTestEventTypeRegistry,
      );
      addTearDown(() {
        hanging.release();
        pipe.dispose();
      });

      // Message A: its sendBatch hangs, but `_sendTimeout` bounds it instead of
      // leaving `_sending` stuck true forever.
      await pipe.enqueue(type: TestEventTypes.directMessage, payload: <String, dynamic>{'text': 'A'}, recipients: <String>['r1']);
      await pipe.flush(); // completes (~80ms) via the timeout — does NOT hang
      expect(hanging.sendBatchCalls, 1);

      // Message B: because `_sending` was released, B reaches the transport on
      // the next flush — the wedge is gone.
      await pipe.enqueue(type: TestEventTypes.directMessage, payload: <String, dynamic>{'text': 'B'}, recipients: <String>['r2']);
      await pipe.flush();
      expect(hanging.sendBatchCalls, greaterThanOrEqualTo(2), reason: '`_sending` no longer sticks — B reached the transport');
      expect(hanging.recipientsSent, contains('r2'), reason: 'B was attempted, not stranded behind a wedged flush');
    });
  });

  group('OutboundPipe held events (AM-5073)', () {
    late _CountingEventStore store;
    late _HoldingTransport transport;
    late OutboundPipe pipe;
    late List<String> logs;

    setUp(() {
      store = _CountingEventStore();
      transport = _HoldingTransport();
      logs = <String>[];
      final StatusTracker tracker = StatusTracker();
      pipe = OutboundPipe(
        store: store,
        transport: transport,
        codecs: CodecRegistry(),
        statusTracker: tracker,
        registry: kTestEventTypeRegistry,
        clock: SystemClock(),
        batchConfig: const BatchConfig(maxBatchSize: 1),
        batchInterval: const Duration(milliseconds: 500),
        onLog: (LogLevel level, String message) => logs.add(message),
      );
    });

    Future<SendTicket> send(String to) async =>
        (await pipe.enqueue(type: TestEventTypes.directMessage, payload: <String, dynamic>{}, recipients: <String>[to]))[to]!;

    test('a pipe with only held events does nothing until they are released', () {
      fakeAsync((FakeAsync async) {
        transport.held['bound-later'] = Completer<void>();
        pipe.start();
        late SendTicket ticket;
        unawaited(send('bound-later').then((SendTicket value) => ticket = value));
        async.elapse(const Duration(seconds: 2));
        expect(transport.offered, <List<String>>[
          <String>['bound-later'],
        ]);
        expect(ticket.currentStatus, EventStatus.queued);
        final int reads = store.dequeueReadyCalls;
        final int probes = store.hasPendingOutboundCalls;
        final int lines = logs.length;

        async.elapse(const Duration(days: 1));
        expect(transport.offered, hasLength(1));
        expect(store.dequeueReadyCalls, reads);
        expect(store.hasPendingOutboundCalls, probes);
        expect(logs, hasLength(lines));

        transport.held.remove('bound-later')!.complete();
        async.elapse(const Duration(seconds: 1));
        expect(transport.offered, hasLength(2));
        expect(ticket.currentStatus, isNot(EventStatus.queued));
        pipe.stop();
      });
    });

    test('a held event neither delays nor starves the others, and takes no room in a batch', () {
      fakeAsync((FakeAsync async) {
        transport.held['held'] = Completer<void>();
        pipe.start();
        unawaited(send('held').then((_) => send('a')).then((_) => send('b')));
        async.elapse(const Duration(seconds: 3));
        expect(transport.offered, <List<String>>[
          <String>['held'],
          <String>['a'],
          <String>['b'],
        ]);
        final OutboundEntry held = store.outbound.singleWhere((OutboundEntry e) => e.status == EventStatus.queued);
        expect((held.recipientAddr, held.sendAttempts), ('held', 0));
        pipe.stop();
      });
    });

    test('a release that happens while the batch is on the way is not lost', () {
      fakeAsync((FakeAsync async) {
        final Completer<void> until = transport.held['peer'] = Completer<void>();
        transport.duringSend = () {
          transport.duringSend = null;
          transport.held.remove('peer');
          until.complete();
        };
        pipe.start();
        unawaited(send('peer'));
        async.elapse(const Duration(seconds: 2));
        expect(transport.offered, hasLength(2));
        expect(store.outbound.where((OutboundEntry e) => e.status == EventStatus.queued), isEmpty);
        pipe.stop();
      });
    });

    test('a timed hold ends by itself', () {
      fakeAsync((FakeAsync async) {
        final Completer<void> until = transport.held['peer'] = Completer<void>();
        pipe.start();
        unawaited(send('peer'));
        Future<void>.delayed(const Duration(minutes: 5), () {
          transport.held.clear();
          until.complete();
        });
        async.elapse(const Duration(minutes: 4));
        expect(transport.offered, hasLength(1));
        async.elapse(const Duration(minutes: 2));
        expect(transport.offered, hasLength(2));
        pipe.stop();
      });
    });
  });

  group('OutboundPipe retry budget', () {
    late InMemoryEventStore store;
    late MockOutboundTransport transport;
    late CodecRegistry codecs;
    late StatusTracker tracker;
    late Clock clock;

    setUp(() {
      store = InMemoryEventStore();
      transport = MockOutboundTransport();
      codecs = CodecRegistry();
      tracker = StatusTracker();
      clock = OwnClock();
    });

    OutboundPipe makePipe({int maxAttempts = 5}) {
      return OutboundPipe(
        store: store,
        transport: transport,
        codecs: codecs,
        statusTracker: tracker,
        registry: kTestEventTypeRegistry,
        batchConfig: BatchConfig(maxBatchSize: 10, maxAttempts: maxAttempts),
        batchInterval: const Duration(milliseconds: 9999),
        clock: clock,
      );
    }

    testOnOwnTime('transient failure leaves row in store, bumps send_attempts, re-queues ticket', () async {
      transport.resultBuilder = (_) =>
          const BatchResult(serverTimestamp: 0, recipientResults: <RecipientResult>[], success: false, error: 'boom');
      final OutboundPipe pipe = makePipe(maxAttempts: 5);
      addTearDown(pipe.dispose);

      final Map<String, SendTicket> tickets = await pipe.enqueue(
        type: TestEventTypes.directMessage,
        payload: <String, dynamic>{'text': 'transient'},
        recipients: <String>['r1'],
      );
      final SendTicket ticket = tickets['r1']!;
      final List<EventStatus> statuses = <EventStatus>[];
      ticket.status.listen(statuses.add);

      await pipe.flush();
      await Future<void>.delayed(const Duration(milliseconds: 20));

      expect(store.outbound, hasLength(1));
      expect(store.outbound.first.sendAttempts, 1);
      expect(ticket.currentStatus, EventStatus.queued, reason: 'transient failure must not terminate the ticket');
      expect(statuses, isNot(contains(EventStatus.failed)));
    });

    test('repeated failures stop at maxAttempts and remove row', () async {
      transport.resultBuilder = (_) =>
          const BatchResult(serverTimestamp: 0, recipientResults: <RecipientResult>[], success: false, error: 'boom');
      final OutboundPipe pipe = makePipe(maxAttempts: 3);
      addTearDown(pipe.dispose);

      final Map<String, SendTicket> tickets = await pipe.enqueue(
        type: TestEventTypes.directMessage,
        payload: <String, dynamic>{'text': 'doomed'},
        recipients: <String>['r1'],
      );
      final SendTicket ticket = tickets['r1']!;

      await pipe.flush();
      expect(store.outbound, hasLength(1));
      expect(store.outbound.first.sendAttempts, 1);

      await pipe.flush();
      expect(store.outbound.first.sendAttempts, 2);

      await pipe.flush();
      expect(store.outbound, isEmpty);
      expect(ticket.currentStatus, EventStatus.failed);

      final int batchesBefore = transport.sentBatches.length;
      await pipe.flush();
      expect(transport.sentBatches.length, batchesBefore, reason: 'budget exhausted; nothing more to send');
    });

    testOnOwnTime('successful send before exhaustion does not bump attempts', () async {
      bool failNext = true;
      transport.resultBuilder = (List<OutboundEnvelope> events) {
        if (failNext) {
          return const BatchResult(serverTimestamp: 0, recipientResults: <RecipientResult>[], success: false, error: 'boom');
        }
        return BatchResult(
          serverTimestamp: 1000,
          recipientResults: events.map((OutboundEnvelope e) => RecipientResult(recipientAddr: e.recipientAddr, isOnline: true)).toList(),
          success: true,
        );
      };

      final OutboundPipe pipe = makePipe(maxAttempts: 3);
      addTearDown(pipe.dispose);

      final Map<String, SendTicket> tickets = await pipe.enqueue(
        type: TestEventTypes.directMessage,
        payload: <String, dynamic>{'text': 'recovers'},
        recipients: <String>['r1'],
      );

      await pipe.flush();
      expect(store.outbound.first.sendAttempts, 1);

      failNext = false;
      await pipe.flush();
      await Future<void>.delayed(const Duration(milliseconds: 20));

      expect(store.outbound.first.status, EventStatus.sent);
      expect(store.outbound.first.sendAttempts, 1, reason: 'success path must not increment send_attempts further');
      expect(tickets['r1']!.currentStatus, EventStatus.sent);
    });

    testOnOwnTime('maxAttempts == 1 fails permanently on the first failure', () async {
      transport.resultBuilder = (_) =>
          const BatchResult(serverTimestamp: 0, recipientResults: <RecipientResult>[], success: false, error: 'boom');
      final OutboundPipe pipe = makePipe(maxAttempts: 1);
      addTearDown(pipe.dispose);

      final Map<String, SendTicket> tickets = await pipe.enqueue(
        type: TestEventTypes.directMessage,
        payload: <String, dynamic>{'text': 'one-shot'},
        recipients: <String>['r1'],
      );

      await pipe.flush();
      await Future<void>.delayed(const Duration(milliseconds: 20));

      expect(store.outbound, isEmpty);
      expect(tickets['r1']!.currentStatus, EventStatus.failed);
    });

    testOnOwnTime('permanent failure emits failed exactly once', () async {
      transport.resultBuilder = (_) =>
          const BatchResult(serverTimestamp: 0, recipientResults: <RecipientResult>[], success: false, error: 'boom');
      final OutboundPipe pipe = makePipe(maxAttempts: 2);
      addTearDown(pipe.dispose);

      final Map<String, SendTicket> tickets = await pipe.enqueue(
        type: TestEventTypes.directMessage,
        payload: <String, dynamic>{'text': 'count-emissions'},
        recipients: <String>['r1'],
      );
      final List<EventStatus> statuses = <EventStatus>[];
      tickets['r1']!.status.listen(statuses.add);

      await pipe.flush(); // attempt 1: transient — re-queued
      await pipe.flush(); // attempt 2: budget exhausted — terminal failed
      // Extra ticks: row is gone, no further status emission expected.
      await pipe.flush();
      await pipe.flush();
      await Future<void>.delayed(const Duration(milliseconds: 20));

      expect(statuses.where((EventStatus s) => s == EventStatus.failed).length, 1, reason: 'only the terminal failure emits failed');
      expect(tickets['r1']!.currentStatus, EventStatus.failed);
    });

    testOnOwnTime('per-recipient counters are independent', () async {
      // r1 always fails, r2 always succeeds.
      transport.resultBuilder = (List<OutboundEnvelope> events) {
        final List<EventResult> eventResults = events
            .map(
              (OutboundEnvelope e) => EventResult(
                eventId: e.eventId,
                disposition: e.recipientAddr == 'r1' ? EventDisposition.rejected : EventDisposition.accepted,
              ),
            )
            .toList();
        return BatchResult(
          serverTimestamp: 1000,
          recipientResults: events.map((OutboundEnvelope e) => RecipientResult(recipientAddr: e.recipientAddr, isOnline: true)).toList(),
          eventResults: eventResults,
          success: true,
        );
      };
      final OutboundPipe pipe = makePipe(maxAttempts: 5);
      addTearDown(pipe.dispose);

      final Map<String, SendTicket> tickets = await pipe.enqueue(
        type: TestEventTypes.directMessage,
        payload: <String, dynamic>{'text': 'fanout'},
        recipients: <String>['r1', 'r2'],
      );

      await pipe.flush();
      await Future<void>.delayed(const Duration(milliseconds: 20));

      // r1 was rejected per-event => removed + failed (CP-31 path, no counter
      // bump). r2 was accepted => sent.
      expect(tickets['r1']!.currentStatus, EventStatus.failed);
      expect(tickets['r2']!.currentStatus, EventStatus.sent);
      // The retry-budget path is exercised in the previous tests; here we
      // confirm that per-recipient outcomes do not leak across rows.
      expect(store.outbound.where((OutboundEntry e) => e.recipientAddr == 'r1'), isEmpty);
      expect(store.outbound.where((OutboundEntry e) => e.recipientAddr == 'r2'), hasLength(1));
    });

    // ── PRD-229 B1 — wake-signal gating of the periodic batch tick ────

    group('PRD-229 B1 wake-signal gating', () {
      late _CountingEventStore countingStore;
      late OutboundPipe gatedPipe;

      setUp(() {
        countingStore = _CountingEventStore();
        gatedPipe = OutboundPipe(
          store: countingStore,
          transport: transport,
          codecs: codecs,
          statusTracker: StatusTracker(),
          batchInterval: const Duration(milliseconds: 40),
          clock: clock,
          registry: kTestEventTypeRegistry,
        );
      });

      tearDown(() => gatedPipe.dispose());

      testOnOwnTime('idle ticks after drain perform no store reads', () async {
        gatedPipe.start();

        // ~7 ticks elapse. The first consumes the start() wake signal (one
        // batch read + one existence probe); every later tick must return
        // without touching the store.
        await Future<void>.delayed(const Duration(milliseconds: 300));

        expect(countingStore.dequeueReadyCalls, 1);
        expect(countingStore.hasPendingOutboundCalls, 1);
      });

      testOnOwnTime('enqueue re-arms the tick, the batch is sent, then the tick quiesces again', () async {
        gatedPipe.start();
        await Future<void>.delayed(const Duration(milliseconds: 150));

        // noAck type: the row is removed on successful send, so the store
        // genuinely drains afterwards.
        await gatedPipe.enqueue(
          type: TestEventTypes.messageReaction,
          payload: <String, dynamic>{'emoji': '👍'},
          recipients: <String>['r1'],
        );
        await Future<void>.delayed(const Duration(milliseconds: 200));

        expect(transport.sentBatches, hasLength(1));

        final int readsAfterSend = countingStore.dequeueReadyCalls;
        await Future<void>.delayed(const Duration(milliseconds: 300));
        expect(countingStore.dequeueReadyCalls, readsAfterSend);
      });

      testOnOwnTime('transient transport failure keeps the tick polling — retries are not stranded', () async {
        // Model the sqlite store's retry cooldown: an attempted row stays in
        // the store but is not returned by dequeueReady until the cooldown
        // elapses (never, within this test).
        countingStore.simulateRetryCooldown = true;
        transport.resultBuilder = (List<OutboundEnvelope> events) =>
            const BatchResult(serverTimestamp: 0, recipientResults: <RecipientResult>[], success: false, error: 'down');

        gatedPipe.start();
        await Future<void>.delayed(const Duration(milliseconds: 150));

        await gatedPipe.enqueue(
          type: TestEventTypes.messageReaction,
          payload: <String, dynamic>{'emoji': '👍'},
          recipients: <String>['r1'],
        );
        await Future<void>.delayed(const Duration(milliseconds: 200));

        // The failed row stays in the store awaiting its retry cooldown.
        // hasPendingOutbound must keep the tick armed even though
        // dequeueReady currently returns nothing flushable.
        expect(countingStore.outbound, isNotEmpty);
        final int readsAfterFailure = countingStore.dequeueReadyCalls;
        await Future<void>.delayed(const Duration(milliseconds: 300));
        expect(countingStore.dequeueReadyCalls, greaterThan(readsAfterFailure));
      });
    });
  });
}

/// [InMemoryEventStore] that counts the store calls the PRD-229 B1 gate is
/// supposed to eliminate at idle.
class _CountingEventStore extends InMemoryEventStore {
  int dequeueReadyCalls = 0;
  int hasPendingOutboundCalls = 0;

  /// When `true`, rows that have been attempted (`sendAttempts > 0`) are
  /// held back from [dequeueReady] — mimicking the sqlite store's retry
  /// cooldown, which [InMemoryEventStore] does not model.
  bool simulateRetryCooldown = false;

  @override
  Future<List<OutboundEntry>> dequeueReady({
    int limit = 100,
    Duration cooldown = const Duration(seconds: 60),
    int? maxAttempts,
    Set<String> excluding = const <String>{},
  }) async {
    dequeueReadyCalls++;
    final List<OutboundEntry> ready = await super.dequeueReady(
      limit: limit,
      cooldown: cooldown,
      maxAttempts: maxAttempts,
      excluding: excluding,
    );
    if (!simulateRetryCooldown) return ready;
    return ready.where((OutboundEntry e) => e.sendAttempts == 0).toList();
  }

  @override
  Future<bool> hasPendingOutbound({Set<String> excluding = const <String>{}}) {
    hasPendingOutboundCalls++;
    return super.hasPendingOutbound(excluding: excluding);
  }
}

/// Holds what [held] names until its completer completes; sends the rest.
class _HoldingTransport extends MockOutboundTransport {
  final Map<String, Completer<void>> held = <String, Completer<void>>{};

  /// Runs while a batch is on the way, before its answer is applied.
  void Function()? duringSend;

  List<List<String>> get offered => <List<String>>[
    for (final List<OutboundEnvelope> batch in sentBatches) <String>[for (final OutboundEnvelope e in batch) e.recipientAddr],
  ];

  @override
  Future<BatchResult> sendBatch(List<OutboundEnvelope> events) async {
    await super.sendBatch(events);
    final List<EventResult> results = <EventResult>[
      for (final OutboundEnvelope e in events)
        if (held[e.recipientAddr] case final Completer<void> until)
          EventResult(eventId: e.eventId, disposition: EventDisposition.deferred, holdUntil: until.future),
    ];
    duringSend?.call();
    return BatchResult(serverTimestamp: 1, recipientResults: const <RecipientResult>[], success: true, eventResults: results);
  }
}

class _ReverseCodec implements EventCodec {
  @override
  Future<String> encode(Map<String, dynamic> payload, {required String recipientId, required EventType type}) async => 'REVERSED';

  @override
  Future<Map<String, dynamic>> decode(
    String encodedPayload, {
    required String senderId,
    required EventType type,
    String? encryptionType,
  }) async => {'raw': encodedPayload};
}

/// PRD-235 IT-6 — a codec whose `encode` throws for one target recipient
/// (simulating SessionNotEstablished on an un-encryptable peer) and passes
/// through for all others, so a partial fan-out can be exercised.
class _SelectiveEncodeFailureCodec implements EventCodec {
  _SelectiveEncodeFailureCodec(this.failForRecipient);
  final String failForRecipient;

  @override
  Future<String> encode(Map<String, dynamic> payload, {required String recipientId, required EventType type}) async {
    if (recipientId == failForRecipient) {
      throw StateError('simulated SessionNotEstablished for $recipientId');
    }
    return '{"r":"$recipientId"}';
  }

  @override
  Future<Map<String, dynamic>> decode(
    String encodedPayload, {
    required String senderId,
    required EventType type,
    String? encryptionType,
  }) async => <String, dynamic>{};
}

/// [OutboundTransport] whose `sendBatch` never completes until [release] is
/// called — models a batch POST hung on a half-open connection with no request
/// timeout. Proves that a stalled send wedges [OutboundPipe] via the `_sending`
/// guard (macos-outbound-wedge-hung-batch-post).
class _HangingOutboundTransport implements OutboundTransport {
  int sendBatchCalls = 0;
  final List<String> recipientsSent = <String>[];

  /// Completes the moment `sendBatch` is first entered, so a test can wait for
  /// the flush to be genuinely in flight before asserting the wedge.
  final Completer<void> started = Completer<void>();

  final Completer<BatchResult> _release = Completer<BatchResult>();

  /// Lets the in-flight `sendBatch` finally complete (used in teardown so no
  /// future is left dangling).
  void release() {
    if (!_release.isCompleted) {
      _release.complete(const BatchResult(serverTimestamp: 1, recipientResults: <RecipientResult>[], success: true));
    }
  }

  @override
  Future<BatchResult> sendBatch(List<OutboundEnvelope> events) {
    sendBatchCalls++;
    recipientsSent.addAll(events.map((OutboundEnvelope e) => e.recipientAddr));
    if (!started.isCompleted) started.complete();
    return _release.future;
  }
}
