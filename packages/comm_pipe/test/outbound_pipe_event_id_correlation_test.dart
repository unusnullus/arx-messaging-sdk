import 'dart:convert';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:test/test.dart';

import 'fixtures/test_event_types.dart';
import 'helpers.dart';

/// AM-1936 — correlate a rejected send by wire event ID without logging the peer or payload.
void main() {
  group('AM-1936 — the outbound log line is joinable to the entry it describes', () {
    late InMemoryEventStore store;
    late OutboundPipe pipe;
    late List<String> logs;
    late List<LogLevel> levels;

    setUp(() {
      store = InMemoryEventStore();
      logs = <String>[];
      levels = <LogLevel>[];
      pipe = OutboundPipe(
        store: store,
        transport: MockOutboundTransport(),
        codecs: CodecRegistry(),
        statusTracker: StatusTracker(),
        batchInterval: const Duration(milliseconds: 9999),
        clock: SystemClock(),
        registry: kTestEventTypeRegistry,
        onLog: (LogLevel level, String message) {
          levels.add(level);
          logs.add(message);
        },
      );
    });

    tearDown(() => pipe.dispose());

    String outboundLine() => logs.singleWhere((String l) => l.startsWith('outbound: '));

    test('the id on the `outbound:` line is the entry id, not a throwaway uuid', () async {
      await pipe.enqueue(type: TestEventTypes.directMessage, payload: <String, dynamic>{'text': 'hi'}, recipients: <String>['r1']);

      final String persistedEventId = store.outbound.single.eventId;

      // The assertion that matters: the logged id must be the SAME value the
      // store holds. Asserting `contains('eventId=')` would pass against the
      // old throwaway uuid and guard nothing.
      expect(outboundLine(), contains('eventId=$persistedEventId'));
      expect(outboundLine(), isNot(contains('clientUuid=')), reason: 'the old label named a value that existed nowhere else');
    });

    for (final (type, payload, keepalive, expectedLevel) in [
      (TestEventTypes.directMessage, {'text': 'private-text'}, false, LogLevel.info),
      (
        TestEventTypes.directMessage,
        {
          'group_call': {'key': 'private-key', 'capability': 'private-capability'},
        },
        false,
        LogLevel.info,
      ),
      (TestEventTypes.incomingCall, {'sdp': 'private-offer${'x' * 2048}'}, false, LogLevel.info),
      (TestEventTypes.renegotiateCall, {'kind': 'private-keepalive'}, true, LogLevel.debug),
      (
        EventType.commPipeAck,
        {
          'acknowledgedEventUuids': ['private-ack'],
        },
        false,
        LogLevel.debug,
      ),
    ]) {
      test('${type.wireValue} (${payload.keys.single}) retains its wire data but logs only diagnostics', () async {
        await pipe.enqueue(
          type: type,
          payload: payload,
          recipients: ['private-recipient'],
          metadata: {'keepalive': keepalive, 'chatId': 'private-chat'},
        );
        final entry = store.outbound.single;
        expect(entry.recipientAddr, 'private-recipient');
        expect(jsonDecode(entry.encodedPayload), payload);
        expect(levels.single, expectedLevel);
        expect(logs.single, contains('eventId=${entry.eventId}'));
        expect(logs.single, isNot(contains('private-')));
      });
    }

    test('a fan-out logs each entry ID without recipient details', () async {
      await pipe.enqueue(
        type: TestEventTypes.directMessage,
        payload: <String, dynamic>{'text': 'group'},
        recipients: <String>['r1', 'r2', 'r3'],
      );

      final List<String> lines = logs.where((String l) => l.startsWith('outbound: ')).toList(growable: false);
      expect(lines.length, 3);

      for (final OutboundEntry entry in store.outbound) {
        expect(lines, contains('outbound: eventId=${entry.eventId} eventName=${entry.type.wireValue}'));
      }
    });

    test('a caller-supplied event id is the one logged, so a host row joins too', () async {
      // Hosts pre-allocate an id to align a local DB row with the wire event.
      // If the log invented its own, the host row could not be joined either.
      final String preAllocated = await pipe.generateEventId();

      await pipe.enqueue(
        type: TestEventTypes.directMessage,
        payload: <String, dynamic>{'text': 'hi'},
        recipients: <String>['r1'],
        eventId: preAllocated,
      );

      expect(store.outbound.single.eventId, preAllocated);
      expect(outboundLine(), contains('eventId=$preAllocated'));
    });
  });
}
