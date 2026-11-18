import 'package:comm_pipe/comm_pipe.dart';
import 'package:test/test.dart';

import 'fixtures/test_event_types.dart';
import 'helpers.dart';

/// AM-1936 — a rejected send must be traceable back to the send that made it.
///
/// The production line that opened the ticket read, in full:
///   `event rejected by server: eventId=#u557 payloadSize=260B`
/// and `#u557` appeared **exactly once** in a 3047-line export. The reason was
/// not that the export was short on lines: `OutboundPipe` logs an `outbound:`
/// line at `info` for every non-steady-state send, carrying the event name,
/// the recipient and a payload preview. It just labelled that line with a
/// `Uuid().v4()` minted inside the log call and stored nowhere, so it shared no
/// identifier with the entry, the store row, or the server's per-event
/// response. Two lines about the same send, no way to join them.
///
/// AM-1936's first draft closed the gap by copying the recipient addr onto the
/// reject line instead. That was the wrong half to fix — the addr had been
/// deliberately stripped from that `warn` line (AM-1596), and it was already
/// present on `outbound:` anyway. These tests pin the join instead, so the
/// reject line can stay free of the peer address.
void main() {
  group('AM-1936 — the outbound log line is joinable to the entry it describes', () {
    late InMemoryEventStore store;
    late OutboundPipe pipe;
    late List<String> logs;

    setUp(() {
      store = InMemoryEventStore();
      logs = <String>[];
      pipe = OutboundPipe(
        store: store,
        transport: MockOutboundTransport(),
        codecs: CodecRegistry(),
        statusTracker: StatusTracker(),
        batchInterval: const Duration(milliseconds: 9999),
        clock: SystemClock(),
        registry: kTestEventTypeRegistry,
        onLog: (LogLevel _, String message) => logs.add(message),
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

    test('a fan-out logs each recipient under that recipient own entry id', () async {
      await pipe.enqueue(
        type: TestEventTypes.directMessage,
        payload: <String, dynamic>{'text': 'group'},
        recipients: <String>['r1', 'r2', 'r3'],
      );

      final List<String> lines = logs.where((String l) => l.startsWith('outbound: ')).toList(growable: false);
      expect(lines.length, 3);

      // Each line must pair ITS recipient with ITS entry id. A single shared
      // id across the fan-out would still satisfy "the id is in the store" but
      // would make a per-recipient rejection untraceable — which is exactly
      // the group-message case the ticket cares about.
      for (final OutboundEntry entry in store.outbound) {
        final String line = lines.singleWhere((String l) => l.contains('eventId=${entry.eventId}'));
        expect(line, contains('recipient=${entry.recipientAddr}'));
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
