import 'package:comm_pipe/comm_pipe.dart';
import 'package:test/test.dart';

import 'fixtures/test_event_types.dart';
import 'helpers.dart';

// AM-5418: when each attempt of a hang-up goes out while every request fails, with the real store and the default limits.
void main() {
  test('a hang-up goes out after 0, 5, 10, 70, 130, 190 and 250 seconds, a message as before', () async {
    final _Clock clock = _Clock();
    final EventStoreSqlite store = await EventStoreSqlite.open(dbPath: ':memory:', clock: clock, registry: kTestEventTypeRegistry);
    addTearDown(store.close);
    final MockOutboundTransport transport = MockOutboundTransport()
      ..resultBuilder = (_) => const BatchResult(serverTimestamp: 0, recipientResults: <RecipientResult>[], success: false);
    final OutboundPipe pipe = OutboundPipe(
      store: store,
      transport: transport,
      codecs: CodecRegistry(),
      statusTracker: StatusTracker(),
      registry: kTestEventTypeRegistry,
      batchInterval: const Duration(hours: 1),
      clock: clock,
    );
    addTearDown(pipe.dispose);
    final Map<String, SendTicket> tickets = <String, SendTicket>{
      for (final EventType type in <EventType>[TestEventTypes.callE2eEnd, TestEventTypes.directMessage])
        type.wireValue: (await pipe.enqueue(type: type, payload: const <String, dynamic>{}, recipients: const <String>['r1']))['r1']!,
    };

    final Map<String, List<int>> sentAt = <String, List<int>>{for (final String type in tickets.keys) type: <int>[]};
    for (int second = 0; second <= 400; second++) {
      final int before = transport.sentBatches.length;
      await pipe.flush();
      for (final OutboundEnvelope event in transport.sentBatches.skip(before).expand((List<OutboundEnvelope> batch) => batch)) {
        sentAt[event.type]!.add(second);
      }
      clock.ms += 1000;
    }

    expect(sentAt['call_e2e_end'], <int>[0, 5, 10, 70, 130, 190, 250]);
    expect(sentAt['direct_message'], <int>[0, 60, 120, 180, 240]);
    expect(tickets.values.map((SendTicket ticket) => ticket.currentStatus), everyElement(EventStatus.failed));
    expect(await store.hasPendingOutbound(), isFalse);
  });
}

final class _Clock implements Clock {
  int ms = 1700000000000;

  @override
  Future<DateTime> now() async => DateTime.fromMillisecondsSinceEpoch(ms, isUtc: true);
}
