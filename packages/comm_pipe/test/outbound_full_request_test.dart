import 'dart:async';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:test/test.dart';

import 'fixtures/test_event_types.dart';
import 'helpers.dart';

/// AM-5689 — what does not fit into a full request goes right after it, not with the next tick. The tick never comes here.
void main() {
  late InMemoryEventStore store;
  late MockOutboundTransport transport;
  late OutboundPipe pipe;

  setUp(() {
    store = InMemoryEventStore();
    transport = MockOutboundTransport();
    pipe = OutboundPipe(
      store: store,
      transport: transport,
      codecs: CodecRegistry(),
      statusTracker: StatusTracker(),
      batchInterval: const Duration(hours: 1),
      batchConfig: const BatchConfig(maxBatchSize: 3),
      clock: SystemClock(),
      registry: kTestEventTypeRegistry,
    )..start();
  });

  tearDown(() => pipe.dispose());

  Future<void> enqueue(int count) async {
    for (int i = 0; i < count; i++) {
      await pipe.enqueue(type: TestEventTypes.directMessage, payload: <String, dynamic>{'text': '$i'}, recipients: <String>['r$i']);
    }
  }

  List<List<String>> requests() => <List<String>>[
    for (final List<OutboundEnvelope> batch in transport.sentBatches) <String>[for (final OutboundEnvelope e in batch) e.recipientAddr],
  ];

  Future<void> settle() => Future<void>.delayed(const Duration(milliseconds: 20));

  BatchResult answer(List<OutboundEnvelope> batch, Map<String, EventDisposition> to, {bool success = true}) => BatchResult(
    serverTimestamp: 1,
    recipientResults: const <RecipientResult>[],
    eventResults: <EventResult>[
      for (final OutboundEnvelope e in batch)
        EventResult(eventId: e.eventId, disposition: to[e.recipientAddr] ?? EventDisposition.accepted),
    ],
    success: success,
  );

  test('all of it goes, one request after the other', () async {
    transport.gate = Completer<void>();
    await enqueue(7);
    final Future<void> first = pipe.flush();
    await settle();
    expect(requests(), hasLength(1), reason: 'the next one waits for the answer');
    transport.gate!.complete();
    await first;
    await settle();
    expect(requests(), <List<String>>[
      <String>['r0', 'r1', 'r2'],
      <String>['r3', 'r4', 'r5'],
      <String>['r6'],
    ]);
  });

  test('what comes during a request that was not full waits for the tick', () async {
    transport.gate = Completer<void>();
    await enqueue(2);
    final Future<void> first = pipe.flush();
    await transport.sendStarted.future;
    await enqueue(2);
    transport.gate!.complete();
    await first;
    await settle();
    expect(requests(), hasLength(1));
  });

  test('one that did not get through is not followed', () async {
    transport.resultBuilder = (List<OutboundEnvelope> batch) => answer(batch, const <String, EventDisposition>{}, success: false);
    await enqueue(6);
    await pipe.flush();
    await settle();
    expect(requests(), hasLength(1));
  });

  test('events that are refused do not come again, and the rest goes on', () async {
    transport.resultBuilder = (List<OutboundEnvelope> batch) => answer(batch, const <String, EventDisposition>{
      'r0': EventDisposition.rejected,
      'r1': EventDisposition.rejected,
      'r2': EventDisposition.rejected,
      'r4': EventDisposition.rejected,
    });
    await enqueue(6);
    await pipe.flush();
    await settle();
    expect(requests(), <List<String>>[
      <String>['r0', 'r1', 'r2'],
      <String>['r3', 'r4', 'r5'],
    ], reason: 'the third finds nothing and is not sent');
  });

  test('one of which an event was held back waits for the tick: it would only come round again', () async {
    transport.resultBuilder = (List<OutboundEnvelope> batch) => answer(batch, const <String, EventDisposition>{
      'r0': EventDisposition.deferred,
      'r1': EventDisposition.deferred,
      'r2': EventDisposition.deferred,
    });
    await enqueue(6);
    await pipe.flush();
    await settle();
    expect(requests(), hasLength(1));
  });

  test('nothing follows once the pipe was stopped', () async {
    transport.gate = Completer<void>();
    await enqueue(6);
    final Future<void> first = pipe.flush();
    await transport.sendStarted.future;
    pipe.stop();
    transport.gate!.complete();
    await first;
    await settle();
    expect(requests(), hasLength(1));
  });
}
