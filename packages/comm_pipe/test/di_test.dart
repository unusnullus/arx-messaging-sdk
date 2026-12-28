import 'package:comm_pipe/comm_pipe.dart';
import 'fixtures/test_event_types.dart';
import 'package:get_it/get_it.dart';
import 'package:test/test.dart';

import 'helpers.dart';

void main() {
  group('CommPipeDI', () {
    late GetIt locator;

    setUp(() {
      locator = GetIt.asNewInstance();
    });

    tearDown(() async {
      if (locator.isRegistered<CommPipe>()) {
        locator<CommPipe>().dispose();
      }
      await locator.reset();
    });

    test('register puts all components into the container', () {
      final store = InMemoryEventStore();
      final inTransport = MockInboundTransport();
      final outTransport = MockOutboundTransport();
      final Clock clock = SystemClock();

      CommPipeDI.register(
        locator,
        store: store,
        inboundTransport: inTransport,
        outboundTransport: outTransport,
        clock: clock,
        registry: kTestEventTypeRegistry,
      );

      expect(locator.isRegistered<CodecRegistry>(), isTrue);
      expect(locator.isRegistered<StatusTracker>(), isTrue);
      expect(locator.isRegistered<Dispatcher>(), isTrue);
      expect(locator.isRegistered<Batcher>(), isTrue);
      expect(locator.isRegistered<OutboundPipe>(), isTrue);
      expect(locator.isRegistered<InboundPipe>(), isTrue);
      expect(locator.isRegistered<CommPipe>(), isTrue);
    });

    test('AM-5301 — what the config says is durable reaches the InboundPipe', () async {
      final InMemoryEventStore store = InMemoryEventStore();
      final MockInboundTransport transport = MockInboundTransport();
      bool isOn = true;
      CommPipeDI.register(
        locator,
        store: store,
        inboundTransport: transport,
        outboundTransport: MockOutboundTransport(),
        clock: SystemClock(),
        registry: kTestEventTypeRegistry,
        config: CommPipeConfig(awaitInboundCommit: (_) => isOn, isDurableContent: (_) => true),
      );
      locator<CodecRegistry>().register(TestEventTypes.directMessage, const PassthroughCodec());
      final InboundPipe pipe = locator<InboundPipe>();
      pipe.subscribe(EventChannel.message).listen((_) {});
      await pipe.start(processInterval: const Duration(hours: 1));
      await Future<void>.delayed(const Duration(milliseconds: 20)); // The pass of the start itself.
      transport.emit(const RawInboundEvent(id: 'a', name: 'direct_message', data: '{}', senderAddr: 'peer', timestamp: 1));
      await Future<void>.delayed(Duration.zero);
      isOn = false;
      await pipe.processQueue();
      await pipe.processQueue();
      expect(await store.isDuplicate('a'), isTrue);
      pipe.stop();
    });

    // AM-3011 — the TTL sweep deletes user data, so its kill switch must be
    // reachable from a remote flag rather than a store release. Both
    // construction sites once dropped the value on the floor: the parameter
    // existed, the documentation promised it, and nothing threaded it through.
    test('AM-3011 — both construction sites thread CommPipeConfig.submittedRetention to the OutboundPipe', () {
      final InMemoryEventStore store = InMemoryEventStore();
      const CommPipeConfig disabled = CommPipeConfig(submittedRetention: Duration.zero);

      CommPipeDI.register(
        locator,
        store: store,
        inboundTransport: MockInboundTransport(),
        outboundTransport: MockOutboundTransport(),
        clock: SystemClock(),
        registry: kTestEventTypeRegistry,
        config: disabled,
      );
      expect(locator<OutboundPipe>().submittedRetention, Duration.zero);

      final CommPipe direct = CommPipe(
        config: disabled,
        store: InMemoryEventStore(),
        transports: TransportBundle(inbound: MockInboundTransport(), outbound: MockOutboundTransport()),
        registry: kTestEventTypeRegistry,
      );
      addTearDown(direct.dispose);
      expect(direct.outbound.submittedRetention, Duration.zero);

      // The default still ships the real TTL, so the knob is opt-in.
      expect(
        CommPipe(
          config: const CommPipeConfig(),
          store: InMemoryEventStore(),
          transports: TransportBundle(inbound: MockInboundTransport(), outbound: MockOutboundTransport()),
          registry: kTestEventTypeRegistry,
        ).outbound.submittedRetention,
        OutboundPipe.kDefaultSubmittedRetention,
      );
    });

    test('AM-2585 — the registered CommPipe owns the store, so WAL reclaim runs', () async {
      // `CommPipeDI.register` takes `store` as required and hands it to the
      // Batcher, the OutboundPipe and the InboundPipe — but not to the
      // `CommPipe` itself. Events stored and read correctly, so nothing looked
      // broken, while every WAL-reclaim path the pipe owns quietly did
      // nothing: `quiesceForSuspend` checkpointed no store,
      // `configureAutoReclaim` was a no-op on both edges, `reclaimWal` was
      // dead, and `shutdown` never closed the store.
      //
      // Found in production as a 23 MB event-store `-wal` against a 4 KB main
      // database, still growing, on an App Group file the NSE also opens.
      final store = InMemoryEventStore();

      CommPipeDI.register(
        locator,
        store: store,
        inboundTransport: MockInboundTransport(),
        outboundTransport: MockOutboundTransport(),
        clock: SystemClock(),
        registry: kTestEventTypeRegistry,
      );

      await locator<CommPipe>().quiesceForSuspend(stopTransports: false, drainTimeout: const Duration(milliseconds: 50));

      expect(store.checkpointCallCount, 1, reason: 'the pause edge must checkpoint the store it was given');
      expect(store.lastAutoReclaimEnabled, isFalse, reason: 'and must turn store-owned reclaim off for the suspension');
    });

    test('AM-2585 — reclaimWal reaches the store', () async {
      final store = InMemoryEventStore();

      CommPipeDI.register(
        locator,
        store: store,
        inboundTransport: MockInboundTransport(),
        outboundTransport: MockOutboundTransport(),
        clock: SystemClock(),
        registry: kTestEventTypeRegistry,
      );

      await locator<CommPipe>().reclaimWal(truncate: true);

      expect(store.checkpointCallCount, 1);
      expect(store.lastCheckpointTruncate, isTrue);
    });

    test('AM-2585 — clearStore reaches the store, so an account wipe actually wipes', () async {
      // The row that is not about performance. `clearStore()` is what
      // `SecureMessengerImpl.wipeAllData()` calls on account reset and
      // self-destruct. With a null `_store` it logged "clearing event store"
      // and cleared nothing: outbound queue, inbound queue, dedup table and
      // seqno counters all stayed on disk after a wipe.
      final store = InMemoryEventStore();

      CommPipeDI.register(
        locator,
        store: store,
        inboundTransport: MockInboundTransport(),
        outboundTransport: MockOutboundTransport(),
        clock: SystemClock(),
        registry: kTestEventTypeRegistry,
      );

      await locator<CommPipe>().clearStore();

      expect(store.clearCallCount, 1, reason: 'a wipe that reaches no store is a wipe that leaves the data behind');
    });

    test('AM-2585 — shutdown closes the store it was given', () async {
      // Logout / account switch. A null `_store` left the connection open,
      // which on iOS means an App Group file still held across suspension.
      final store = InMemoryEventStore();

      CommPipeDI.register(
        locator,
        store: store,
        inboundTransport: MockInboundTransport(),
        outboundTransport: MockOutboundTransport(),
        clock: SystemClock(),
        registry: kTestEventTypeRegistry,
      );

      await locator<CommPipe>().shutdown(grace: const Duration(milliseconds: 50));

      expect(store.closeCallCount, 1, reason: 'shutdown owns closing the store');
    });

    test('resolved CommPipe is functional', () async {
      final store = InMemoryEventStore();
      final inTransport = MockInboundTransport();
      final outTransport = MockOutboundTransport();
      final Clock clock = SystemClock();

      CommPipeDI.register(
        locator,
        store: store,
        inboundTransport: inTransport,
        outboundTransport: outTransport,
        clock: clock,
        registry: kTestEventTypeRegistry,
        config: const CommPipeConfig(batchIntervalMs: 50),
      );

      final pipe = locator<CommPipe>();
      await pipe.start();

      final tickets = await pipe.send(type: TestEventTypes.directMessage, payload: {'text': 'di works'}, recipients: ['r1']);
      final ticket = tickets['r1']!;

      expect(ticket.currentStatus, EventStatus.queued);
      expect(store.outbound.length, 1);

      await pipe.flush();
      expect(outTransport.sentBatches.length, 1);

      pipe.stop();
    });

    test('individual components are the same instances used by CommPipe', () {
      final store = InMemoryEventStore();
      final inTransport = MockInboundTransport();
      final outTransport = MockOutboundTransport();
      final Clock clock = SystemClock();

      CommPipeDI.register(
        locator,
        store: store,
        inboundTransport: inTransport,
        outboundTransport: outTransport,
        clock: clock,
        registry: kTestEventTypeRegistry,
      );

      final pipe = locator<CommPipe>();
      final codecs = locator<CodecRegistry>();

      expect(pipe.codecs, same(codecs));
      expect(pipe.dispatcher, same(locator<Dispatcher>()));
    });

    test('register uses injected clock for Clock singleton', () {
      final store = InMemoryEventStore();
      final inTransport = MockInboundTransport();
      final outTransport = MockOutboundTransport();
      final Clock clock = _FixedClock(DateTime.utc(2024, 1, 1));

      CommPipeDI.register(
        locator,
        store: store,
        inboundTransport: inTransport,
        outboundTransport: outTransport,
        clock: clock,
        registry: kTestEventTypeRegistry,
      );

      expect(locator<Clock>(), same(clock));
    });

    test('messageAck resolves to PassthroughCodec regardless of default codec', () async {
      final store = InMemoryEventStore();
      final inTransport = MockInboundTransport();
      final outTransport = MockOutboundTransport();
      final Clock clock = SystemClock();

      CommPipeDI.register(
        locator,
        store: store,
        inboundTransport: inTransport,
        outboundTransport: outTransport,
        clock: clock,
        registry: kTestEventTypeRegistry,
        config: CommPipeConfig(defaultCodec: _UpperCaseCodec()),
      );

      final codecs = locator<CodecRegistry>();
      final EventCodec resolved = codecs.resolve(EventType.commPipeAck);
      expect(resolved, isA<PassthroughCodec>());

      final String encoded = await resolved.encode(
        const <String, dynamic>{
          'acknowledgedEventUuids': <String>['evt-1', 'evt-2'],
        },
        recipientId: 'r1',
        type: EventType.commPipeAck,
      );
      expect(encoded, '{"acknowledgedEventUuids":["evt-1","evt-2"]}');
    });

    test('CommPipe factory also routes messageAck through PassthroughCodec', () async {
      final CommPipe pipe = CommPipe(
        config: CommPipeConfig(defaultCodec: _UpperCaseCodec()),
        store: InMemoryEventStore(),
        transports: TransportBundle(inbound: MockInboundTransport(), outbound: MockOutboundTransport()),
        registry: kTestEventTypeRegistry,
      );
      addTearDown(pipe.dispose);

      final EventCodec resolved = pipe.codecs.resolve(EventType.commPipeAck);
      expect(resolved, isA<PassthroughCodec>());
    });

    test('register propagates RetryPolicy.maxAttempts to BatchConfig', () async {
      final InMemoryEventStore store = InMemoryEventStore();
      final MockOutboundTransport outTransport = MockOutboundTransport()
        ..resultBuilder = (_) =>
            const BatchResult(serverTimestamp: 0, recipientResults: <RecipientResult>[], success: false, error: 'boom');
      final MockInboundTransport inTransport = MockInboundTransport();

      CommPipeDI.register(
        locator,
        store: store,
        inboundTransport: inTransport,
        outboundTransport: outTransport,
        clock: SystemClock(),
        registry: kTestEventTypeRegistry,
        config: const CommPipeConfig(retryPolicy: RetryPolicy.exponential(maxAttempts: 1)),
      );

      expect(locator<Batcher>().config.maxAttempts, 1);

      final CommPipe pipe = locator<CommPipe>();
      final Map<String, SendTicket> tickets = await pipe.send(
        type: TestEventTypes.directMessage,
        payload: const <String, dynamic>{'text': 'di-wired'},
        recipients: const <String>['r1'],
      );
      await pipe.flush();

      expect(store.outbound, isEmpty, reason: 'maxAttempts=1 must mark failure permanent on first failure');
      expect(tickets['r1']!.currentStatus, EventStatus.failed);
    });
  });
}

class _UpperCaseCodec implements EventCodec {
  @override
  Future<String> encode(Map<String, dynamic> payload, {required String recipientId, required EventType type}) async =>
      payload.toString().toUpperCase();

  @override
  Future<Map<String, dynamic>> decode(
    String encodedPayload, {
    required String senderId,
    required EventType type,
    String? encryptionType,
  }) async => <String, dynamic>{'raw': encodedPayload};
}

final class _FixedClock implements Clock {
  _FixedClock(this._value);

  final DateTime _value;

  @override
  Future<DateTime> now() async => _value;
}
