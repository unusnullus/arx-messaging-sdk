import 'dart:async';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:fake_async/fake_async.dart';
import 'package:test/test.dart';

import 'fixtures/test_event_types.dart';
import 'helpers.dart';

class _SubscriptionTransport extends MockInboundTransport {
  Completer<void> subscribed = Completer<void>();

  @override
  Future<void> waitForConnection({Duration timeout = const Duration(seconds: 10)}) => subscribed.future;
}

void main() {
  test('public connection wait does not finish at socket establishment before subscription', () {
    fakeAsync((FakeAsync async) {
      final _SubscriptionTransport transport = _SubscriptionTransport();
      final CommPipe pipe = CommPipe(
        config: const CommPipeConfig(),
        store: InMemoryEventStore(),
        transports: TransportBundle(inbound: transport, outbound: MockOutboundTransport()),
        registry: kTestEventTypeRegistry,
      );
      try {
        unawaited(pipe.start());
        async.flushMicrotasks();
        transport.emitConnectionEvent(InboundTransportConnectionState.connected);
        async.flushMicrotasks();
        expect(pipe.connectionState, CommPipeConnectionState.connected);
        bool ready = false;
        unawaited(pipe.waitForConnection().then((_) => ready = true));
        async.flushMicrotasks();
        expect(ready, isFalse, reason: 'a socket alone cannot receive the first batch');
        transport.subscribed.complete();
        async.flushMicrotasks();
        expect(ready, isTrue);
      } finally {
        pipe.dispose();
        transport.dispose();
        async.flushMicrotasks();
      }
    });
  });

  void withPipe(void Function(FakeAsync, InboundPipe, _SubscriptionTransport, MockFetchInboundTransport, List<String>) check) {
    fakeAsync((FakeAsync async) {
      final _SubscriptionTransport transport = _SubscriptionTransport();
      final MockFetchInboundTransport fetch = MockFetchInboundTransport();
      final InMemoryEventStore store = InMemoryEventStore();
      final CodecRegistry codecs = CodecRegistry();
      final Dispatcher dispatcher = Dispatcher();
      final List<String> received = <String>[];
      final StreamSubscription<Envelope> subscription = dispatcher
          .subscribe(EventChannel.message)
          .listen((Envelope e) => received.add(e.id));
      final InboundPipe pipe = InboundPipe(
        transport: transport,
        fetchTransport: fetch,
        store: store,
        codecs: codecs,
        dispatcher: dispatcher,
        ackOutbound: OutboundPipe(
          store: store,
          transport: MockOutboundTransport(),
          codecs: codecs,
          statusTracker: StatusTracker(),
          clock: SystemClock(),
          registry: kTestEventTypeRegistry,
        ),
        clock: SystemClock(),
        registry: kTestEventTypeRegistry,
      );
      try {
        unawaited(pipe.start(processInterval: const Duration(hours: 1)));
        async.flushMicrotasks();
        check(async, pipe, transport, fetch, received);
      } finally {
        pipe.dispose();
        transport.dispose();
        unawaited(fetch.dispose());
        unawaited(subscription.cancel());
        async.flushMicrotasks();
      }
    });
  }

  const RawInboundEvent missed = RawInboundEvent(
    id: 'before-subscription',
    name: 'direct_message',
    data: '{}',
    senderAddr: 'peer',
    timestamp: 1,
  );

  test('initial catch-up recovers messages sent between socket connection and subscription', () {
    withPipe((async, pipe, transport, fetch, received) {
      expect(transport.isConnected, isTrue);
      expect(fetch.drainCalls, hasLength(1), reason: 'beside the connection; the channel cannot deliver frames yet');
      fetch.enqueueBatch(<RawInboundEvent>[missed]);
      transport.subscribed.complete();
      async.flushMicrotasks();
      expect(fetch.drainCalls, hasLength(2), reason: 'asked anew after the subscription');
      expect(received, <String>[missed.id]);
    });
  });

  test('failed subscription still attempts HTTP catch-up', () {
    withPipe((async, pipe, transport, fetch, received) {
      fetch.enqueueBatch(<RawInboundEvent>[missed]);
      transport.subscribed.completeError(StateError('authorization failed'));
      async.flushMicrotasks();
      expect(fetch.drainCalls, hasLength(2));
      expect(received, <String>[missed.id]);
    });
  });

  test('unconfirmed subscription has a bounded fallback to HTTP catch-up', () {
    withPipe((async, pipe, transport, fetch, received) {
      expect(fetch.drainCalls, hasLength(1));
      fetch.enqueueBatch(<RawInboundEvent>[missed]);
      async.elapse(const Duration(seconds: 5));
      async.flushMicrotasks();
      unawaited(pipe.processQueue());
      async.flushMicrotasks();
      expect(fetch.drainCalls, hasLength(2));
      expect(received, <String>[missed.id]);
      transport.subscribed.complete();
      async.flushMicrotasks();
      expect(fetch.drainCalls, hasLength(2), reason: 'late confirmation must not repeat the drain');
    });
  });

  test('stopped pipe does not fetch after a late subscription confirmation', () {
    withPipe((async, pipe, transport, fetch, received) {
      pipe.stop();
      async.flushMicrotasks();
      transport.subscribed.complete();
      async.flushMicrotasks();
      expect(fetch.drainCalls, hasLength(1), reason: 'only the one beside the connection');
      expect(received, isEmpty);
    });
  });

  test('restarted pipe rejects confirmation from the previous session', () {
    withPipe((async, pipe, transport, fetch, received) {
      final Completer<void> previous = transport.subscribed;
      pipe.stop();
      async.flushMicrotasks();
      transport.subscribed = Completer<void>();
      unawaited(pipe.start(processInterval: const Duration(hours: 1)));
      async.flushMicrotasks();
      previous.complete();
      async.flushMicrotasks();
      expect(fetch.drainCalls, hasLength(2), reason: 'one beside the connection of each start');
      fetch.enqueueBatch(<RawInboundEvent>[missed]);
      transport.subscribed.complete();
      async.flushMicrotasks();
      expect(fetch.drainCalls, hasLength(3));
      expect(received, <String>[missed.id]);
    });
  });
}
