import 'package:comm_pipe/comm_pipe.dart';
import 'fixtures/test_event_types.dart';
import 'package:test/test.dart';

void main() {
  group('Dispatcher (extended)', () {
    late Dispatcher dispatcher;

    setUp(() => dispatcher = Dispatcher());
    tearDown(() => dispatcher.dispose());

    test('dispatch with no subscribers does not throw', () {
      expect(
        () => dispatcher.dispatch(Envelope(id: 'e1', type: TestEventTypes.directMessage, payload: {}, timestamp: 1000)),
        returnsNormally,
      );
    });

    test('cancelled subscription stops receiving events', () async {
      final received = <Envelope>[];
      final sub = dispatcher.subscribe(EventChannel.message).listen(received.add);

      dispatcher.dispatch(Envelope(id: 'e1', type: TestEventTypes.directMessage, payload: {}, timestamp: 1000));

      await Future<void>.delayed(Duration.zero);
      expect(received.length, 1);

      await sub.cancel();

      dispatcher.dispatch(Envelope(id: 'e2', type: TestEventTypes.directMessage, payload: {}, timestamp: 2000));

      await Future<void>.delayed(Duration.zero);
      expect(received.length, 1);
    });

    test('type filter with empty set receives nothing', () async {
      final received = <Envelope>[];
      dispatcher.subscribe(EventChannel.message, types: {}).listen(received.add);

      dispatcher.dispatch(Envelope(id: 'e1', type: TestEventTypes.directMessage, payload: {}, timestamp: 1000));

      await Future<void>.delayed(Duration.zero);
      expect(received, isEmpty);
    });

    test('subscriber for one channel does not receive other channels', () async {
      final callEvents = <Envelope>[];
      dispatcher.subscribe(EventChannel.other).listen(callEvents.add);

      for (final type in [TestEventTypes.directMessage, TestEventTypes.userOnline, EventType.commPipeAck]) {
        dispatcher.dispatch(Envelope(id: type.wireValue, type: type, payload: {}, timestamp: 1000));
      }

      await Future<void>.delayed(Duration.zero);
      expect(callEvents, isEmpty);
    });

    test('events dispatched to all four channels simultaneously', () async {
      final msg = <Envelope>[];
      final call = <Envelope>[];
      final pres = <Envelope>[];
      final sys = <Envelope>[];

      dispatcher.subscribe(EventChannel.message).listen(msg.add);
      dispatcher.subscribe(EventChannel.call).listen(call.add);
      dispatcher.subscribe(EventChannel.presence).listen(pres.add);
      dispatcher.subscribe(EventChannel.system).listen(sys.add);

      dispatcher.dispatch(Envelope(id: '1', type: TestEventTypes.directMessage, payload: {}, timestamp: 1000));
      dispatcher.dispatch(Envelope(id: '2', type: TestEventTypes.incomingCall, payload: {}, timestamp: 1000));
      dispatcher.dispatch(Envelope(id: '3', type: TestEventTypes.userOnline, payload: {}, timestamp: 1000));
      dispatcher.dispatch(Envelope(id: '4', type: EventType.commPipeAck, payload: {}, timestamp: 1000));

      await Future<void>.delayed(Duration.zero);

      expect(msg.length, 1);
      expect(call.length, 1);
      expect(pres.length, 1);
      expect(sys.length, 1);
    });

    test('dispose closes all subscriber streams', () async {
      final stream1 = dispatcher.subscribe(EventChannel.message);
      final stream2 = dispatcher.subscribe(EventChannel.other);

      dispatcher.dispose();

      await expectLater(stream1, emitsDone);
      await expectLater(stream2, emitsDone);
    });

    test('multiple type filters on same channel are independent', () async {
      final textOnly = <Envelope>[];
      final locationOnly = <Envelope>[];

      dispatcher.subscribe(EventChannel.message, types: {TestEventTypes.directMessage}).listen(textOnly.add);
      dispatcher.subscribe(EventChannel.message, types: {TestEventTypes.locationMessage}).listen(locationOnly.add);

      dispatcher.dispatch(Envelope(id: 'e1', type: TestEventTypes.directMessage, payload: {}, timestamp: 1000));
      dispatcher.dispatch(Envelope(id: 'e2', type: TestEventTypes.locationMessage, payload: {}, timestamp: 2000));

      await Future<void>.delayed(Duration.zero);

      expect(textOnly.length, 1);
      expect(textOnly.first.id, 'e1');
      expect(locationOnly.length, 1);
      expect(locationOnly.first.id, 'e2');
    });
  });

  group('SubscriptionFilter', () {
    test('matches envelope on channel', () {
      const filter = SubscriptionFilter(channel: EventChannel.message);
      final envelope = Envelope(id: 'e1', type: TestEventTypes.directMessage, payload: {}, timestamp: 1000);
      expect(filter.matches(envelope), isTrue);
    });

    test('rejects envelope on wrong channel', () {
      const filter = SubscriptionFilter(channel: EventChannel.other);
      final envelope = Envelope(id: 'e1', type: TestEventTypes.directMessage, payload: {}, timestamp: 1000);
      expect(filter.matches(envelope), isFalse);
    });

    test('matches with type filter', () {
      final filter = SubscriptionFilter(channel: EventChannel.message, types: {TestEventTypes.locationMessage});

      final location = Envelope(id: 'e1', type: TestEventTypes.locationMessage, payload: {}, timestamp: 1000);
      final text = Envelope(id: 'e2', type: TestEventTypes.directMessage, payload: {}, timestamp: 1000);

      expect(filter.matches(location), isTrue);
      expect(filter.matches(text), isFalse);
    });

    test('null types means all types in channel match', () {
      const filter = SubscriptionFilter(channel: EventChannel.system);

      for (final type in TestEventTypes.values.where((t) => t.channel == EventChannel.system)) {
        final envelope = Envelope(id: type.wireValue, type: type, payload: {}, timestamp: 1000);
        expect(filter.matches(envelope), isTrue);
      }
    });
  });
}
