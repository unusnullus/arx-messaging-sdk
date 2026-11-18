import 'package:comm_pipe/comm_pipe.dart';
import 'fixtures/test_event_types.dart';
import 'package:test/test.dart';

void main() {
  group('Dispatcher', () {
    late Dispatcher dispatcher;

    setUp(() => dispatcher = Dispatcher());
    tearDown(() => dispatcher.dispose());

    test('dispatches to matching channel subscribers', () async {
      final received = <Envelope>[];
      dispatcher.subscribe(EventChannel.message).listen(received.add);

      final envelope = Envelope(id: 'e1', type: TestEventTypes.directMessage, payload: {'text': 'hi'}, sender: 's1', timestamp: 1000);

      dispatcher.dispatch(envelope);
      await Future<void>.delayed(Duration.zero);

      expect(received.length, 1);
      expect(received.first.id, 'e1');
    });

    // AM-2066 — `dispatch` returned `void`, so a frame handed to a channel with
    // no live subscription was indistinguishable from a delivered one. The
    // count is what lets InboundPipe warn on a dropped event instead of losing
    // it silently.
    test('returns the number of subscribers the envelope was delivered to', () async {
      dispatcher.subscribe(EventChannel.message).listen((_) {});
      dispatcher.subscribe(EventChannel.message).listen((_) {});
      dispatcher.subscribe(EventChannel.call).listen((_) {});

      final int delivered = dispatcher.dispatch(Envelope(id: 'e1', type: TestEventTypes.directMessage, payload: {}, timestamp: 1000));

      expect(delivered, 2, reason: 'both message-channel subscribers, and neither the call one');
    });

    test('returns 0 when no subscription matches — the dropped-frame signal', () async {
      dispatcher.subscribe(EventChannel.call).listen((_) {});

      final int delivered = dispatcher.dispatch(Envelope(id: 'e1', type: TestEventTypes.directMessage, payload: {}, timestamp: 1000));

      expect(delivered, 0);
    });

    test('returns 0 after the only matching subscription is cancelled', () async {
      final sub = dispatcher.subscribe(EventChannel.message).listen((_) {});
      expect(dispatcher.dispatch(Envelope(id: 'e1', type: TestEventTypes.directMessage, payload: {}, timestamp: 1000)), 1);

      await sub.cancel();

      expect(
        dispatcher.dispatch(Envelope(id: 'e2', type: TestEventTypes.directMessage, payload: {}, timestamp: 2000)),
        0,
        reason: 'a handler that went away must not look like a delivered frame',
      );
    });

    test('does not dispatch to non-matching channel', () async {
      final received = <Envelope>[];
      dispatcher.subscribe(EventChannel.call).listen(received.add);

      dispatcher.dispatch(Envelope(id: 'e1', type: TestEventTypes.directMessage, payload: {}, timestamp: 1000));

      await Future<void>.delayed(Duration.zero);
      expect(received, isEmpty);
    });

    test('type filter narrows subscription', () async {
      final received = <Envelope>[];
      dispatcher.subscribe(EventChannel.message, types: {TestEventTypes.locationMessage}).listen(received.add);

      dispatcher.dispatch(Envelope(id: 'e1', type: TestEventTypes.directMessage, payload: {}, timestamp: 1000));
      dispatcher.dispatch(Envelope(id: 'e2', type: TestEventTypes.locationMessage, payload: {}, timestamp: 2000));

      await Future<void>.delayed(Duration.zero);
      expect(received.length, 1);
      expect(received.first.id, 'e2');
    });

    test('multiple subscribers receive the same event', () async {
      final sub1 = <Envelope>[];
      final sub2 = <Envelope>[];
      dispatcher.subscribe(EventChannel.message).listen(sub1.add);
      dispatcher.subscribe(EventChannel.message).listen(sub2.add);

      dispatcher.dispatch(Envelope(id: 'e1', type: TestEventTypes.directMessage, payload: {}, timestamp: 1000));

      await Future<void>.delayed(Duration.zero);
      expect(sub1.length, 1);
      expect(sub2.length, 1);
    });
  });
}
