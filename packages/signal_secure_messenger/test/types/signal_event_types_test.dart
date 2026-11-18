import 'package:signal_secure_messenger/signal_secure_messenger.dart';
import 'package:test/test.dart';

void main() {
  group('SignalEventTypes', () {
    // Wire-shape pins. These pin the contract the server signs on:
    // adding/removing fields silently changes the inbound dispatch.

    group('lowPrekeysCount', () {
      test('wireValue is exactly "low_prekeys_count"', () {
        expect(SignalEventTypes.lowPrekeysCount.wireValue, equals('low_prekeys_count'));
      });

      test('travels on EventChannel.other', () {
        expect(SignalEventTypes.lowPrekeysCount.channel, equals(EventChannel.other));
      });

      test('source is EventSource.server', () {
        expect(SignalEventTypes.lowPrekeysCount.source, equals(EventSource.server));
      });

      test('ack is EventAck.noAck', () {
        expect(SignalEventTypes.lowPrekeysCount.ack, equals(EventAck.noAck));
      });

      test('encrypt is false (server-pushed plaintext)', () {
        expect(SignalEventTypes.lowPrekeysCount.encrypt, isFalse);
      });

      test('b64encode is false (default; documented as plaintext on the wire)', () {
        expect(SignalEventTypes.lowPrekeysCount.b64encode, isFalse);
      });
    });

    group('regenerateSignalKeys', () {
      // Option T (PRD-SSM-01): pin today's wire shape. If the package
      // ever drops this constant, switch to Option D and remove this
      // group. Until then this test guards the wire format.
      test('wireValue is exactly "regenerate_signal_keys"', () {
        expect(SignalEventTypes.regenerateSignalKeys.wireValue, equals('regenerate_signal_keys'));
      });

      test('travels on EventChannel.other', () {
        expect(SignalEventTypes.regenerateSignalKeys.channel, equals(EventChannel.other));
      });

      test('source is EventSource.server', () {
        expect(SignalEventTypes.regenerateSignalKeys.source, equals(EventSource.server));
      });

      test('ack is EventAck.noAck', () {
        expect(SignalEventTypes.regenerateSignalKeys.ack, equals(EventAck.noAck));
      });

      test('encrypt is false (server-pushed plaintext)', () {
        expect(SignalEventTypes.regenerateSignalKeys.encrypt, isFalse);
      });

      test('b64encode is false (default)', () {
        expect(SignalEventTypes.regenerateSignalKeys.b64encode, isFalse);
      });
    });

    group('values', () {
      test('contains exactly [lowPrekeysCount, regenerateSignalKeys] in that order', () {
        expect(SignalEventTypes.values, equals(<EventType>[SignalEventTypes.lowPrekeysCount, SignalEventTypes.regenerateSignalKeys]));
      });
    });
  });
}
