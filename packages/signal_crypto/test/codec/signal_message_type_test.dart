import 'package:signal_crypto/src/codec/signal_message_type.dart';
import 'package:test/test.dart';

void main() {
  group('SignalMessageType', () {
    test('enum has exactly two values: signal and preKey', () {
      expect(SignalMessageType.values, hasLength(2));
      expect(SignalMessageType.values, contains(SignalMessageType.signal));
      expect(SignalMessageType.values, contains(SignalMessageType.preKey));
    });
  });
}
