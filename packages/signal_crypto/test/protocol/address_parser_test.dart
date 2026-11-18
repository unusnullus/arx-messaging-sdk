import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart';
import 'package:signal_crypto/signal_crypto.dart';
import 'package:test/test.dart';

void main() {
  late SignalAddressParser parser;

  setUp(() {
    parser = SignalAddressParser();
  });

  group('SignalAddressParser', () {
    test('parse returns address with default device ID', () {
      final SignalProtocolAddress address = parser.parse('abc-123');

      expect(address.getName(), equals('abc-123'));
      expect(address.getDeviceId(), equals(kSignalDeviceId));
    });

    test('parse returns address with custom device ID', () {
      final SignalProtocolAddress address = parser.parse('abc-123', deviceId: 42);

      expect(address.getName(), equals('abc-123'));
      expect(address.getDeviceId(), equals(42));
    });

    test('parse with empty string creates address with empty name', () {
      final SignalProtocolAddress address = parser.parse('');

      expect(address.getName(), equals(''));
      expect(address.getDeviceId(), equals(kSignalDeviceId));
    });
  });
}
