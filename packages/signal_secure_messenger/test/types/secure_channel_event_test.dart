import 'package:signal_secure_messenger/signal_secure_messenger.dart';
import 'package:test/test.dart';

void main() {
  group('SecureChannelEvent', () {
    test('SecureChannelRefreshed is a SecureChannelEvent', () {
      const SecureChannelEvent event = SecureChannelRefreshed(peerId: 'peer-1');
      expect(event, isA<SecureChannelEvent>());
      expect(event, isA<SecureChannelRefreshed>());
    });

    test('SecureChannelReset is a SecureChannelEvent', () {
      const SecureChannelEvent event = SecureChannelReset(peerId: 'peer-2');
      expect(event, isA<SecureChannelEvent>());
      expect(event, isA<SecureChannelReset>());
    });

    test('SecureChannelDecryptFailed is a SecureChannelEvent', () {
      const SecureChannelEvent event = SecureChannelDecryptFailed(peerId: 'peer-3');
      expect(event, isA<SecureChannelEvent>());
      expect(event, isA<SecureChannelDecryptFailed>());
    });

    test('peerId is accessible on both subtypes', () {
      const SecureChannelRefreshed refreshed = SecureChannelRefreshed(peerId: 'alice');
      const SecureChannelReset reset = SecureChannelReset(peerId: 'bob');

      expect(refreshed.peerId, 'alice');
      expect(reset.peerId, 'bob');
    });

    test('sealed class enables exhaustive switch', () {
      const SecureChannelEvent event = SecureChannelRefreshed(peerId: 'carol');
      final String label = switch (event) {
        SecureChannelRefreshed() => 'refreshed',
        SecureChannelReset() => 'reset',
        SecureChannelDecryptFailed() => 'decrypt_failed',
        SecureChannelMissingKyberPreKey() => 'missing_kyber',
      };
      expect(label, 'refreshed');
    });
  });
}
