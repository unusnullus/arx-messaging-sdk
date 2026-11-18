import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart'
    hide
        InMemoryIdentityKeyStore,
        InMemoryPreKeyStore,
        InMemorySessionStore,
        InMemorySignedPreKeyStore,
        InMemorySignalProtocolStore,
        SignalProtocolStore;
import 'package:signal_crypto/signal_crypto_stores.dart';
import 'package:signal_crypto/src/store_testing/in_memory_protocol_store.dart';
import 'package:test/test.dart';

void main() {
  group('BufferingProtocolStore', () {
    late InMemoryProtocolStore underlying;
    late BufferingProtocolStore overlay;

    setUp(() {
      final IdentityKeyPair identityKeyPair = generateIdentityKeyPair();
      underlying = InMemoryProtocolStore(identityKeyPair: identityKeyPair, localAddressId: 1);
      overlay = BufferingProtocolStore(underlying);
    });

    test('buffers session writes without mutating the underlying store', () async {
      final SignalProtocolAddress address = SignalProtocolAddress('peer', 1);
      final SessionRecord session = SessionRecord();

      await overlay.storeSession(address, session);
      expect(await overlay.containsSession(address), isTrue);
      expect(await underlying.containsSession(address), isFalse);
    });

    test('deleteSession in overlay hides sessions from subsequent reads', () async {
      final SignalProtocolAddress address = SignalProtocolAddress('peer', 1);
      final SessionRecord session = SessionRecord();
      await underlying.storeSession(address, session);

      await overlay.deleteSession(address);
      expect(await overlay.containsSession(address), isFalse);
      expect(await underlying.containsSession(address), isTrue);
    });
  });
}
