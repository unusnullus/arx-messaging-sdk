import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart'
    hide
        InMemoryIdentityKeyStore,
        InMemoryPreKeyStore,
        InMemorySessionStore,
        InMemorySignedPreKeyStore,
        InMemorySignalProtocolStore,
        SignalProtocolStore;
import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/testing.dart';
import 'package:test/test.dart';

void main() {
  group('scaffold smoke tests', () {
    test('signal_crypto.dart barrel resolves all store interfaces', () {
      // Verify that the barrel exports compile and the abstract types exist.
      // We do this by checking that the in-memory implementations satisfy the
      // interface contracts (they extend the abstract stores).
      final IdentityKeyPair keyPair = generateIdentityKeyPair();

      final SignalIdentityKeyStore identityStore = InMemoryIdentityKeyStore(identityKeyPair: keyPair, localAddressId: 1);
      final SignalPreKeyStore preKeyStore = InMemoryPreKeyStore();
      final SignalSignedPreKeyStore signedPreKeyStore = InMemorySignedPreKeyStore();
      final SignalSessionStore sessionStore = InMemorySessionStore();
      final SignalProtocolStore protocolStore = InMemoryProtocolStore(identityKeyPair: keyPair, localAddressId: 1);

      expect(identityStore, isA<SignalIdentityKeyStore>());
      expect(preKeyStore, isA<SignalPreKeyStore>());
      expect(signedPreKeyStore, isA<SignalSignedPreKeyStore>());
      expect(sessionStore, isA<SignalSessionStore>());
      expect(protocolStore, isA<SignalProtocolStore>());
    });

    test('testing.dart barrel resolves all in-memory stores', () {
      final IdentityKeyPair keyPair = generateIdentityKeyPair();

      final InMemoryIdentityKeyStore identityStore = InMemoryIdentityKeyStore(identityKeyPair: keyPair, localAddressId: 1);
      final InMemoryPreKeyStore preKeyStore = InMemoryPreKeyStore();
      final InMemorySignedPreKeyStore signedPreKeyStore = InMemorySignedPreKeyStore();
      final InMemorySessionStore sessionStore = InMemorySessionStore();
      final InMemoryProtocolStore protocolStore = InMemoryProtocolStore(identityKeyPair: keyPair, localAddressId: 1);

      expect(identityStore, isNotNull);
      expect(preKeyStore, isNotNull);
      expect(signedPreKeyStore, isNotNull);
      expect(sessionStore, isNotNull);
      expect(protocolStore, isNotNull);
    });

    test('constants are accessible and correct', () {
      expect(kSignalDeviceId, equals(1));
      expect(kSignalSignedPreKeyId, equals(1));
      expect(kSignalInitialPrekeysAmount, equals(100));
    });

    // PRD-SC-01 §B3 — InMemoryProtocolStore.setLocalIdentityKeyPair
    // delegates to the underlying identity store. Pin the delegation so a
    // future composite-store refactor does not silently drop the call.
    test('InMemoryProtocolStore.setLocalIdentityKeyPair updates getIdentityKeyPair', () async {
      final IdentityKeyPair original = generateIdentityKeyPair();
      final InMemoryProtocolStore protocolStore = InMemoryProtocolStore(identityKeyPair: original, localAddressId: 1);

      expect((await protocolStore.getIdentityKeyPair()).serialize(), equals(original.serialize()));

      final IdentityKeyPair replacement = generateIdentityKeyPair();
      await protocolStore.setLocalIdentityKeyPair(replacement);

      final IdentityKeyPair afterReplace = await protocolStore.getIdentityKeyPair();
      expect(afterReplace.serialize(), equals(replacement.serialize()));
    });
  });
}
