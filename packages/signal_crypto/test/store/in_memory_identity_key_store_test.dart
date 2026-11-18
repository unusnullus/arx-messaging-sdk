import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' hide InMemoryIdentityKeyStore, InMemorySignalProtocolStore;
import 'package:signal_crypto/testing.dart';
import 'package:test/test.dart';

void main() {
  late InMemoryIdentityKeyStore store;
  late IdentityKeyPair identityKeyPair;
  const int addressId = 42;

  setUp(() {
    identityKeyPair = generateIdentityKeyPair();
    store = InMemoryIdentityKeyStore(identityKeyPair: identityKeyPair, localAddressId: addressId);
  });

  group('InMemoryIdentityKeyStore', () {
    test('returns stored identity key pair', () async {
      final IdentityKeyPair result = await store.getIdentityKeyPair();
      expect(result, equals(identityKeyPair));
    });

    test('returns local registration id', () async {
      final int result = await store.getLocalRegistrationId();
      expect(result, equals(addressId));
    });

    test('saves and retrieves remote identity', () async {
      const SignalProtocolAddress address = SignalProtocolAddress('alice', 1);
      final IdentityKeyPair remoteKeyPair = generateIdentityKeyPair();
      final IdentityKey remoteKey = remoteKeyPair.getPublicKey();

      final bool changed = await store.saveIdentity(address, remoteKey);
      expect(changed, isTrue);

      final IdentityKey? retrieved = await store.getIdentity(address);
      expect(retrieved, equals(remoteKey));
    });

    test('saveIdentity returns false when saving same key twice', () async {
      const SignalProtocolAddress address = SignalProtocolAddress('alice', 1);
      final IdentityKeyPair remoteKeyPair = generateIdentityKeyPair();
      final IdentityKey remoteKey = remoteKeyPair.getPublicKey();

      await store.saveIdentity(address, remoteKey);
      final bool changed = await store.saveIdentity(address, remoteKey);
      expect(changed, isFalse);
    });

    test('isTrustedIdentity returns true for unknown address', () async {
      const SignalProtocolAddress address = SignalProtocolAddress('unknown', 1);
      final IdentityKeyPair remoteKeyPair = generateIdentityKeyPair();
      final IdentityKey remoteKey = remoteKeyPair.getPublicKey();

      final bool trusted = await store.isTrustedIdentity(address, remoteKey, Direction.receiving);
      expect(trusted, isTrue);
    });

    test('isTrustedIdentity returns true for matching key', () async {
      const SignalProtocolAddress address = SignalProtocolAddress('alice', 1);
      final IdentityKeyPair remoteKeyPair = generateIdentityKeyPair();
      final IdentityKey remoteKey = remoteKeyPair.getPublicKey();

      await store.saveIdentity(address, remoteKey);

      final bool trusted = await store.isTrustedIdentity(address, remoteKey, Direction.receiving);
      expect(trusted, isTrue);
    });

    test('isTrustedIdentity returns false for mismatched key', () async {
      const SignalProtocolAddress address = SignalProtocolAddress('alice', 1);
      final IdentityKeyPair keyPair1 = generateIdentityKeyPair();
      final IdentityKeyPair keyPair2 = generateIdentityKeyPair();

      await store.saveIdentity(address, keyPair1.getPublicKey());

      final bool trusted = await store.isTrustedIdentity(address, keyPair2.getPublicKey(), Direction.receiving);
      expect(trusted, isFalse);
    });

    test('getIdentity returns null for unknown address', () async {
      const SignalProtocolAddress address = SignalProtocolAddress('nobody', 1);
      final IdentityKey? result = await store.getIdentity(address);
      expect(result, isNull);
    });

    test('removeIdentity deletes a stored identity so address becomes TOFU again', () async {
      const SignalProtocolAddress address = SignalProtocolAddress('alice', 1);
      final IdentityKey oldKey = generateIdentityKeyPair().getPublicKey();
      final IdentityKey newKey = generateIdentityKeyPair().getPublicKey();

      await store.saveIdentity(address, oldKey);
      expect(await store.isTrustedIdentity(address, newKey, Direction.receiving), isFalse, reason: 'mismatch before remove');

      await store.removeIdentity(address);

      expect(await store.getIdentity(address), isNull);
      expect(await store.isTrustedIdentity(address, newKey, Direction.receiving), isTrue, reason: 'TOFU after remove');
    });

    test('removeIdentity is a no-op for unknown address', () async {
      const SignalProtocolAddress address = SignalProtocolAddress('ghost', 1);
      await store.removeIdentity(address);
      expect(await store.getIdentity(address), isNull);
    });

    // PRD-SC-01 §B1 — pin null-key defensive branches that match the SQLite
    // store contract: a null identity is never trusted and is never saved.
    test('saveIdentity returns false and does not store anything when given null', () async {
      const SignalProtocolAddress address = SignalProtocolAddress('alice', 1);

      final bool changed = await store.saveIdentity(address, null);

      expect(changed, isFalse);
      expect(await store.getIdentity(address), isNull);
    });

    test('isTrustedIdentity returns false when given a null key (regardless of stored state)', () async {
      const SignalProtocolAddress unknown = SignalProtocolAddress('ghost', 1);
      const SignalProtocolAddress known = SignalProtocolAddress('alice', 1);
      await store.saveIdentity(known, generateIdentityKeyPair().getPublicKey());

      expect(await store.isTrustedIdentity(unknown, null, Direction.receiving), isFalse);
      expect(await store.isTrustedIdentity(known, null, Direction.sending), isFalse);
    });

    // PRD-SC-01 §B3 — setLocalIdentityKeyPair must replace what
    // `getIdentityKeyPair` returns. Used by app-level flows that rotate
    // the local identity (e.g. account restore).
    test('setLocalIdentityKeyPair replaces the local identity returned by getIdentityKeyPair', () async {
      final IdentityKeyPair original = await store.getIdentityKeyPair();
      expect(original.serialize(), equals(identityKeyPair.serialize()));

      final IdentityKeyPair replacement = generateIdentityKeyPair();
      store.setLocalIdentityKeyPair(replacement);

      final IdentityKeyPair afterReplace = await store.getIdentityKeyPair();
      expect(afterReplace.serialize(), equals(replacement.serialize()));
      expect(afterReplace.serialize(), isNot(equals(original.serialize())));
    });
  });
}
