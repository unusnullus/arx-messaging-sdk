import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart'
    hide InMemoryIdentityKeyStore, InMemorySignalProtocolStore, SignalProtocolStore;
import 'package:signal_crypto/src/persistence/cypher_key_entity.dart';
import 'package:signal_crypto/src/persistence/signal_key_database.dart';
import 'package:signal_crypto/src/store_impl/sqlite_identity_key_store.dart';
import 'package:sqlite3/common.dart';
import 'package:test/test.dart';

import '../test_helpers.dart';

void main() {
  late SignalKeyDatabase db;
  late SqliteIdentityKeyStore store;
  const int localRegId = 12345;

  setUp(() async {
    db = await openTestDatabase();
    store = SqliteIdentityKeyStore(dao: db.dao, localRegistrationId: localRegId);
  });

  tearDown(() async {
    await db.close();
  });

  group('SqliteIdentityKeyStore', () {
    test('getLocalRegistrationId returns constructor value', () async {
      expect(await store.getLocalRegistrationId(), equals(localRegId));
    });

    test('save and load identity key pair', () async {
      final IdentityKeyPair keyPair = generateIdentityKeyPair();

      await store.saveIdentityKeyPair(keyPair);
      final IdentityKeyPair loaded = await store.getIdentityKeyPair();

      expect(loaded.serialize(), equals(keyPair.serialize()));
    });

    test('getIdentityKeyPair throws when not stored', () async {
      expect(() => store.getIdentityKeyPair(), throwsA(isA<Exception>()));
    });

    test('saveIdentity stores remote key and getIdentity retrieves it', () async {
      const SignalProtocolAddress address = SignalProtocolAddress('alice', 1);
      final IdentityKeyPair remoteKeyPair = generateIdentityKeyPair();
      final IdentityKey remoteKey = remoteKeyPair.getPublicKey();

      final bool updated = await store.saveIdentity(address, remoteKey);
      expect(updated, isTrue);

      final IdentityKey? retrieved = await store.getIdentity(address);
      expect(retrieved, isNotNull);
      expect(retrieved!.serialize(), equals(remoteKey.serialize()));
    });

    test('saveIdentity returns false for same key', () async {
      const SignalProtocolAddress address = SignalProtocolAddress('bob', 1);
      final IdentityKey key = generateIdentityKeyPair().getPublicKey();

      await store.saveIdentity(address, key);
      final bool changed = await store.saveIdentity(address, key);
      expect(changed, isFalse);
    });

    test('isTrustedIdentity returns true for unknown address', () async {
      const SignalProtocolAddress address = SignalProtocolAddress('unknown', 1);
      final IdentityKey key = generateIdentityKeyPair().getPublicKey();

      expect(await store.isTrustedIdentity(address, key, Direction.sending), isTrue);
    });

    test('isTrustedIdentity returns true for matching key', () async {
      const SignalProtocolAddress address = SignalProtocolAddress('carol', 1);
      final IdentityKey key = generateIdentityKeyPair().getPublicKey();

      await store.saveIdentity(address, key);
      expect(await store.isTrustedIdentity(address, key, Direction.receiving), isTrue);
    });

    test('isTrustedIdentity returns false for different key', () async {
      const SignalProtocolAddress address = SignalProtocolAddress('dave', 1);
      final IdentityKey key1 = generateIdentityKeyPair().getPublicKey();
      final IdentityKey key2 = generateIdentityKeyPair().getPublicKey();

      await store.saveIdentity(address, key1);
      expect(await store.isTrustedIdentity(address, key2, Direction.sending), isFalse);
    });

    test('uses address name as TEXT DB id for remote identities', () async {
      const SignalProtocolAddress address = SignalProtocolAddress('test-user', 1);
      final IdentityKey key = generateIdentityKeyPair().getPublicKey();

      await store.saveIdentity(address, key);

      final ResultSet rows = await db.dao.selectByIdAndType('test-user', CypherKeyType.identity);
      expect(rows.length, equals(1));
    });

    test('local identity pair uses fixed __local__ row key regardless of registrationId', () async {
      final IdentityKeyPair keyPair = generateIdentityKeyPair();

      await store.saveIdentityKeyPair(keyPair);

      final ResultSet rows = await db.dao.selectByIdAndType('__local__', CypherKeyType.identity);
      expect(rows.length, equals(1));
    });

    test('two stores with different registrationIds share the same local identity row', () async {
      final IdentityKeyPair keyPair = generateIdentityKeyPair();
      await store.saveIdentityKeyPair(keyPair);

      // Open a second store with a different registrationId using the same DB.
      final SqliteIdentityKeyStore store2 = SqliteIdentityKeyStore(dao: db.dao, localRegistrationId: 99999);
      final IdentityKeyPair loaded = await store2.getIdentityKeyPair();
      expect(loaded.serialize(), equals(keyPair.serialize()));
    });

    test('removeIdentity deletes only the identity row for the given address', () async {
      const SignalProtocolAddress alice = SignalProtocolAddress('alice', 1);
      const SignalProtocolAddress bob = SignalProtocolAddress('bob', 1);
      final IdentityKey aliceKey = generateIdentityKeyPair().getPublicKey();
      final IdentityKey bobKey = generateIdentityKeyPair().getPublicKey();

      await store.saveIdentity(alice, aliceKey);
      await store.saveIdentity(bob, bobKey);

      await store.removeIdentity(alice);

      expect(await store.getIdentity(alice), isNull);
      expect(await store.getIdentity(bob), isNotNull);
      final ResultSet aliceRows = await db.dao.selectByIdAndType('alice', CypherKeyType.identity);
      expect(aliceRows, isEmpty);
    });

    test('removeIdentity restores TOFU behaviour for the address', () async {
      const SignalProtocolAddress address = SignalProtocolAddress('eve', 1);
      final IdentityKey staleKey = generateIdentityKeyPair().getPublicKey();
      final IdentityKey freshKey = generateIdentityKeyPair().getPublicKey();

      await store.saveIdentity(address, staleKey);
      expect(await store.isTrustedIdentity(address, freshKey, Direction.receiving), isFalse);

      await store.removeIdentity(address);

      expect(await store.isTrustedIdentity(address, freshKey, Direction.receiving), isTrue);
    });

    test('removeIdentity is a no-op for unknown address', () async {
      const SignalProtocolAddress address = SignalProtocolAddress('nobody', 1);
      await store.removeIdentity(address);
      expect(await store.getIdentity(address), isNull);
    });

    // PRD-SC-01 §B2 — null-key defensive branches must match the in-memory
    // contract: a null identity is never trusted and is never persisted.
    test('saveIdentity returns false and writes no row when given null', () async {
      const SignalProtocolAddress address = SignalProtocolAddress('victor', 1);

      final bool changed = await store.saveIdentity(address, null);

      expect(changed, isFalse);
      final ResultSet rows = await db.dao.selectByIdAndType('victor', CypherKeyType.identity);
      expect(rows, isEmpty);
    });

    test('isTrustedIdentity returns false when given a null key, even when no stored identity exists (TOFU path is bypassed)', () async {
      const SignalProtocolAddress unknown = SignalProtocolAddress('xeno', 1);

      // Sanity: nothing stored yet.
      expect(await store.getIdentity(unknown), isNull);

      // Null key short-circuits the TOFU path → false.
      expect(await store.isTrustedIdentity(unknown, null, Direction.receiving), isFalse);
      expect(await store.isTrustedIdentity(unknown, null, Direction.sending), isFalse);
    });

    test('isTrustedIdentity returns false when given a null key and a stored identity exists', () async {
      const SignalProtocolAddress address = SignalProtocolAddress('yara', 1);
      await store.saveIdentity(address, generateIdentityKeyPair().getPublicKey());

      expect(await store.isTrustedIdentity(address, null, Direction.receiving), isFalse);
    });
  });
}
