import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart'
    hide InMemorySignedPreKeyStore, InMemorySignalProtocolStore, SignalProtocolStore;
import 'package:signal_crypto/src/persistence/signal_key_database.dart';
import 'package:signal_crypto/src/store_impl/sqlite_signed_pre_key_store.dart';
import 'package:test/test.dart';

import '../test_helpers.dart';

void main() {
  late SignalKeyDatabase db;
  late SqliteSignedPreKeyStore store;
  late IdentityKeyPair identityKeyPair;

  setUp(() async {
    db = await openTestDatabase();
    store = SqliteSignedPreKeyStore(dao: db.dao);
    identityKeyPair = generateIdentityKeyPair();
  });

  tearDown(() async {
    await db.close();
  });

  SignedPreKeyRecord makeSignedPreKey(int id) {
    return generateSignedPreKey(identityKeyPair, id);
  }

  group('SqliteSignedPreKeyStore', () {
    test('store and load signed pre key', () async {
      final SignedPreKeyRecord record = makeSignedPreKey(1);

      await store.storeSignedPreKey(1, record);
      final SignedPreKeyRecord loaded = await store.loadSignedPreKey(1);

      expect(loaded.serialize(), equals(record.serialize()));
    });

    test('loadSignedPreKey throws for missing id', () async {
      expect(() => store.loadSignedPreKey(999), throwsA(isA<InvalidKeyIdException>()));
    });

    test('loadSignedPreKeys returns all stored', () async {
      await store.storeSignedPreKey(1, makeSignedPreKey(1));
      await store.storeSignedPreKey(2, makeSignedPreKey(2));

      final List<SignedPreKeyRecord> all = await store.loadSignedPreKeys();
      expect(all.length, equals(2));
    });

    test('containsSignedPreKey works correctly', () async {
      expect(await store.containsSignedPreKey(10), isFalse);

      await store.storeSignedPreKey(10, makeSignedPreKey(10));
      expect(await store.containsSignedPreKey(10), isTrue);
    });

    test('removeSignedPreKey deletes the record', () async {
      await store.storeSignedPreKey(20, makeSignedPreKey(20));
      await store.removeSignedPreKey(20);

      expect(await store.containsSignedPreKey(20), isFalse);
    });
  });
}
