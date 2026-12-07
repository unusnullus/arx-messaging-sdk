import 'package:signal_crypto/signal_types.dart';
import 'package:signal_crypto/src/persistence/signal_key_database.dart';
import 'package:signal_crypto/src/store_impl/sqlite_pre_key_store.dart';
import 'package:test/test.dart';

import '../test_helpers.dart';
import 'package:signal_crypto/testing.dart' show ensureSignalRustLoaded;

void main() {
  setUpAll(ensureSignalRustLoaded);
  late SignalKeyDatabase db;
  late SqlitePreKeyStore store;

  setUp(() async {
    db = await openTestDatabase();
    store = SqlitePreKeyStore(dao: db.dao);
  });

  tearDown(() async {
    await db.close();
  });

  group('SqlitePreKeyStore', () {
    test('store and load pre key', () async {
      final ECKeyPair keyPair = Curve.generateKeyPair();
      final PreKeyRecord record = PreKeyRecord(1, keyPair);

      await store.storePreKey(1, record);
      final PreKeyRecord loaded = await store.loadPreKey(1);

      expect(loaded.serialize(), equals(record.serialize()));
    });

    test('loadPreKey throws for missing id', () async {
      expect(() => store.loadPreKey(999), throwsA(isA<InvalidKeyIdException>()));
    });

    test('containsPreKey returns correct values', () async {
      expect(await store.containsPreKey(5), isFalse);

      final ECKeyPair keyPair = Curve.generateKeyPair();
      await store.storePreKey(5, PreKeyRecord(5, keyPair));

      expect(await store.containsPreKey(5), isTrue);
    });

    test('removePreKey deletes the record', () async {
      final ECKeyPair keyPair = Curve.generateKeyPair();
      await store.storePreKey(10, PreKeyRecord(10, keyPair));

      await store.removePreKey(10);
      expect(await store.containsPreKey(10), isFalse);
    });

    test('getLastPreKeyId returns null when empty', () async {
      expect(await store.getLastPreKeyId(), isNull);
    });

    test('getLastPreKeyId returns max id', () async {
      final ECKeyPair kp = Curve.generateKeyPair();
      await store.storePreKey(3, PreKeyRecord(3, kp));
      await store.storePreKey(7, PreKeyRecord(7, kp));
      await store.storePreKey(5, PreKeyRecord(5, kp));

      expect(await store.getLastPreKeyId(), equals(7));
    });
  });
}
