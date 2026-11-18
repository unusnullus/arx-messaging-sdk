import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' hide InMemoryPreKeyStore, InMemorySignalProtocolStore;
import 'package:signal_crypto/testing.dart';
import 'package:test/test.dart';

void main() {
  late InMemoryPreKeyStore store;

  setUp(() {
    store = InMemoryPreKeyStore();
  });

  group('InMemoryPreKeyStore', () {
    test('stores and loads pre-key', () async {
      final List<PreKeyRecord> preKeys = generatePreKeys(0, 1);
      final PreKeyRecord preKey = preKeys.first;

      await store.storePreKey(preKey.id, preKey);
      final PreKeyRecord loaded = await store.loadPreKey(preKey.id);

      expect(loaded.serialize(), equals(preKey.serialize()));
    });

    test('containsPreKey returns true for stored key', () async {
      final List<PreKeyRecord> preKeys = generatePreKeys(0, 1);
      final PreKeyRecord preKey = preKeys.first;

      await store.storePreKey(preKey.id, preKey);
      final bool result = await store.containsPreKey(preKey.id);
      expect(result, isTrue);
    });

    test('containsPreKey returns false for missing key', () async {
      final bool result = await store.containsPreKey(9999);
      expect(result, isFalse);
    });

    test('removePreKey deletes the key', () async {
      final List<PreKeyRecord> preKeys = generatePreKeys(0, 1);
      final PreKeyRecord preKey = preKeys.first;

      await store.storePreKey(preKey.id, preKey);
      await store.removePreKey(preKey.id);

      final bool result = await store.containsPreKey(preKey.id);
      expect(result, isFalse);
    });

    test('loadPreKey throws for missing key', () async {
      expect(() => store.loadPreKey(9999), throwsA(isA<InvalidKeyIdException>()));
    });

    // PRD-SC-01 §B4 — `getLastPreKeyId` tracks the maximum stored id and
    // must recompute when the current max is removed. This is the
    // failure-mode that triggers fresh pre-key generation in the
    // registration / refill flows.
    group('getLastPreKeyId', () {
      test('returns null on an empty store', () async {
        expect(await store.getLastPreKeyId(), isNull);
      });

      test('returns the max id, regardless of insertion order', () async {
        final List<PreKeyRecord> preKeys = generatePreKeys(0, 3);
        await store.storePreKey(preKeys[1].id, preKeys[1]);
        await store.storePreKey(preKeys[0].id, preKeys[0]);
        await store.storePreKey(preKeys[2].id, preKeys[2]);

        expect(await store.getLastPreKeyId(), equals(preKeys[2].id));
      });

      test('recomputes max after removing the current max', () async {
        final List<PreKeyRecord> preKeys = generatePreKeys(0, 3);
        for (final PreKeyRecord pk in preKeys) {
          await store.storePreKey(pk.id, pk);
        }
        expect(await store.getLastPreKeyId(), equals(preKeys[2].id));

        await store.removePreKey(preKeys[2].id);

        expect(await store.getLastPreKeyId(), equals(preKeys[1].id));
      });

      test('falls back to null after removing every key', () async {
        final List<PreKeyRecord> preKeys = generatePreKeys(0, 2);
        for (final PreKeyRecord pk in preKeys) {
          await store.storePreKey(pk.id, pk);
        }
        await store.removePreKey(preKeys[0].id);
        await store.removePreKey(preKeys[1].id);

        expect(await store.getLastPreKeyId(), isNull);
      });

      test('removing a non-max id leaves the max unchanged', () async {
        final List<PreKeyRecord> preKeys = generatePreKeys(0, 3);
        for (final PreKeyRecord pk in preKeys) {
          await store.storePreKey(pk.id, pk);
        }

        await store.removePreKey(preKeys[1].id);

        expect(await store.getLastPreKeyId(), equals(preKeys[2].id));
      });
    });
  });
}
