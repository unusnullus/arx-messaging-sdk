import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' hide InMemorySignedPreKeyStore, InMemorySignalProtocolStore;
import 'package:signal_crypto/testing.dart';
import 'package:test/test.dart';

SignedPreKeyRecord _generateSignedPreKey(int id) {
  final IdentityKeyPair identityKeyPair = generateIdentityKeyPair();
  return generateSignedPreKey(identityKeyPair, id);
}

void main() {
  late InMemorySignedPreKeyStore store;

  setUp(() {
    store = InMemorySignedPreKeyStore();
  });

  group('InMemorySignedPreKeyStore', () {
    test('stores and loads signed pre-key', () async {
      final SignedPreKeyRecord record = _generateSignedPreKey(1);

      await store.storeSignedPreKey(1, record);
      final SignedPreKeyRecord loaded = await store.loadSignedPreKey(1);

      expect(loaded.serialize(), equals(record.serialize()));
    });

    test('containsSignedPreKey returns true for stored key', () async {
      final SignedPreKeyRecord record = _generateSignedPreKey(1);
      await store.storeSignedPreKey(1, record);

      final bool result = await store.containsSignedPreKey(1);
      expect(result, isTrue);
    });

    test('containsSignedPreKey returns false for missing key', () async {
      final bool result = await store.containsSignedPreKey(9999);
      expect(result, isFalse);
    });

    test('removeSignedPreKey deletes the key', () async {
      final SignedPreKeyRecord record = _generateSignedPreKey(1);
      await store.storeSignedPreKey(1, record);

      await store.removeSignedPreKey(1);
      final bool result = await store.containsSignedPreKey(1);
      expect(result, isFalse);
    });

    test('loadSignedPreKey throws for missing key', () async {
      expect(() => store.loadSignedPreKey(9999), throwsA(isA<InvalidKeyIdException>()));
    });

    test('loadSignedPreKeys returns all stored keys', () async {
      final SignedPreKeyRecord record1 = _generateSignedPreKey(1);
      final SignedPreKeyRecord record2 = _generateSignedPreKey(2);

      await store.storeSignedPreKey(1, record1);
      await store.storeSignedPreKey(2, record2);

      final List<SignedPreKeyRecord> all = await store.loadSignedPreKeys();
      expect(all.length, equals(2));
    });
  });
}
