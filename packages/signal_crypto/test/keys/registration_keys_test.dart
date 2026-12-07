import 'package:signal_crypto/testing.dart';
import 'package:signal_crypto/signal_crypto.dart';
import 'package:test/test.dart';

void main() {
  setUpAll(ensureSignalRustLoaded);
  late RegistrationKeys keys;
  late IdentityKeyPair identityKeyPair;
  late SignedPreKeyRecord signedPreKeyRecord;
  late List<PreKeyRecord> preKeys;

  setUp(() {
    identityKeyPair = generateIdentityKeyPair();
    signedPreKeyRecord = generateSignedPreKey(identityKeyPair, 1);
    preKeys = generatePreKeys(0, 5);
    keys = RegistrationKeys(identityKeyPair: identityKeyPair, signedPreKeyRecord: signedPreKeyRecord, oneTimePreKeys: preKeys);
  });

  group('RegistrationKeys', () {
    test('all fields accessible', () {
      expect(keys.identityKeyPair, equals(identityKeyPair));
      expect(keys.signedPreKeyRecord, equals(signedPreKeyRecord));
      expect(keys.oneTimePreKeys, equals(preKeys));
      expect(keys.signedPreKeyId, equals(1));
    });

    test('derived getters return correct data', () {
      expect(keys.publicIdentityKey, equals(identityKeyPair.getPublicKey().serialize()));
      expect(keys.publicSignedPreKey, equals(signedPreKeyRecord.getKeyPair().publicKey.serialize()));
      expect(keys.signedPreKeySignature, equals(signedPreKeyRecord.signature));
      expect(keys.signedPreKeySignature.length, greaterThan(0));
    });
  });
}
