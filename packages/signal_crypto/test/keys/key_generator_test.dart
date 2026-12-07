import 'package:signal_crypto/testing.dart';
import 'package:signal_crypto/signal_crypto.dart';
import 'package:test/test.dart';

void main() {
  setUpAll(ensureSignalRustLoaded);
  late SignalKeyGenerator generator;

  setUp(() {
    generator = SignalKeyGenerator();
  });

  group('SignalKeyGenerator', () {
    test('generateIdentityKeyPair returns valid pair', () async {
      final IdentityKeyPair pair = await generator.generateIdentityKeyPair();
      expect(pair.getPublicKey(), isNotNull);
      expect(pair.getPrivateKey(), isNotNull);
      expect(pair.getPublicKey().serialize().length, greaterThan(0));
    });

    test('two calls produce different key pairs', () async {
      final IdentityKeyPair pair1 = await generator.generateIdentityKeyPair();
      final IdentityKeyPair pair2 = await generator.generateIdentityKeyPair();
      expect(pair1.getPublicKey().serialize(), isNot(equals(pair2.getPublicKey().serialize())));
    });

    test('generateSignedPreKey with identity key pair', () async {
      final IdentityKeyPair identityKeyPair = await generator.generateIdentityKeyPair();
      final SignedPreKeyRecord signedPreKey = await generator.generateSignedPreKey(identityKeyPair, 1);
      expect(signedPreKey.id, equals(1));
      expect(signedPreKey.getKeyPair().publicKey, isNotNull);
      expect(signedPreKey.signature.length, greaterThan(0));
    });

    test('generatePreKeys returns correct count', () async {
      final List<PreKeyRecord> preKeys = await generator.generatePreKeys(0, 10);
      expect(preKeys.length, equals(10));
    });

    test('generatePreKeys with correct starting ID', () async {
      final List<PreKeyRecord> preKeys = await generator.generatePreKeys(5, 3);
      expect(preKeys.length, equals(3));
      expect(preKeys[0].id, equals(5));
      expect(preKeys[1].id, equals(6));
      expect(preKeys[2].id, equals(7));
    });

    test('generateRegistrationKeys bundle contains all components', () async {
      final RegistrationKeys keys = await generator.generateRegistrationKeys();
      expect(keys.identityKeyPair, isNotNull);
      expect(keys.signedPreKeyRecord, isNotNull);
      expect(keys.oneTimePreKeys.length, equals(kSignalInitialPrekeysAmount));
      expect(keys.signedPreKeyId, equals(kSignalSignedPreKeyId));
      expect(keys.publicIdentityKey.length, greaterThan(0));
      expect(keys.publicSignedPreKey.length, greaterThan(0));
      expect(keys.signedPreKeySignature.length, greaterThan(0));
    });
  });
}
