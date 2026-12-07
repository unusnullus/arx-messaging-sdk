import 'dart:convert';

import 'package:signal_crypto/testing.dart';
import 'package:signal_crypto/signal_crypto.dart';
import 'package:test/test.dart';

void main() {
  setUpAll(ensureSignalRustLoaded);
  late PreKeyBundleBuilder bundleBuilder;
  late IdentityKeyPair remoteIdentity;
  late SignedPreKeyRecord remoteSignedPreKey;
  late PreKeyRecord remotePreKey;
  late SessionStartKeys startKeys;

  setUp(() {
    bundleBuilder = PreKeyBundleBuilder();
    remoteIdentity = generateIdentityKeyPair();
    remoteSignedPreKey = generateSignedPreKey(remoteIdentity, 5);
    final List<PreKeyRecord> preKeys = generatePreKeys(10, 1);
    remotePreKey = preKeys[0];

    startKeys = SessionStartKeys(
      signedPreKeyId: remoteSignedPreKey.id,
      oneTimePreKeyId: remotePreKey.id,
      publicIdentityKey: base64Encode(remoteIdentity.getPublicKey().serialize()),
      publicSignedPreKey: base64Encode(remoteSignedPreKey.getKeyPair().publicKey.serialize()),
      signedPreKeySignature: base64Encode(remoteSignedPreKey.signature),
      publicOneTimePreKey: base64Encode(remotePreKey.getKeyPair().publicKey.serialize()),
    );
  });

  group('PreKeyBundleBuilder', () {
    test('builds bundle from valid session start keys', () {
      final PreKeyBundle bundle = bundleBuilder.build(contactRegistrationId: 42, keys: startKeys);
      expect(bundle, isNotNull);
      expect(bundle, isA<PreKeyBundle>());
    });

    test('built bundle has correct registration ID', () {
      final PreKeyBundle bundle = bundleBuilder.build(contactRegistrationId: 42, keys: startKeys);
      expect(bundle.getRegistrationId(), equals(42));
    });

    test('built bundle has correct identity key', () {
      final PreKeyBundle bundle = bundleBuilder.build(contactRegistrationId: 42, keys: startKeys);
      expect(bundle.getIdentityKey().serialize(), equals(remoteIdentity.getPublicKey().serialize()));
    });

    test('built bundle has correct signed pre-key', () {
      final PreKeyBundle bundle = bundleBuilder.build(contactRegistrationId: 42, keys: startKeys);
      expect(bundle.getSignedPreKeyId(), equals(remoteSignedPreKey.id));
      expect(bundle.getSignedPreKey()!.serialize(), equals(remoteSignedPreKey.getKeyPair().publicKey.serialize()));
    });
  });
}
