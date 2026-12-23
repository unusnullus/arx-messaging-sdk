import 'dart:convert';
import 'dart:typed_data';

import 'package:fixnum/fixnum.dart';
import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/signal_crypto_lifecycle.dart';
import 'package:signal_crypto/testing.dart';
import 'package:test/test.dart';
import '../support/signal_test_peer.dart';

void main() {
  setUpAll(ensureSignalRustLoaded);
  late PreKeyBundleBuilder bundleBuilder;
  late IdentityKeyPair remoteIdentity;
  late ECKeyPair remoteSignedPreKeyPair;
  late Uint8List remoteSignedPreKeySignature;
  late ECKeyPair remoteOneTimePreKeyPair;
  const int signedPreKeyId = 5;
  const int oneTimePreKeyId = 42;

  setUp(() {
    bundleBuilder = PreKeyBundleBuilder();
    remoteIdentity = generateIdentityKeyPair();
    remoteSignedPreKeyPair = Curve.generateKeyPair();
    remoteSignedPreKeySignature = Curve.calculateSignature(remoteIdentity.getPrivateKey(), remoteSignedPreKeyPair.publicKey.serialize());
    remoteOneTimePreKeyPair = Curve.generateKeyPair();
  });

  group('PreKeyBundleBuilder.buildFromRemoteData', () {
    test('builds bundle with one-time pre-key', () {
      final RemotePreKeyData data = RemotePreKeyData(
        publicIdentityKey: base64Encode(remoteIdentity.getPublicKey().serialize()),
        publicSignedPreKey: base64Encode(remoteSignedPreKeyPair.publicKey.serialize()),
        signedPreKeySignature: base64Encode(remoteSignedPreKeySignature),
        signedPreKeyId: signedPreKeyId,
        publicOneTimePreKey: base64Encode(remoteOneTimePreKeyPair.publicKey.serialize()),
        oneTimePreKeyId: oneTimePreKeyId,
      );

      final PreKeyBundle bundle = bundleBuilder.buildFromRemoteData(peerId: 'peer-1', data: data);

      expect(bundle, isNotNull);
      expect(bundle.getSignedPreKeyId(), equals(signedPreKeyId));
      expect(bundle.getPreKeyId(), equals(oneTimePreKeyId));
      expect(bundle.getIdentityKey().serialize(), equals(remoteIdentity.getPublicKey().serialize()));
      expect(bundle.getSignedPreKey()!.serialize(), equals(remoteSignedPreKeyPair.publicKey.serialize()));
      expect(bundle.getPreKey(), isNotNull);
      expect(bundle.getPreKey()!.serialize(), equals(remoteOneTimePreKeyPair.publicKey.serialize()));
    });

    test('builds bundle without one-time pre-key (server exhausted)', () {
      final RemotePreKeyData data = RemotePreKeyData(
        publicIdentityKey: base64Encode(remoteIdentity.getPublicKey().serialize()),
        publicSignedPreKey: base64Encode(remoteSignedPreKeyPair.publicKey.serialize()),
        signedPreKeySignature: base64Encode(remoteSignedPreKeySignature),
        signedPreKeyId: signedPreKeyId,
      );

      final PreKeyBundle bundle = bundleBuilder.buildFromRemoteData(peerId: 'peer-2', data: data);

      expect(bundle, isNotNull);
      expect(bundle.getSignedPreKeyId(), equals(signedPreKeyId));
      expect(bundle.getPreKeyId(), equals(0));
      expect(bundle.getPreKey(), isNull);
      expect(bundle.getIdentityKey().serialize(), equals(remoteIdentity.getPublicKey().serialize()));
    });

    test('resulting bundle can establish a session', () async {
      final InMemoryProtocolStore localStore = InMemoryProtocolStore(
        identityKeyPair: generateIdentityKeyPair(),
        localAddressId: generateRegistrationId(false),
      );
      final InMemoryProtocolStore remoteStore = InMemoryProtocolStore(
        identityKeyPair: remoteIdentity,
        localAddressId: generateRegistrationId(false),
      );

      await remoteStore.storePreKey(oneTimePreKeyId, PreKeyRecord(oneTimePreKeyId, remoteOneTimePreKeyPair));
      await remoteStore.storeSignedPreKey(
        signedPreKeyId,
        SignedPreKeyRecord(
          signedPreKeyId,
          Int64(DateTime.now().millisecondsSinceEpoch),
          remoteSignedPreKeyPair,
          remoteSignedPreKeySignature,
        ),
      );

      final SignalKyberPreKey kyber = await publishKyberPreKey(remoteStore);
      final RemotePreKeyData data = RemotePreKeyData(
        publicIdentityKey: base64Encode(remoteIdentity.getPublicKey().serialize()),
        publicSignedPreKey: base64Encode(remoteSignedPreKeyPair.publicKey.serialize()),
        signedPreKeySignature: base64Encode(remoteSignedPreKeySignature),
        signedPreKeyId: signedPreKeyId,
        publicOneTimePreKey: base64Encode(remoteOneTimePreKeyPair.publicKey.serialize()),
        oneTimePreKeyId: oneTimePreKeyId,
        kyberPreKeyId: kyber.id,
        publicKyberPreKey: base64Encode(kyber.publicKey),
        kyberPreKeySignature: base64Encode(kyber.signature),
      );

      final PreKeyBundle bundle = bundleBuilder.buildFromRemoteData(peerId: 'remote', data: data);

      const SignalProtocolAddress remoteAddress = SignalProtocolAddress('remote', kSignalDeviceId);
      final SignalSessionService sessionService = SignalSessionService(protocolStore: localStore);
      await sessionService.buildSession(remoteAddress, bundle);

      expect(await sessionService.hasSession(remoteAddress), isTrue);

      final SessionCipher cipher = SessionCipher(localStore, localStore, localStore, localStore, remoteAddress);
      final CiphertextMessage encrypted = await cipher.encrypt(Uint8List.fromList(utf8.encode('hello')));
      expect(encrypted.serialize(), isNotEmpty);

      final SessionCipher remoteCipher = SessionCipher(
        remoteStore,
        remoteStore,
        remoteStore,
        remoteStore,
        const SignalProtocolAddress('local', kSignalDeviceId),
      );
      final Uint8List decrypted = await remoteCipher.decrypt(PreKeySignalMessage(encrypted.serialize()));
      expect(String.fromCharCodes(decrypted), equals('hello'));
    });
  });
}
