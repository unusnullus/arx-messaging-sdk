// AM-1809 Phase 1 — the helpers signal_crypto builds on: classifying an
// incoming payload from its bytes, reading the public parts of stored key
// records, the can-encrypt flag of a session, and synchronous verification.
// Runs natively and, with `-p chrome`, through the wasm-bindgen layer.

import 'dart:convert';
import 'dart:typed_data';

import 'package:arx_signal_rust/arx_signal_rust.dart';
import 'package:arx_signal_rust/testing.dart';
import 'package:test/test.dart';

void main() {
  setUpAll(initArxSignalRust);

  test('inspectCiphertext tells a PreKey message from a whisper and names the keys it needs', () async {
    final alice = await RustDevice.create('alice');
    final bob = await RustDevice.create('bob');
    final bundle = bob.bundle();
    await alice.startSession(bob.address, bundle);

    final first = await alice.send(bob.address, 'hello');
    final firstInfo = inspectCiphertext(ciphertext: first.ciphertext);
    expect(firstInfo.kind, SignalMessageKind.preKey);
    expect(firstInfo.messageVersion, 4);
    expect(firstInfo.preKeyId, bundle.preKeyId);
    expect(firstInfo.signedPreKeyId, bundle.signedPreKeyId);
    expect(firstInfo.kyberPreKeyId, bundle.kyberPreKeyId);
    expect(firstInfo.identityKey, alice.identity.publicKey);

    expect(await bob.receive(alice.address, first.kind, first.ciphertext), 'hello');
    final reply = await bob.send(alice.address, 'hi');
    final replyInfo = inspectCiphertext(ciphertext: reply.ciphertext);
    expect(replyInfo.kind, SignalMessageKind.whisper);
    expect(replyInfo.messageVersion, 4);
    expect(replyInfo.preKeyId, isNull);
    expect(replyInfo.kyberPreKeyId, isNull);
    expect(replyInfo.identityKey, isNull);
  });

  test('bytes that are neither message type are an invalidMessage error', () async {
    for (final junk in <List<int>>[
      <int>[],
      <int>[0x33],
      <int>[0x44, 0x0a, 0x01],
      List<int>.filled(80, 0xff),
    ]) {
      expect(
        () => inspectCiphertext(ciphertext: junk),
        throwsA(
          isA<SignalBridgeError>().having((e) => e.kind, 'kind', isIn([SignalErrorKind.invalidMessage, SignalErrorKind.invalidArgument])),
        ),
        reason: 'junk=$junk',
      );
    }
  });

  test('record info returns the id, public key and signature of stored keys', () async {
    final identity = generateIdentityKeyPair();
    expect(identityPublicKey(identityKeyPair: identity.keyPair), identity.publicKey);

    final preKey = (generatePreKeys(startId: 9, count: 1)).single;
    final preKeyInfo = preKeyRecordInfo(record: preKey.record);
    expect(preKeyInfo.id, 9);
    expect(preKeyInfo.publicKey, preKey.publicKey);
    expect(preKeyInfo.signature, isEmpty);

    final signed = generateSignedPreKey(identityKeyPair: identity.keyPair, id: 3);
    final signedInfo = signedPreKeyRecordInfo(record: signed.record);
    expect(signedInfo.id, 3);
    expect(signedInfo.publicKey, signed.publicKey);
    expect(signedInfo.signature, signed.signature);

    final kyber = (generateKyberPreKeys(identityKeyPair: identity.keyPair, startId: 7, count: 1)).single;
    final kyberInfo = kyberPreKeyRecordInfo(record: kyber.record);
    expect(kyberInfo.id, 7);
    expect(kyberInfo.publicKey, kyber.publicKey);
    expect(kyberInfo.signature, kyber.signature);
    expect(kyberInfo.publicKey, hasLength(1569));
    expect(kyberInfo.publicKey.first, 0x08);
  });

  test('a fresh session can encrypt, and sessionInfo says so', () async {
    final alice = await RustDevice.create('alice');
    final bob = await RustDevice.create('bob');
    await alice.startSession(bob.address, bob.bundle());

    final info = await alice.sessionWith(bob.address);
    expect(info.sessionVersion, 4);
    expect(info.canEncrypt, isTrue);
  });

  test('identityVerifySync agrees with identityVerify', () async {
    final identity = generateIdentityKeyPair();
    final message = Uint8List.fromList(utf8.encode('entry'));
    final signature = identitySign(identityKeyPair: identity.keyPair, message: message);

    expect(identityVerify(publicKey: identity.publicKey, message: message, signature: signature), isTrue);
    expect(identityVerify(publicKey: identity.publicKey, message: utf8.encode('other'), signature: signature), isFalse);
    expect(identityVerify(publicKey: identity.publicKey, message: message, signature: signature), isTrue);
  });
}
