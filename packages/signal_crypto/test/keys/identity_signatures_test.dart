// AM-1809 — identity-key signatures on the Rust engine agree with
// the Dart libsignal client 0.7.4 in both directions, through the facade the app
// uses, and bad input is false rather than a throw.
import 'dart:convert';
import 'dart:typed_data';

import 'package:signal_crypto/testing.dart';
import 'package:signal_crypto/signal_crypto.dart';
import 'package:test/test.dart';

void main() {
  setUpAll(ensureSignalRustLoaded);
  final Uint8List message = Uint8List.fromList(utf8.encode('group log entry 42'));
  late IdentityKeyPair identity;
  late Uint8List publicKey;

  setUpAll(() async {
    identity = await SignalKeyGenerator().generateIdentityKeyPair();
    publicKey = identity.getPublicKey().serialize();
  });

  test('a Rust signature verifies in Rust (async and sync) and in Dart', () async {
    final Uint8List signature = await SignalIdentitySignatures.sign(identityKeyPair: identity.serialize(), message: message);
    expect(signature, hasLength(64));
    expect(await SignalIdentitySignatures.verify(publicKey: publicKey, message: message, signature: signature), isTrue);
    expect(SignalIdentitySignatures.verifySync(publicKey: publicKey, message: message, signature: signature), isTrue);
    expect(Curve.verifySignature(identity.getPublicKey().publicKey, message, Uint8List.fromList(signature)), isTrue);
  });

  test('a raw private key signs to the same identity', () async {
    final Uint8List signature = await SignalIdentitySignatures.signWithPrivateKey(
      privateKey: identity.getPrivateKey().serialize(),
      message: message,
    );
    expect(await SignalIdentitySignatures.verify(publicKey: publicKey, message: message, signature: signature), isTrue);
  });

  test('a Dart 0.7.4 signature verifies in Rust, and the same bytes verify twice', () async {
    final Uint8List signature = Curve.calculateSignature(identity.getPrivateKey(), message);
    final Uint8List before = Uint8List.fromList(signature);
    expect(SignalIdentitySignatures.verifySync(publicKey: publicKey, message: message, signature: signature), isTrue);
    expect(SignalIdentitySignatures.verifySync(publicKey: publicKey, message: message, signature: signature), isTrue);
    expect(await SignalIdentitySignatures.verify(publicKey: publicKey, message: message, signature: signature), isTrue);
    expect(signature, before, reason: 'the caller\'s signature bytes are never changed');
  });

  test('a wrong message, a wrong key and malformed input are false, never a throw', () async {
    final Uint8List signature = await SignalIdentitySignatures.sign(identityKeyPair: identity.serialize(), message: message);
    final Uint8List other = (await SignalKeyGenerator().generateIdentityKeyPair()).getPublicKey().serialize();
    final Uint8List tampered = Uint8List.fromList(message)..[0] ^= 1;
    for (final (Uint8List key, Uint8List msg, Uint8List sig) in <(Uint8List, Uint8List, Uint8List)>[
      (publicKey, tampered, signature),
      (other, message, signature),
      (Uint8List(0), message, signature),
      (Uint8List.fromList(<int>[0x07, ...publicKey.skip(1)]), message, signature),
      (publicKey, message, Uint8List(3)),
      (publicKey, message, Uint8List(0)),
    ]) {
      expect(await SignalIdentitySignatures.verify(publicKey: key, message: msg, signature: sig), isFalse);
      expect(SignalIdentitySignatures.verifySync(publicKey: key, message: msg, signature: sig), isFalse);
    }
  });
}
