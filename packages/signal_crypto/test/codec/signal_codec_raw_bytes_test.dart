import 'dart:math';
import 'dart:typed_data';

import 'package:test/test.dart';

import 'helpers/codec_test_env.dart';
import 'package:signal_crypto/testing.dart' show ensureSignalRustLoaded;

/// PRD-SC-01 §A2 — coverage for `SignalCodec.encryptRawBytes` /
/// `decryptRawBytes`, the entry points used in production by
/// `signal_secure_messenger`'s `crypto_payload_adapter`. Unlike `encode` /
/// `decode` these perform ONLY Signal Protocol encrypt/decrypt — no JSON,
/// no compression, no base64. We pin the round-trip and the
/// session-auto-establishment behaviour.
void main() {
  setUpAll(ensureSignalRustLoaded);
  late CodecTestEnv env;

  setUp(() async {
    env = CodecTestEnv();
    await env.setUp();
  });

  tearDown(() => env.tearDown());

  group('SignalCodec raw bytes', () {
    test('encryptRawBytes auto-establishes session and round-trips a Uint8List', () async {
      final Uint8List plaintext = _randomBytes(256);

      // Sanity: no session before the first encrypt and provider not consulted.
      expect(env.aliceProvider.fetchCount, equals(0));

      final Uint8List ciphertext = await env.aliceCodec.encryptRawBytes(plaintext, recipientId: kBobPeerId);

      // Pre-key bundle must have been fetched exactly once to bootstrap the session.
      expect(env.aliceProvider.fetchCount, equals(1));
      expect(ciphertext, isNotEmpty);
      expect(ciphertext, isNot(equals(plaintext)));

      // Bob decrypts → exact plaintext bytes.
      final Uint8List decrypted = await env.bobCodec.decryptRawBytes(ciphertext, senderId: kAlicePeerId);
      expect(decrypted, equals(plaintext));
    });

    test('subsequent encryptRawBytes calls reuse the established session (no extra fetch)', () async {
      await env.aliceCodec.encryptRawBytes(_randomBytes(64), recipientId: kBobPeerId);
      expect(env.aliceProvider.fetchCount, equals(1));

      await env.aliceCodec.encryptRawBytes(_randomBytes(64), recipientId: kBobPeerId);
      await env.aliceCodec.encryptRawBytes(_randomBytes(64), recipientId: kBobPeerId);
      expect(env.aliceProvider.fetchCount, equals(1), reason: 'session was already established; provider must not be re-queried');
    });

    test('decryptRawBytes without a session propagates a libsignal exception', () async {
      // Use an arbitrary buffer the size of a CiphertextMessage; libsignal will
      // fail to parse / decrypt it. We assert *that* it throws — not the exact
      // exception subtype, which lives in the Dart libsignal client internals.
      final Uint8List garbage = _randomBytes(128);

      await expectLater(env.bobCodec.decryptRawBytes(garbage, senderId: kAlicePeerId), throwsA(anything));
    });
  });
}

Uint8List _randomBytes(int length) {
  final Random random = Random(0xC0DEC);
  return Uint8List.fromList(List<int>.generate(length, (_) => random.nextInt(256)));
}
