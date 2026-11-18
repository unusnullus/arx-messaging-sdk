import 'dart:convert';
import 'dart:math';
import 'dart:typed_data';

import 'package:signal_crypto/signal_crypto.dart';
import 'package:test/test.dart';

import 'signal_test_helper.dart';

void main() {
  group('Encrypt/decrypt roundtrip', () {
    /// Helper: encrypts with Alice, decrypts with Bob, returns decrypted string.
    Future<DecryptionResult> aliceToBobRoundtrip(SignalSessionPair pair, Uint8List plaintext) async {
      final SignalEncryptionService encryptor = SignalEncryptionService(protocolStore: pair.aliceStore);
      final SignalDecryptionService decryptor = SignalDecryptionService(protocolStore: pair.bobStore);

      final Uint8List ciphertext = await encryptor.encryptBytes(plaintext, pair.bobAddress);
      return decryptor.decryptBytes(ciphertext, pair.aliceAddress);
    }

    test('round-trip preserves plaintext (text message payload)', () async {
      final SignalSessionPair pair = await createSessionPair();
      final Uint8List plaintext = Uint8List.fromList(utf8.encode('Hello, World! This is a test message.'));

      final DecryptionResult result = await aliceToBobRoundtrip(pair, plaintext);

      expect(result.bytes, equals(plaintext));
      expect(String.fromCharCodes(result.bytes), equals('Hello, World! This is a test message.'));
    });

    test('round-trip with large payload (10 KB)', () async {
      final SignalSessionPair pair = await createSessionPair();
      final Random rng = Random(42);
      final Uint8List largePlaintext = Uint8List(10 * 1024);
      for (int i = 0; i < largePlaintext.length; i++) {
        largePlaintext[i] = rng.nextInt(256);
      }

      final DecryptionResult result = await aliceToBobRoundtrip(pair, largePlaintext);

      expect(result.bytes, equals(largePlaintext));
    });

    test('round-trip with empty payload', () async {
      final SignalSessionPair pair = await createSessionPair();
      final Uint8List empty = Uint8List(0);

      final DecryptionResult result = await aliceToBobRoundtrip(pair, empty);

      expect(result.bytes, equals(empty));
    });

    test('round-trip with binary payload (non-UTF8)', () async {
      final SignalSessionPair pair = await createSessionPair();
      final Uint8List binary = Uint8List.fromList(<int>[0x00, 0xFF, 0x80, 0x7F, 0xFE, 0x01, 0xAB, 0xCD]);

      final DecryptionResult result = await aliceToBobRoundtrip(pair, binary);

      expect(result.bytes, equals(binary));
    });

    test('10 bidirectional messages on the same session', () async {
      final SignalSessionPair pair = await createSessionPair();
      final SignalEncryptionService aliceEncryptor = SignalEncryptionService(protocolStore: pair.aliceStore);
      final SignalDecryptionService aliceDecryptor = SignalDecryptionService(protocolStore: pair.aliceStore);
      final SignalEncryptionService bobEncryptor = SignalEncryptionService(protocolStore: pair.bobStore);
      final SignalDecryptionService bobDecryptor = SignalDecryptionService(protocolStore: pair.bobStore);

      // Message 1: Alice → Bob (PreKeySignalMessage, establishes Bob's session)
      final Uint8List msg1Plain = Uint8List.fromList(utf8.encode('Alice says hello'));
      final Uint8List msg1Cipher = await aliceEncryptor.encryptBytes(msg1Plain, pair.bobAddress);
      final DecryptionResult msg1Result = await bobDecryptor.decryptBytes(msg1Cipher, pair.aliceAddress);
      expect(msg1Result.bytes, equals(msg1Plain));
      expect(msg1Result.sessionRegenerated, isTrue);

      // Message 2: Bob → Alice (establishes full ratchet)
      final Uint8List msg2Plain = Uint8List.fromList(utf8.encode('Bob replies'));
      final Uint8List msg2Cipher = await bobEncryptor.encryptBytes(msg2Plain, pair.aliceAddress);
      final DecryptionResult msg2Result = await aliceDecryptor.decryptBytes(msg2Cipher, pair.bobAddress);
      expect(msg2Result.bytes, equals(msg2Plain));

      // Messages 3–10: alternating Alice ↔ Bob
      for (int i = 3; i <= 10; i++) {
        final bool aliceSends = i.isOdd;
        final String text = '${aliceSends ? "Alice" : "Bob"} message #$i';
        final Uint8List plaintext = Uint8List.fromList(utf8.encode(text));

        final Uint8List ciphertext;
        final DecryptionResult result;
        if (aliceSends) {
          ciphertext = await aliceEncryptor.encryptBytes(plaintext, pair.bobAddress);
          result = await bobDecryptor.decryptBytes(ciphertext, pair.aliceAddress);
        } else {
          ciphertext = await bobEncryptor.encryptBytes(plaintext, pair.aliceAddress);
          result = await aliceDecryptor.decryptBytes(ciphertext, pair.bobAddress);
        }

        expect(String.fromCharCodes(result.bytes), equals(text));
        expect(result.sessionRegenerated, isFalse);
      }
    });
  });
}
