import 'dart:convert';
import 'dart:math';
import 'dart:typed_data';

import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' hide InMemorySenderKeyStore;
import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/testing.dart';
import 'package:test/test.dart';

void main() {
  const SenderKeyName aliceName = SenderKeyName('group-1', SignalProtocolAddress('alice', 1));

  late InMemorySenderKeyStore aliceStore;
  late InMemorySenderKeyStore bobStore;
  late GroupEncryptionService aliceEncryptor;
  late GroupDecryptionService bobDecryptor;
  late SkdmService aliceSkdm;
  late SkdmService bobSkdm;

  setUp(() {
    aliceStore = InMemorySenderKeyStore();
    bobStore = InMemorySenderKeyStore();
    aliceEncryptor = GroupEncryptionService(senderKeyStore: aliceStore);
    bobDecryptor = GroupDecryptionService(senderKeyStore: bobStore);
    aliceSkdm = SkdmService(senderKeyStore: aliceStore);
    bobSkdm = SkdmService(senderKeyStore: bobStore);
  });

  /// One-time SKDM handshake: shares Alice's sender key with Bob.
  Future<void> distribute() async {
    final Uint8List skdm = await aliceSkdm.createDistributionMessage(aliceName);
    await bobSkdm.processDistributionMessage(aliceName, skdm);
  }

  group('Group encrypt/decrypt roundtrip', () {
    test('round-trip preserves plaintext', () async {
      await distribute();
      final Uint8List plaintext = Uint8List.fromList(utf8.encode('hello group'));

      final Uint8List ciphertext = await aliceEncryptor.encryptBytes(plaintext, aliceName);
      final Uint8List decrypted = await bobDecryptor.decryptBytes(ciphertext, aliceName);

      expect(decrypted, equals(plaintext));
      expect(ciphertext, isNot(equals(plaintext)));
    });

    test('round-trip with large payload (64 KB)', () async {
      await distribute();
      final Random rng = Random(7);
      final Uint8List large = Uint8List(64 * 1024);
      for (int i = 0; i < large.length; i++) {
        large[i] = rng.nextInt(256);
      }

      final Uint8List ciphertext = await aliceEncryptor.encryptBytes(large, aliceName);
      expect(await bobDecryptor.decryptBytes(ciphertext, aliceName), equals(large));
    });

    test('round-trip with empty payload', () async {
      await distribute();
      final Uint8List empty = Uint8List(0);

      final Uint8List ciphertext = await aliceEncryptor.encryptBytes(empty, aliceName);
      expect(await bobDecryptor.decryptBytes(ciphertext, aliceName), equals(empty));
    });

    test('round-trip with binary (non-UTF8) payload', () async {
      await distribute();
      final Uint8List binary = Uint8List.fromList(<int>[0x00, 0xFF, 0x80, 0x7F, 0xFE, 0x01]);

      final Uint8List ciphertext = await aliceEncryptor.encryptBytes(binary, aliceName);
      expect(await bobDecryptor.decryptBytes(ciphertext, aliceName), equals(binary));
    });

    test('multiple messages all decrypt; the chain key ratchets forward', () async {
      await distribute();
      final List<Uint8List> ciphertexts = <Uint8List>[];
      for (int i = 0; i < 5; i++) {
        ciphertexts.add(await aliceEncryptor.encryptBytes(Uint8List.fromList(utf8.encode('msg $i')), aliceName));
      }
      for (int i = 0; i < 5; i++) {
        expect(String.fromCharCodes(await bobDecryptor.decryptBytes(ciphertexts[i], aliceName)), equals('msg $i'));
      }
      // Consecutive ciphertexts differ — the sender chain advanced each send.
      expect(ciphertexts[0], isNot(equals(ciphertexts[1])));
    });
  });

  group('Group failure modes', () {
    test('encrypt without an own sender key throws NoSessionException', () async {
      // No createDistributionMessage call → Alice has no key state yet.
      expect(() => aliceEncryptor.encryptBytes(Uint8List.fromList(<int>[1, 2, 3]), aliceName), throwsA(isA<NoSessionException>()));
    });

    test('decrypt before processing the SKDM throws NoSessionException', () async {
      // Alice has a key and encrypts, but Bob never processed her SKDM.
      await aliceSkdm.createDistributionMessage(aliceName);
      final Uint8List ciphertext = await aliceEncryptor.encryptBytes(Uint8List.fromList(utf8.encode('hi')), aliceName);

      expect(() => bobDecryptor.decryptBytes(ciphertext, aliceName), throwsA(isA<NoSessionException>()));
    });

    test('replaying a message throws DuplicateMessageException', () async {
      await distribute();
      final Uint8List ciphertext = await aliceEncryptor.encryptBytes(Uint8List.fromList(utf8.encode('once')), aliceName);

      await bobDecryptor.decryptBytes(ciphertext, aliceName);
      expect(() => bobDecryptor.decryptBytes(ciphertext, aliceName), throwsA(isA<DuplicateMessageException>()));
    });
  });
}
