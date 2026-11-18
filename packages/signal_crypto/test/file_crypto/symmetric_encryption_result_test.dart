import 'dart:io';
import 'dart:typed_data';

import 'package:signal_crypto/signal_crypto.dart';
import 'package:test/test.dart';

void main() {
  test('SymmetricEncryptionResult contains encryptedFile and authTag', () {
    final File file = File('/tmp/test_encrypted.bin');
    final Uint8List authTag = Uint8List.fromList(List<int>.filled(16, 0xAB));

    final SymmetricEncryptionResult result = SymmetricEncryptionResult(encryptedFile: file, authTag: authTag);

    expect(result.encryptedFile.path, equals('/tmp/test_encrypted.bin'));
    expect(result.authTag, equals(authTag));
    expect(result.authTag.length, equals(16));
  });

  test('generateKey returns 32 bytes (AES-256)', () {
    final AesGcmEncryptionService service = AesGcmEncryptionService();

    final Uint8List key = service.generateKey();

    expect(key.length, equals(32));
  });

  test('generateIV returns 12 bytes (GCM standard nonce)', () {
    final AesGcmEncryptionService service = AesGcmEncryptionService();

    final Uint8List iv = service.generateIV();

    expect(iv.length, equals(12));
  });
}
