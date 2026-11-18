import 'dart:io';
import 'dart:math';
import 'dart:typed_data';

import 'package:signal_crypto/signal_crypto.dart';
import 'package:test/test.dart';

void main() {
  late AesGcmEncryptionService service;
  late Directory tempDir;

  setUp(() {
    service = AesGcmEncryptionService();
    tempDir = Directory.systemTemp.createTempSync('aes_gcm_test_');
  });

  tearDown(() {
    if (tempDir.existsSync()) {
      tempDir.deleteSync(recursive: true);
    }
  });

  Uint8List randomBytes(int length) {
    final Random random = Random.secure();
    return Uint8List.fromList(List<int>.generate(length, (_) => random.nextInt(256)));
  }

  Future<File> createTempFile(String name, Uint8List content) async {
    final File file = File('${tempDir.path}/$name');
    await file.writeAsBytes(content);
    return file;
  }

  test('encrypt produces output different from input', () async {
    final Uint8List plainBytes = randomBytes(256);
    final File inputFile = await createTempFile('plain.bin', plainBytes);
    final String outputPath = '${tempDir.path}/encrypted.bin';
    final Uint8List key = service.generateKey();
    final Uint8List iv = service.generateIV();

    final SymmetricEncryptionResult result = await service.encryptFile(inputFile, outputPath, key, iv);

    final Uint8List encryptedBytes = await result.encryptedFile.readAsBytes();
    expect(encryptedBytes, isNot(equals(plainBytes)));
  });

  test('decrypt returns original content', () async {
    final Uint8List plainBytes = randomBytes(256);
    final File inputFile = await createTempFile('plain.bin', plainBytes);
    final String encPath = '${tempDir.path}/encrypted.bin';
    final String decPath = '${tempDir.path}/decrypted.bin';
    final Uint8List key = service.generateKey();
    final Uint8List iv = service.generateIV();

    final SymmetricEncryptionResult encResult = await service.encryptFile(inputFile, encPath, key, iv);
    final File decFile = await service.decryptFile(encResult.encryptedFile, decPath, key, iv, encResult.authTag);

    final Uint8List decryptedBytes = await decFile.readAsBytes();
    expect(decryptedBytes, equals(plainBytes));
  });

  test('round-trip preserves file content exactly (byte comparison)', () async {
    final Uint8List plainBytes = randomBytes(512);
    final File inputFile = await createTempFile('plain.bin', plainBytes);
    final String encPath = '${tempDir.path}/encrypted.bin';
    final String decPath = '${tempDir.path}/decrypted.bin';
    final Uint8List key = service.generateKey();
    final Uint8List iv = service.generateIV();

    final SymmetricEncryptionResult encResult = await service.encryptFile(inputFile, encPath, key, iv);
    final File decFile = await service.decryptFile(encResult.encryptedFile, decPath, key, iv, encResult.authTag);

    final Uint8List originalBytes = await inputFile.readAsBytes();
    final Uint8List decryptedBytes = await decFile.readAsBytes();
    expect(decryptedBytes.length, equals(originalBytes.length));
    expect(decryptedBytes, equals(originalBytes));
  });

  test('round-trip with small file (1 KB)', () async {
    final Uint8List plainBytes = randomBytes(1024);
    final File inputFile = await createTempFile('small.bin', plainBytes);
    final String encPath = '${tempDir.path}/encrypted.bin';
    final String decPath = '${tempDir.path}/decrypted.bin';
    final Uint8List key = service.generateKey();
    final Uint8List iv = service.generateIV();

    final SymmetricEncryptionResult encResult = await service.encryptFile(inputFile, encPath, key, iv);
    final File decFile = await service.decryptFile(encResult.encryptedFile, decPath, key, iv, encResult.authTag);

    expect(await decFile.readAsBytes(), equals(plainBytes));
  });

  test('round-trip with medium file (100 KB)', () async {
    final Uint8List plainBytes = randomBytes(100 * 1024);
    final File inputFile = await createTempFile('medium.bin', plainBytes);
    final String encPath = '${tempDir.path}/encrypted.bin';
    final String decPath = '${tempDir.path}/decrypted.bin';
    final Uint8List key = service.generateKey();
    final Uint8List iv = service.generateIV();

    final SymmetricEncryptionResult encResult = await service.encryptFile(inputFile, encPath, key, iv);
    final File decFile = await service.decryptFile(encResult.encryptedFile, decPath, key, iv, encResult.authTag);

    expect(await decFile.readAsBytes(), equals(plainBytes));
  });

  test('round-trip with large file (1 MB)', () async {
    final Uint8List plainBytes = randomBytes(1024 * 1024);
    final File inputFile = await createTempFile('large.bin', plainBytes);
    final String encPath = '${tempDir.path}/encrypted.bin';
    final String decPath = '${tempDir.path}/decrypted.bin';
    final Uint8List key = service.generateKey();
    final Uint8List iv = service.generateIV();

    final SymmetricEncryptionResult encResult = await service.encryptFile(inputFile, encPath, key, iv);
    final File decFile = await service.decryptFile(encResult.encryptedFile, decPath, key, iv, encResult.authTag);

    expect(await decFile.readAsBytes(), equals(plainBytes));
  });

  test('decrypt with wrong key throws', () async {
    final Uint8List plainBytes = randomBytes(256);
    final File inputFile = await createTempFile('plain.bin', plainBytes);
    final String encPath = '${tempDir.path}/encrypted.bin';
    final String decPath = '${tempDir.path}/decrypted.bin';
    final Uint8List key = service.generateKey();
    final Uint8List iv = service.generateIV();

    final SymmetricEncryptionResult encResult = await service.encryptFile(inputFile, encPath, key, iv);

    final Uint8List wrongKey = service.generateKey();
    expect(() => service.decryptFile(encResult.encryptedFile, decPath, wrongKey, iv, encResult.authTag), throwsA(isA<Object>()));
  });

  test('decrypt with wrong IV throws', () async {
    final Uint8List plainBytes = randomBytes(256);
    final File inputFile = await createTempFile('plain.bin', plainBytes);
    final String encPath = '${tempDir.path}/encrypted.bin';
    final String decPath = '${tempDir.path}/decrypted.bin';
    final Uint8List key = service.generateKey();
    final Uint8List iv = service.generateIV();

    final SymmetricEncryptionResult encResult = await service.encryptFile(inputFile, encPath, key, iv);

    final Uint8List wrongIv = service.generateIV();
    expect(() => service.decryptFile(encResult.encryptedFile, decPath, key, wrongIv, encResult.authTag), throwsA(isA<Object>()));
  });

  test('encrypt non-existent file throws', () async {
    final File nonExistent = File('${tempDir.path}/does_not_exist.bin');
    final String outputPath = '${tempDir.path}/encrypted.bin';
    final Uint8List key = service.generateKey();
    final Uint8List iv = service.generateIV();

    expect(() => service.encryptFile(nonExistent, outputPath, key, iv), throwsA(isA<Object>()));
  });

  test('decrypt non-existent file throws', () async {
    final File nonExistent = File('${tempDir.path}/does_not_exist.bin');
    final String outputPath = '${tempDir.path}/decrypted.bin';
    final Uint8List key = service.generateKey();
    final Uint8List iv = service.generateIV();
    final Uint8List authTag = randomBytes(16);

    expect(() => service.decryptFile(nonExistent, outputPath, key, iv, authTag), throwsA(isA<Object>()));
  });

  // PRD-SC-01 §C5 — pin two contracts that are easy to break in a refactor:
  //   1. A corrupted auth tag fails decryption (catastrophic on success).
  //   2. generateKey() / generateIV() return cryptographically random
  //      output — two consecutive calls must not return the same bytes.
  //      Collision probability is ~ 2^-256 for a 256-bit key and ~2^-96
  //      for a 96-bit IV; treating equality as a regression flag is safe.
  test('decrypt with a corrupted auth tag throws', () async {
    final Uint8List plainBytes = randomBytes(256);
    final File inputFile = await createTempFile('plain.bin', plainBytes);
    final String encPath = '${tempDir.path}/encrypted.bin';
    final String decPath = '${tempDir.path}/decrypted.bin';
    final Uint8List key = service.generateKey();
    final Uint8List iv = service.generateIV();

    final SymmetricEncryptionResult encResult = await service.encryptFile(inputFile, encPath, key, iv);

    // Flip the first byte of the auth tag — must fail authentication.
    final Uint8List corruptedAuthTag = Uint8List.fromList(encResult.authTag);
    corruptedAuthTag[0] = corruptedAuthTag[0] ^ 0xFF;

    expect(() => service.decryptFile(encResult.encryptedFile, decPath, key, iv, corruptedAuthTag), throwsA(isA<Object>()));
  });

  test('generateKey returns a fresh 256-bit value on each call (no constant key regression)', () {
    final Uint8List a = service.generateKey();
    final Uint8List b = service.generateKey();

    expect(a.length, equals(32));
    expect(b.length, equals(32));
    // Collision probability ~ 2^-256; a hit here is almost certainly a regression.
    expect(a, isNot(equals(b)));
  });

  test('generateIV returns a fresh 96-bit value on each call (no constant IV regression)', () {
    final Uint8List a = service.generateIV();
    final Uint8List b = service.generateIV();

    expect(a.length, equals(12));
    expect(b.length, equals(12));
    // Collision probability ~ 2^-96; a hit here is almost certainly a regression.
    expect(a, isNot(equals(b)));
  });
}
