import 'dart:io';
import 'dart:math';
import 'dart:typed_data';

import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/signal_crypto_lifecycle.dart';
import 'package:test/test.dart';

void main() {
  late SignalFileCryptoService service;
  late Directory tempDir;

  setUp(() {
    service = SignalFileCryptoService(symmetric: AesGcmEncryptionService());
    tempDir = Directory.systemTemp.createTempSync('file_crypto_facade_test_');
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

  group('SignalFileCryptoService', () {
    test('encryptFile returns EncryptedFileResult with non-empty fields', () async {
      final Uint8List plainBytes = randomBytes(256);
      final File inputFile = await createTempFile('plain.bin', plainBytes);
      final String outputPath = '${tempDir.path}/encrypted.bin';

      final EncryptedFileResult result = await service.encryptFile(inputFile.path, outputPath);

      expect(result.outputPath, isNotEmpty);
      expect(result.key.length, equals(32));
      expect(result.iv.length, equals(12));
      expect(result.authTag, isNotEmpty);
      expect(File(result.outputPath).existsSync(), isTrue);
    });

    test('encrypt produces output different from input', () async {
      final Uint8List plainBytes = randomBytes(256);
      final File inputFile = await createTempFile('plain.bin', plainBytes);
      final String outputPath = '${tempDir.path}/encrypted.bin';

      final EncryptedFileResult result = await service.encryptFile(inputFile.path, outputPath);

      final Uint8List encryptedBytes = await File(result.outputPath).readAsBytes();
      expect(encryptedBytes, isNot(equals(plainBytes)));
    });

    test('round-trip: encrypt then decrypt preserves content', () async {
      final Uint8List plainBytes = randomBytes(512);
      final File inputFile = await createTempFile('plain.bin', plainBytes);
      final String encPath = '${tempDir.path}/encrypted.bin';
      final String decPath = '${tempDir.path}/decrypted.bin';

      final EncryptedFileResult encResult = await service.encryptFile(inputFile.path, encPath);
      final String decResultPath = await service.decryptFile(encResult.outputPath, decPath, encResult);

      final Uint8List decryptedBytes = await File(decResultPath).readAsBytes();
      expect(decryptedBytes, equals(plainBytes));
    });

    test('decrypt with wrong key material fails', () async {
      final Uint8List plainBytes = randomBytes(256);
      final File inputFile = await createTempFile('plain.bin', plainBytes);
      final String encPath = '${tempDir.path}/encrypted.bin';
      final String decPath = '${tempDir.path}/decrypted.bin';

      final EncryptedFileResult encResult = await service.encryptFile(inputFile.path, encPath);

      final EncryptedFileResult wrongKeyMaterial = EncryptedFileResult(
        outputPath: encResult.outputPath,
        key: randomBytes(32),
        iv: encResult.iv,
        authTag: encResult.authTag,
      );

      expect(() => service.decryptFile(encResult.outputPath, decPath, wrongKeyMaterial), throwsA(isA<Object>()));
    });
  });
}
