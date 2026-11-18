import 'dart:io';
import 'dart:typed_data';

import 'symmetric_encryption_result.dart';

abstract class SymmetricEncryptionService {
  Uint8List generateKey();

  Uint8List generateIV();

  Future<SymmetricEncryptionResult> encryptFile(File input, String outputPath, Uint8List key, Uint8List iv);

  Future<File> decryptFile(File input, String outputPath, Uint8List key, Uint8List iv, Uint8List authTag);
}
