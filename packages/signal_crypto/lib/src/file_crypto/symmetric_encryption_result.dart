import 'dart:io';
import 'dart:typed_data';

class SymmetricEncryptionResult {
  final File encryptedFile;
  final Uint8List authTag;

  const SymmetricEncryptionResult({required this.encryptedFile, required this.authTag});
}
