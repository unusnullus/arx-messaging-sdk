import 'dart:io';

/// Result of encrypting a file for secure transfer.
///
/// [encryptedFile] is the encrypted output to upload.
/// [fileEncryptionKey] is an opaque string the recipient needs to decrypt.
/// The caller does not parse, validate, or inspect the key.
class FileEncryptionResult {
  final File encryptedFile;
  final String fileEncryptionKey;

  const FileEncryptionResult({required this.encryptedFile, required this.fileEncryptionKey});
}
