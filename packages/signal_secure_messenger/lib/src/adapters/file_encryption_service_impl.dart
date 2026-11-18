import 'dart:io';

import 'package:signal_crypto/signal_crypto_lifecycle.dart';

import '../file_key_blob.dart';
import '../types/file_encryption_result.dart';

/// Wraps signal_crypto's [FileCryptoService] for file attachment
/// encryption and decryption.
///
/// The app provides file paths; the service handles all
/// cryptographic operations internally. The file encryption key
/// is serialized as an opaque base64 string.
class FileEncryptionServiceImpl {
  final FileCryptoService _fileCrypto;
  final LogFn? _onLog;

  FileEncryptionServiceImpl({required FileCryptoService fileCrypto, LogFn? onLog}) : _fileCrypto = fileCrypto, _onLog = onLog;

  /// Encrypts [file] for secure transfer.
  Future<FileEncryptionResult> encryptFile({required File file, required String messageId}) async {
    _onLog?.call(LogLevel.info, 'FileEncryptionServiceImpl.encryptFile messageId=$messageId');
    final String outputPath = '${file.parent.path}/encrypted_$messageId';
    final EncryptedFileResult result = await _fileCrypto.encryptFile(file.path, outputPath);
    final String opaqueKey = _serializeKeyMaterial(result);
    return FileEncryptionResult(encryptedFile: File(result.outputPath), fileEncryptionKey: opaqueKey);
  }

  /// Decrypts a file using the opaque key string from the sender.
  Future<File> decryptFile({required File encryptedFile, required String outputPath, required String fileEncryptionKey}) async {
    _onLog?.call(LogLevel.info, 'FileEncryptionServiceImpl.decryptFile out=$outputPath');
    final EncryptedFileResult keyMaterial = _deserializeKeyMaterial(fileEncryptionKey);
    final String path = await _fileCrypto.decryptFile(encryptedFile.path, outputPath, keyMaterial);
    return File(path);
  }

  // The key blob's codec is file_key_blob.dart's (PRD-279K X3.1a, AM-3152),
  // which ARX Web imports too.
  String _serializeKeyMaterial(EncryptedFileResult result) =>
      encodeFileKeyBlob(FileKeyMaterial(key: result.key, iv: result.iv, authTag: result.authTag));

  EncryptedFileResult _deserializeKeyMaterial(String opaqueKey) {
    final FileKeyMaterial material = decodeFileKeyBlob(opaqueKey);
    return EncryptedFileResult(outputPath: '', key: material.key, iv: material.iv, authTag: material.authTag);
  }
}
