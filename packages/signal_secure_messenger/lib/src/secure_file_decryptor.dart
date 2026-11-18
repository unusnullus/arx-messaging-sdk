import 'dart:io';

import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/signal_crypto_lifecycle.dart';

import 'adapters/file_encryption_service_impl.dart';

/// Session-free symmetric decryptor for file attachments.
///
/// Voice/file attachments are encrypted with a per-file symmetric key
/// (`fileEncryptionKey`, delivered end-to-end inside the message and then
/// persisted on the `FileMetadata` row). Decrypting one needs only that key
/// and the ciphertext — no Signal session, protocol store, or network.
///
/// This lets notification background isolates — which do not have the
/// session-scoped [SecureMessenger] registered — decrypt an attachment they
/// have already downloaded (e.g. for the Android "Transcribe" action) without
/// standing up the full messenger. It exposes no new capability beyond what
/// holding the file key already grants.
class SecureFileDecryptor {
  SecureFileDecryptor({LogFn? onLog})
    : _impl = FileEncryptionServiceImpl(
        fileCrypto: SignalFileCryptoService(
          symmetric: AesGcmEncryptionService(onLog: onLog),
          onLog: onLog,
        ),
        onLog: onLog,
      );

  final FileEncryptionServiceImpl _impl;

  /// Decrypts [encryptedFile] to [outputPath] using the opaque
  /// [fileEncryptionKey] taken from the message's `FileMetadata`. Returns the
  /// decrypted plaintext file.
  Future<File> decryptFile({required File encryptedFile, required String outputPath, required String fileEncryptionKey}) =>
      _impl.decryptFile(encryptedFile: encryptedFile, outputPath: outputPath, fileEncryptionKey: fileEncryptionKey);
}
