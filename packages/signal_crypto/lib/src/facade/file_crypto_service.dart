import 'models/encrypted_file_result.dart';

/// Encrypts and decrypts files using symmetric AES-GCM.
///
/// Used only by the FileEncryptionServiceImpl adapter in
/// signal_secure_messenger. The app never sees this type.
abstract class FileCryptoService {
  /// Encrypts a file at [inputPath], writes ciphertext to [outputPath].
  /// Returns the output path, key, and IV needed for decryption.
  Future<EncryptedFileResult> encryptFile(String inputPath, String outputPath);

  /// Decrypts a file at [inputPath] using the provided key material.
  /// Returns the path to the decrypted file.
  Future<String> decryptFile(String inputPath, String outputPath, EncryptedFileResult keyMaterial);
}
