import 'dart:typed_data';

/// A platform AES-256-GCM file cipher that [AesGcmEncryptionService] may use
/// in place of its Dart code: streaming, in constant memory, off the UI thread.
///
/// It must produce exactly the Dart path's format: the ciphertext file is the
/// raw GCM ciphertext (as long as the plaintext), 32-byte key, 12-byte IV, no
/// associated data, the 16-byte tag returned apart. The host app injects one
/// where the platform has it; signal_crypto never imports app code. Only paths
/// and key material cross, never file bytes.
///
/// What an implementation guarantees:
/// * output appears under `outputPath` only complete: it is written to
///   `<outputPath>.part` beside it and renamed;
/// * [decryptFile] verifies the tag (constant time) before that rename; on a
///   mismatch it removes the `.part` and throws
///   [NativeFileCipherAuthenticationException];
/// * every other failure throws [NativeFileCipherException].
abstract interface class NativeFileCipher {
  /// Names the backend in logs, e.g. `android` or `ios`.
  String get name;

  /// Encrypts [inputPath] to [outputPath]; returns the 16-byte tag.
  Future<Uint8List> encryptFile({required String inputPath, required String outputPath, required Uint8List key, required Uint8List iv});

  /// Decrypts [inputPath] to [outputPath] when [authTag] verifies.
  Future<void> decryptFile({
    required String inputPath,
    required String outputPath,
    required Uint8List key,
    required Uint8List iv,
    required Uint8List authTag,
  });
}

/// The native cipher could not run (no platform handler, I/O, bad input).
/// The data itself was not judged: the Dart path may try instead.
class NativeFileCipherException implements Exception {
  const NativeFileCipherException(this.message);

  final String message;

  @override
  String toString() => '$runtimeType: $message';
}

/// The tag did not verify. Final: the Dart path must not be tried instead.
final class NativeFileCipherAuthenticationException extends NativeFileCipherException {
  const NativeFileCipherAuthenticationException([super.message = 'authentication tag mismatch']);
}
