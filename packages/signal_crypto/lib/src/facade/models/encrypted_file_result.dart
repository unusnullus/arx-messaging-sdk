import 'dart:typed_data';

/// Result of a symmetric file encryption operation.
///
/// Contains the raw key material (key, IV, authTag) needed for
/// decryption. The adapter layer serializes this into an opaque
/// string for the app.
class EncryptedFileResult {
  final String outputPath;
  final Uint8List key;
  final Uint8List iv;
  final Uint8List authTag;

  const EncryptedFileResult({required this.outputPath, required this.key, required this.iv, required this.authTag});
}
