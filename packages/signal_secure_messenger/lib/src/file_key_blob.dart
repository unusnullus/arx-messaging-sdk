import 'dart:convert';
import 'dart:typed_data';

/// The key material of one encrypted file attachment: the AES-256-GCM key,
/// its IV and its authentication tag, which the sender keeps out of the
/// ciphertext and sends beside it as the opaque key blob of
/// [encodeFileKeyBlob] (PRD-279K X3.1a, AM-3152).
///
/// It carries secret bytes, so it has no `toString` of its own and is never
/// logged.
final class FileKeyMaterial {
  /// The AES key: 32 bytes for every blob native writes.
  final Uint8List key;

  /// The GCM IV: 12 bytes for every blob native writes.
  final Uint8List iv;

  /// The GCM authentication tag: 16 bytes for every blob native writes.
  final Uint8List authTag;

  const FileKeyMaterial({required this.key, required this.iv, required this.authTag});
}

/// Encodes [material] as the opaque key blob a file attachment's
/// `file_metadata` carries: `base64(utf8(json{k, i, a}))`, each value the
/// base64 of its bytes, in that order.
///
/// This is `FileEncryptionServiceImpl`'s serialization, which calls it; it
/// imports neither `dart:io` nor `signal_crypto`, so a browser build can read
/// and write the blobs native does (PRD-279J M3.1).
String encodeFileKeyBlob(FileKeyMaterial material) {
  final Map<String, String> map = <String, String>{
    'k': base64Encode(material.key),
    'i': base64Encode(material.iv),
    'a': base64Encode(material.authTag),
  };
  return base64Encode(utf8.encode(jsonEncode(map)));
}

/// Decodes an opaque key blob as `FileEncryptionServiceImpl` does, which
/// calls it:
/// - the blob's own base64 is decoded first, and a malformed one throws its
///   [FormatException];
/// - the JSON form of [encodeFileKeyBlob] is read first;
/// - when anything in that read fails (bytes that are not UTF-8 or not JSON,
///   JSON that is not an object, a value missing, not a string or not
///   base64), the bytes are read in the legacy form the pre-PRD-50G
///   `SymmetricEncryptionService` path wrote, `32-byte key ‖ 12-byte IV ‖
///   tag`, when they are at least 44 long (the tag is the rest, however long,
///   empty at 44);
/// - else the JSON read's error is rethrown.
///
/// It checks no length of the JSON form's values: the cipher does.
FileKeyMaterial decodeFileKeyBlob(String blob) {
  final List<int> rawBytes = base64Decode(blob);

  // New format: base64( utf8( JSON { k, i, a } ) ).
  try {
    final Map<String, dynamic> map = jsonDecode(utf8.decode(rawBytes)) as Map<String, dynamic>;
    return FileKeyMaterial(
      key: base64Decode(map['k'] as String),
      iv: base64Decode(map['i'] as String),
      authTag: base64Decode(map['a'] as String),
    );
  } catch (_) {
    // Legacy format: raw concatenation — 32 bytes key | 12 bytes IV | N bytes authTag.
    // Produced by the old SymmetricEncryptionService path before PRD-50G.
    if (rawBytes.length >= 44) {
      return FileKeyMaterial(
        key: Uint8List.fromList(rawBytes.sublist(0, 32)),
        iv: Uint8List.fromList(rawBytes.sublist(32, 44)),
        authTag: Uint8List.fromList(rawBytes.sublist(44)),
      );
    }
    rethrow;
  }
}
