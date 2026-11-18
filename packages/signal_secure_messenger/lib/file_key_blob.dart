/// The file-key codec of `signal_secure_messenger` (PRD-279K X3.1a, AM-3152):
/// the opaque key blob a file attachment's `file_metadata` carries, read and
/// written as `FileEncryptionServiceImpl` reads and writes it.
///
/// Browser-safe: it imports `dart:convert` and `dart:typed_data` alone, where
/// the full `signal_secure_messenger.dart` barrel takes `dart:io` `File`s, so
/// ARX Web's file cipher (PRD-279J M3.1) can import it. The codec stays here,
/// under this package's crypto ownership, rather than in `arx_wire` (C4).
library;

export 'src/file_key_blob.dart' show FileKeyMaterial, decodeFileKeyBlob, encodeFileKeyBlob;
