import 'dart:typed_data';

import 'gzip/gzip_platform.dart';

export 'gzip/unpack_limit.dart';

/// Gzip compression and decompression for Signal message payloads.
///
/// PRD-279F §4.2 — the codec itself is per platform (`gzip/gzip_platform.dart`):
/// `dart:io` natively, pure Dart in a browser, with interoperable output.
class CompressionService {
  /// Compresses bytes using gzip.
  Uint8List compress(Uint8List input) => gzipEncodeBytes(input);

  /// Decompresses gzip bytes, up to [kMaxUnpackedBytes].
  Uint8List decompress(Uint8List input) => gzipDecodeBytes(input);
}
