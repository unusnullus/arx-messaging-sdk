import 'dart:convert';
import 'dart:isolate';
import 'dart:typed_data';

import '../../protocol/gzip/gzip_platform_io.dart';

/// PRD-141 Phase D2 — compressed-payload size (bytes) at/above which the
/// post-decrypt `gunzip → utf8 → jsonDecode` runs on a worker isolate instead
/// of inline. Below it the spawn cost would dominate, so small events (the
/// common case) stay inline. Named constant, not a magic number, so it can be
/// re-tuned from a profile trace.
const int _kOffIsolateDecodeThresholdBytes = 16 * 1024;

/// Pure plaintext decode used by both the inline and off-isolate paths so they
/// produce identical output. Mirrors `CompressionService.decompress` (gzip)
/// followed by utf8 + JSON decode. Kept top-level (capturing only its
/// argument) so it is safe to hand to [Isolate.run].
Map<String, dynamic> _decompressAndDecodeJson(Uint8List compressed) {
  final Uint8List decompressed = gzipDecodeBytes(compressed);
  final String jsonString = utf8.decode(decompressed);
  return jsonDecode(jsonString) as Map<String, dynamic>;
}

/// Whether a compressed payload of [compressedLength] bytes decodes on a
/// worker isolate ([decodeCompressedJsonOffThread]) rather than inline.
bool decodeOffThread(int compressedLength) => compressedLength >= _kOffIsolateDecodeThresholdBytes;

/// The inline decode.
Map<String, dynamic> decodeCompressedJson(Uint8List compressed) => _decompressAndDecodeJson(compressed);

/// The decode on a worker isolate, for payloads [decodeOffThread] accepts.
Future<Map<String, dynamic>> decodeCompressedJsonOffThread(Uint8List compressed) => Isolate.run(() => _decompressAndDecodeJson(compressed));
