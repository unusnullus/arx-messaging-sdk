import 'dart:convert';
import 'dart:typed_data';

import '../../protocol/gzip/gzip_platform_web.dart';

/// Never off-thread in a browser: there is no isolate to move to.
bool decodeOffThread(int compressedLength) => false;

/// The inline decode: gunzip → utf8 → JSON, as the native arm does.
Map<String, dynamic> decodeCompressedJson(Uint8List compressed) {
  final Uint8List decompressed = gzipDecodeBytes(compressed);
  final String jsonString = utf8.decode(decompressed);
  return jsonDecode(jsonString) as Map<String, dynamic>;
}

/// Unused while [decodeOffThread] is false; decodes inline if ever called.
Future<Map<String, dynamic>> decodeCompressedJsonOffThread(Uint8List compressed) async => decodeCompressedJson(compressed);
