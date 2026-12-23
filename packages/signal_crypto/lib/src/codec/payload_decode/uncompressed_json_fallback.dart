import 'dart:convert';
import 'dart:typed_data';

/// AM-1809 — optional decoding of uncompressed JSON from legacy Android clients.
///
/// Legacy Android clients encrypted plain JSON without first applying gzip.
/// Enable `SignalCodec(acceptUncompressedPayloads: true)` only while clients
/// can still receive these payloads, including messages queued for delivery.

/// `true` when [bytes] starts with the gzip magic number `0x1f 0x8b`.
bool hasGzipMagic(Uint8List bytes) => bytes.length >= 2 && bytes[0] == 0x1f && bytes[1] == 0x8b;

/// Decodes [bytes] as plain UTF-8 JSON with an object at the top level.
Map<String, dynamic> decodeUncompressedJson(Uint8List bytes) => jsonDecode(utf8.decode(bytes)) as Map<String, dynamic>;
