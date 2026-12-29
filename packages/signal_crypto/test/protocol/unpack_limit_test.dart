import 'dart:convert';
import 'dart:typed_data';

import 'package:signal_crypto/signal_crypto.dart' show CompressionService, UnpackedTooLargeException, kMaxUnpackedBytes;
import 'package:signal_crypto/src/codec/payload_decode/compressed_json_decode_io.dart' as io;
import 'package:signal_crypto/src/codec/payload_decode/compressed_json_decode_web.dart' as web;
import 'package:signal_crypto/src/protocol/gzip/gzip_platform_io.dart' as io_gzip;
import 'package:signal_crypto/src/protocol/gzip/gzip_platform_web.dart' as web_gzip;
import 'package:test/test.dart';

/// AM-5664: a payload is unpacked up to [kMaxUnpackedBytes], on both arms alike.
void main() {
  /// A JSON object of exactly [length] bytes.
  Uint8List json(int length) => utf8.encode('{"text":"${'a' * (length - 11)}"}');

  final Uint8List largest = json(kMaxUnpackedBytes);
  final Uint8List tooLarge = json(kMaxUnpackedBytes + 1);
  final Matcher refuses = throwsA(isA<UnpackedTooLargeException>());

  for (final (String arm, Uint8List Function(Uint8List) pack, Uint8List Function(Uint8List) unpack)
      in <(String, Uint8List Function(Uint8List), Uint8List Function(Uint8List))>[
        ('native', io_gzip.gzipEncodeBytes, io_gzip.gzipDecodeBytes),
        ('web', web_gzip.gzipEncodeBytes, web_gzip.gzipDecodeBytes),
      ]) {
    test('the $arm arm unpacks up to the limit, and nothing over it', () {
      expect(unpack(pack(largest)), largest);
      expect(() => unpack(pack(tooLarge)), refuses);
    });
  }

  test('both JSON decodes hold the limit, also off the calling isolate', () async {
    final Uint8List packed = io_gzip.gzipEncodeBytes(tooLarge);
    expect(() => io.decodeCompressedJson(packed), refuses);
    expect(() => web.decodeCompressedJson(packed), refuses);
    await expectLater(io.decodeCompressedJsonOffThread(packed), refuses);
    expect(io.decodeCompressedJson(io_gzip.gzipEncodeBytes(largest))['text'], hasLength(kMaxUnpackedBytes - 11));
  });

  test('CompressionService holds it too, as the FormatException its callers know', () {
    final CompressionService service = CompressionService();
    expect(() => service.decompress(service.compress(tooLarge)), throwsFormatException);
  });
}
