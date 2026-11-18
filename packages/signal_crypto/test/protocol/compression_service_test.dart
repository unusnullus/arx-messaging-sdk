import 'dart:convert';
import 'dart:typed_data';

import 'package:signal_crypto/signal_crypto.dart';
import 'package:test/test.dart';

void main() {
  late CompressionService service;

  setUp(() {
    service = CompressionService();
  });

  group('CompressionService', () {
    test('compress then decompress round-trip preserves data', () {
      final Uint8List input = Uint8List.fromList(utf8.encode('hello world'));

      final Uint8List compressed = service.compress(input);
      final Uint8List decompressed = service.decompress(compressed);

      expect(decompressed, equals(input));
    });

    test('compressed output is smaller for compressible data', () {
      final String repeating = 'a' * 1000;
      final Uint8List input = Uint8List.fromList(utf8.encode(repeating));

      final Uint8List compressed = service.compress(input);

      expect(compressed.length, lessThan(input.length));
    });

    test('decompress non-gzip data throws', () {
      final Uint8List notGzip = Uint8List.fromList(<int>[0, 1, 2, 3, 4]);

      expect(() => service.decompress(notGzip), throwsA(isA<Exception>()));
    });

    test('empty input round-trip produces empty output', () {
      final Uint8List empty = Uint8List(0);

      final Uint8List compressed = service.compress(empty);
      final Uint8List decompressed = service.decompress(compressed);

      expect(decompressed, equals(empty));
    });
  });
}
