import 'dart:typed_data';

import 'package:signal_crypto/src/persistence/crc32.dart';
import 'package:test/test.dart';

void main() {
  group('crc32', () {
    test('returns known hash for empty input', () {
      expect(crc32(Uint8List(0)), equals(0));
    });

    test('returns known hash for "hello"', () {
      // CRC32 of "hello" = 0x3610A686 = 907060870
      final int result = crc32String('hello');
      expect(result, equals(0x3610A686));
    });

    test('different strings produce different hashes', () {
      final int a = crc32String('alice');
      final int b = crc32String('bob');
      expect(a, isNot(equals(b)));
    });

    test('same input produces same hash', () {
      final int a = crc32String('test-address');
      final int b = crc32String('test-address');
      expect(a, equals(b));
    });
  });
}
