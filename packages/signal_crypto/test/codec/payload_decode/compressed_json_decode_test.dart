import 'dart:convert';
import 'dart:io' show zlib;
import 'dart:typed_data';

import 'package:signal_crypto/src/codec/payload_decode/compressed_json_decode_io.dart' as io;
import 'package:signal_crypto/src/codec/payload_decode/compressed_json_decode_web.dart' as web;
import 'package:signal_crypto/src/protocol/gzip/gzip_platform_io.dart' as io_gzip;
import 'package:signal_crypto/src/protocol/gzip/gzip_platform_web.dart' as web_gzip;
import 'package:test/test.dart';

/// PRD-279F §4.2 — the codec's post-decrypt decode (gunzip → utf8 → JSON) on
/// each arm. Natively the PRD-141 D2 off-isolate path must survive the move
/// unchanged (16 KiB threshold, same result either way); in a browser there is
/// no isolate, so everything decodes inline — and to the same map.
///
/// Proven to fail (docs/conventions/testing.md Core Rule 5): with the io arm's
/// threshold moved to `>` from `>=`, "the io arm moves 16 KiB and over off
/// the calling isolate" fails; with the web arm answering `true`, "the web arm
/// never moves off-thread" fails.
void main() {
  Uint8List payload(int items) => Uint8List.fromList(
    utf8.encode(
      jsonEncode(<String, Object>{
        'type': 'text',
        'items': <Map<String, Object>>[
          for (int i = 0; i < items; i++) <String, Object>{'id': i, 'body': 'héllo $i 🌍'},
        ],
      }),
    ),
  );

  test('the io arm moves 16 KiB and over off the calling isolate, and nothing smaller', () {
    expect(io.decodeOffThread(16 * 1024 - 1), isFalse);
    expect(io.decodeOffThread(16 * 1024), isTrue);
    expect(io.decodeOffThread(0), isFalse);
  });

  test('the web arm never moves off-thread — there is no isolate in a browser', () {
    for (final int length in <int>[0, 16 * 1024, 16 * 1024 * 1024]) {
      expect(web.decodeOffThread(length), isFalse, reason: '$length bytes');
    }
  });

  test('inline and off-isolate decodes agree on the io arm, on a payload that takes the isolate', () async {
    final Uint8List compressed = io_gzip.gzipEncodeBytes(payload(4000));
    expect(io.decodeOffThread(compressed.length), isTrue, reason: 'the fixture must actually cross the threshold');
    expect(await io.decodeCompressedJsonOffThread(compressed), io.decodeCompressedJson(compressed));
  });

  test('both arms decode what either arm compressed to the same map', () {
    final Uint8List plain = payload(50);
    final Map<String, dynamic> expected = jsonDecode(utf8.decode(plain)) as Map<String, dynamic>;
    for (final Uint8List compressed in <Uint8List>[io_gzip.gzipEncodeBytes(plain), web_gzip.gzipEncodeBytes(plain)]) {
      expect(io.decodeCompressedJson(compressed), expected);
      expect(web.decodeCompressedJson(compressed), expected);
    }
  });

  test('the web arm decodes through the web gzip: it rejects a zlib-wrapped payload dart:io accepts', () {
    // Pins which gzip the web decode arm uses. Through the conditional barrel
    // it would get the io arm on the VM, and these tests would never reach the
    // browser inflater.
    final Uint8List zlibWrapped = Uint8List.fromList(zlib.encode(utf8.encode('{"type":"text"}')));
    expect(io.decodeCompressedJson(zlibWrapped), <String, dynamic>{'type': 'text'}, reason: 'dart:io accepts zlib — the premise');
    expect(() => web.decodeCompressedJson(zlibWrapped), throwsA(isA<FormatException>()));
  });

  test('the web arm rejects a payload the io arm rejects', () {
    final Uint8List notGzip = Uint8List.fromList(utf8.encode('{"type":"text"}'));
    expect(() => io.decodeCompressedJson(notGzip), throwsA(isA<FormatException>()));
    expect(() => web.decodeCompressedJson(notGzip), throwsA(isA<FormatException>()));
  });
}
