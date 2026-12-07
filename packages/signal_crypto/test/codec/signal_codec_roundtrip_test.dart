import 'dart:convert';
import 'dart:typed_data';

import 'package:test/test.dart';

import 'helpers/codec_test_env.dart';
import 'package:signal_crypto/testing.dart' show ensureSignalRustLoaded;

/// Builds a deterministic, high-entropy string that gzip cannot meaningfully
/// shrink, so the encoded payload's compressed size clears the PRD-141 Phase D2
/// off-isolate decode threshold (16 KB) and the decode path takes the
/// `Isolate.run` branch.
String _incompressibleBlob(int byteCount) {
  final Uint8List bytes = Uint8List(byteCount);
  int state = 0x9E3779B1;
  for (int i = 0; i < byteCount; i++) {
    state = (state * 1664525 + 1013904223) & 0xFFFFFFFF;
    bytes[i] = (state >> 16) & 0xFF;
  }
  return base64Encode(bytes);
}

void main() {
  setUpAll(ensureSignalRustLoaded);
  late CodecTestEnv env;

  setUp(() async {
    env = CodecTestEnv();
    await env.setUp();
  });

  tearDown(() => env.tearDown());

  group('SignalCodec round-trip', () {
    test('encrypted event type preserves payload exactly', () async {
      final Map<String, dynamic> payload = <String, dynamic>{
        'text': 'hello world',
        'count': 42,
        'nested': <String, dynamic>{
          'key': 'value',
          'list': <int>[1, 2, 3],
        },
      };

      final Map<String, dynamic> decoded = await env.roundTrip(payload);
      expect(decoded, equals(payload));
    });

    test('plaintext event type preserves payload exactly', () async {
      final Map<String, dynamic> payload = <String, dynamic>{'ack': true, 'eventId': 'evt-999'};

      final Map<String, dynamic> decoded = await env.roundTrip(payload, eventType: kPlaintextWireValue);
      expect(decoded, equals(payload));
    });

    test('large payload (10 KB JSON)', () async {
      final Map<String, dynamic> payload = <String, dynamic>{'data': List<String>.generate(500, (int i) => 'item_$i' * 3)};

      final Map<String, dynamic> decoded = await env.roundTrip(payload);
      expect(decoded, equals(payload));
    });

    test('large incompressible payload takes the off-isolate decode path and round-trips identically', () async {
      // ~48 KB of high-entropy data → gzip output stays well above the 16 KB
      // off-isolate decode threshold, so decode runs on an Isolate.run worker.
      final Map<String, dynamic> payload = <String, dynamic>{
        'blob': _incompressibleBlob(48 * 1024),
        'meta': <String, dynamic>{'kind': 'attachment', 'n': 7},
      };

      final Map<String, dynamic> decoded = await env.roundTrip(payload);
      expect(decoded, equals(payload));
    });

    test('empty payload ({})', () async {
      final Map<String, dynamic> decoded = await env.roundTrip(<String, dynamic>{});
      expect(decoded, equals(<String, dynamic>{}));
    });

    test('payload with unicode and special characters', () async {
      final Map<String, dynamic> payload = <String, dynamic>{
        'emoji': '\u{1F600}\u{1F4A9}\u{1F389}',
        'cjk': '\u4F60\u597D\u4E16\u754C',
        'arabic': '\u0645\u0631\u062D\u0628\u0627',
        'newlines': 'line1\nline2\ttab',
        'escapes': r'back\slash "quotes"',
      };

      final Map<String, dynamic> decoded = await env.roundTrip(payload);
      expect(decoded, equals(payload));
    });
  });
}
