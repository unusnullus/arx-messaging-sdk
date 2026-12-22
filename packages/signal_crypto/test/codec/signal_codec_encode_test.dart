import 'dart:convert';
import 'dart:io';

import 'package:signal_crypto/signal_crypto.dart' show LogLevel;
import 'package:signal_crypto/testing.dart' show ensureSignalRustLoaded;
import 'package:test/test.dart';

import 'helpers/codec_test_env.dart';

void main() {
  setUpAll(ensureSignalRustLoaded);
  late CodecTestEnv env;
  final List<String> logs = <String>[];

  setUp(() async {
    env = CodecTestEnv();
    logs.clear();
    await env.setUp(onLog: (LogLevel level, String message) => logs.add(message));
  });

  tearDown(() => env.tearDown());

  group('SignalCodec.encode', () {
    test('encrypted round trip preserves data without logging either peer or the message', () async {
      final Map<String, dynamic> payload = <String, dynamic>{'text': 'private-text'};
      final String encoded = await env.aliceCodec.encode(payload, recipientId: kBobPeerId, eventTypeWireValue: kEncryptedWireValue);
      final Map<String, dynamic> decoded = await env.bobCodec.decode(
        encoded,
        senderId: kAlicePeerId,
        eventTypeWireValue: kEncryptedWireValue,
      );
      expect(decoded, payload);
      final String diagnostics = logs.join();
      expect(diagnostics, contains('encode: done'));
      expect(diagnostics, contains('decode: done'));
      for (final String value in <String>[kAlicePeerId, kBobPeerId, 'private-text', encoded]) {
        expect(diagnostics, isNot(contains(value)));
      }
    });

    test('encrypted event type produces base64 ciphertext', () async {
      final Map<String, dynamic> payload = <String, dynamic>{'text': 'hello'};

      final String encoded = await env.aliceCodec.encode(payload, recipientId: kBobPeerId, eventTypeWireValue: kEncryptedWireValue);

      // Valid base64
      expect(() => base64Decode(encoded), returnsNormally);

      // base64 → decompress should NOT yield the original JSON (it's encrypted)
      final List<int> raw = base64Decode(encoded);
      expect(() {
        final List<int> decompressed = gzip.decode(raw);
        final String json = utf8.decode(decompressed);
        jsonDecode(json);
      }, throwsA(anything));
    });

    test('plaintext event type produces base64 compressed (no encryption)', () async {
      final Map<String, dynamic> payload = <String, dynamic>{'ack': true};

      final String encoded = await env.aliceCodec.encode(payload, recipientId: kBobPeerId, eventTypeWireValue: kPlaintextWireValue);

      // Valid base64
      final List<int> raw = base64Decode(encoded);
      // Gunzipping should produce the original JSON (no encryption)
      final List<int> decompressed = gzip.decode(raw);
      final String json = utf8.decode(decompressed);
      final Map<String, dynamic> decoded = jsonDecode(json) as Map<String, dynamic>;

      expect(decoded, equals(payload));
    });

    test('auto-establishes session if missing (calls PreKeyProvider)', () async {
      expect(env.aliceProvider.fetchCount, equals(0));

      final String encoded = await env.aliceCodec.encode(
        <String, dynamic>{'msg': 'first'},
        recipientId: kBobPeerId,
        eventTypeWireValue: kEncryptedWireValue,
      );

      expect(env.aliceProvider.fetchCount, equals(1));
      expect(() => base64Decode(encoded), returnsNormally);
    });

    test('existing session does not call PreKeyProvider', () async {
      await env.aliceCodec.encode(<String, dynamic>{'msg': '1'}, recipientId: kBobPeerId, eventTypeWireValue: kEncryptedWireValue);
      expect(env.aliceProvider.fetchCount, equals(1));

      await env.aliceCodec.encode(<String, dynamic>{'msg': '2'}, recipientId: kBobPeerId, eventTypeWireValue: kEncryptedWireValue);
      expect(env.aliceProvider.fetchCount, equals(1));
    });
  });
}
