import 'dart:convert';
import 'dart:io';

import 'package:signal_crypto/signal_crypto.dart';
import 'package:test/test.dart';

import 'helpers/codec_test_env.dart';
import 'package:signal_crypto/testing.dart' show ensureSignalRustLoaded;

void main() {
  setUpAll(ensureSignalRustLoaded);
  group('SignalCodec EncryptionPolicy', () {
    test('event types in plaintextEventTypes skip encryption', () async {
      final CodecTestEnv env = CodecTestEnv();
      await env.setUp();
      addTearDown(env.tearDown);

      final Map<String, dynamic> payload = <String, dynamic>{'ack': true};

      final String encoded = await env.aliceCodec.encode(payload, recipientId: kBobPeerId, eventTypeWireValue: kPlaintextWireValue);

      // No Signal session needed to decode — just base64 → gunzip → JSON
      final List<int> raw = base64Decode(encoded);
      final List<int> decompressed = gzip.decode(raw);
      final String json = utf8.decode(decompressed);
      final Map<String, dynamic> decoded = jsonDecode(json) as Map<String, dynamic>;

      expect(decoded, equals(payload));
    });

    test('event types not in set are encrypted', () async {
      final CodecTestEnv env = CodecTestEnv();
      await env.setUp();
      addTearDown(env.tearDown);

      final Map<String, dynamic> payload = <String, dynamic>{'text': 'secret'};

      final String encoded = await env.aliceCodec.encode(payload, recipientId: kBobPeerId, eventTypeWireValue: kEncryptedWireValue);

      // base64 → gunzip should fail (it's encrypted, not plain gzip)
      final List<int> raw = base64Decode(encoded);
      expect(() => gzip.decode(raw), throwsA(anything));
    });

    test('empty policy encrypts everything', () async {
      final CodecTestEnv env = CodecTestEnv();
      await env.setUp(policy: const EncryptionPolicy(plaintextEventTypes: <String>{}));
      addTearDown(env.tearDown);

      final Map<String, dynamic> payload = <String, dynamic>{'ack': true};

      // message_ack would normally be plaintext, but empty policy encrypts all
      final String encoded = await env.aliceCodec.encode(payload, recipientId: kBobPeerId, eventTypeWireValue: kPlaintextWireValue);

      // base64 → gunzip should fail (it's encrypted)
      final List<int> raw = base64Decode(encoded);
      expect(() => gzip.decode(raw), throwsA(anything));
    });
  });
}
