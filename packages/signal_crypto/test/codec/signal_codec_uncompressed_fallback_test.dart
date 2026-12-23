import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/src/codec/payload_decode/uncompressed_json_fallback.dart';
import 'package:test/test.dart';

import 'helpers/codec_test_env.dart';
import 'package:signal_crypto/testing.dart' show ensureSignalRustLoaded;

/// AM-1809 — optional decoding of uncompressed JSON from legacy Android clients.
///
/// An old Android client sends `JSON → SessionCipher.encrypt → base64` with no
/// gzip. These tests encrypt that shape on Alice's side over a real session and
/// decode it on Bob's.
void main() {
  setUpAll(ensureSignalRustLoaded);
  late CodecTestEnv env;

  tearDown(() => env.tearDown());

  /// Encrypts [payload] as old Android does: plain UTF-8 JSON, no gzip.
  Future<String> encodeLikeOldAndroid(Map<String, dynamic> payload) async {
    final SignalEncryptionService alice = SignalEncryptionService(protocolStore: env.aliceStore);
    final Uint8List plain = Uint8List.fromList(utf8.encode(jsonEncode(payload)));
    final Uint8List cipher = await alice.encryptBytes(plain, SignalAddressParser().parse(kBobPeerId));
    return base64Encode(cipher);
  }

  group('flag on', () {
    setUp(() async {
      env = CodecTestEnv();
      await env.setUp(bobAcceptUncompressedPayloads: true);
      // Establish the session with a normal (gzip) message first.
      await env.roundTrip(<String, dynamic>{'msg': 'hello'});
    });

    test('decodes a non-gzip encrypted payload from an old client', () async {
      final Map<String, dynamic> payload = <String, dynamic>{'text': 'from old android', 'ts': 1};
      final String wire = await encodeLikeOldAndroid(payload);

      final Map<String, dynamic> decoded = await env.bobCodec.decode(wire, senderId: kAlicePeerId, eventTypeWireValue: kEncryptedWireValue);
      expect(decoded, equals(payload));
    });

    test('still decodes gzip payloads from new clients', () async {
      final Map<String, dynamic> payload = <String, dynamic>{'text': 'from new client', 'n': 2};
      expect(await env.roundTrip(payload), equals(payload));
    });

    test('decodes a plaintext-policy event sent without gzip', () async {
      final Map<String, dynamic> payload = <String, dynamic>{'ack': true, 'eventId': 'abc'};
      final String wire = base64Encode(utf8.encode(jsonEncode(payload)));

      final Map<String, dynamic> decoded = await env.bobCodec.decode(wire, senderId: kAlicePeerId, eventTypeWireValue: kPlaintextWireValue);
      expect(decoded, equals(payload));
    });

    test('non-JSON plaintext without gzip still fails', () async {
      final String wire = base64Encode(utf8.encode('not json'));
      await expectLater(env.bobCodec.decode(wire, senderId: kAlicePeerId, eventTypeWireValue: kPlaintextWireValue), throwsA(anything));
    });
  });

  group('flag off (default, arx)', () {
    setUp(() async {
      env = CodecTestEnv();
      await env.setUp();
      await env.roundTrip(<String, dynamic>{'msg': 'hello'});
    });

    test('a non-gzip encrypted payload is rejected as before', () async {
      final String wire = await encodeLikeOldAndroid(<String, dynamic>{'text': 'from old android'});
      await expectLater(env.bobCodec.decode(wire, senderId: kAlicePeerId, eventTypeWireValue: kEncryptedWireValue), throwsA(anything));
    });
  });

  group('hasGzipMagic', () {
    test('true for gzip output', () {
      expect(hasGzipMagic(Uint8List.fromList(gzip.encode(utf8.encode('{}')))), isTrue);
    });

    test('false for JSON, empty and one-byte input', () {
      expect(hasGzipMagic(Uint8List.fromList(utf8.encode('{"a":1}'))), isFalse);
      expect(hasGzipMagic(Uint8List(0)), isFalse);
      expect(hasGzipMagic(Uint8List.fromList(<int>[0x1f])), isFalse);
    });
  });
}
