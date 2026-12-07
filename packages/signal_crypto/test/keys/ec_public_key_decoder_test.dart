import 'dart:convert';
import 'dart:typed_data';

import 'package:signal_crypto/signal_crypto.dart';
import 'package:test/test.dart';
import 'package:signal_crypto/testing.dart' show ensureSignalRustLoaded;

void main() {
  setUpAll(ensureSignalRustLoaded);
  late EcPublicKeyDecoder decoder;

  setUp(() {
    decoder = const EcPublicKeyDecoder();
  });

  group('EcPublicKeyDecoder', () {
    test('decode valid EC public key from base64', () {
      final ECKeyPair keyPair = Curve.generateKeyPair();
      final String base64Key = base64Encode(keyPair.publicKey.serialize());

      final ECPublicKey decoded = decoder.decodeFromBase64(base64Key);
      expect(decoded.serialize(), equals(keyPair.publicKey.serialize()));
    });

    test('decode invalid bytes throws', () {
      final String invalidBase64 = base64Encode(<int>[0x00, 0x01, 0x02]);

      expect(() => decoder.decodeFromBase64(invalidBase64), throwsA(isA<Object>()));
    });

    // PRD-SC-01 §B6 — round-trip via `decodeFromBytes` so we cover the raw
    // byte entry point (used when the public key is already binary, e.g.
    // when forwarded by the comm_pipe handler).
    test('decodeFromBytes round-trips a freshly generated EC public key', () {
      final ECKeyPair keyPair = Curve.generateKeyPair();
      final Uint8List bytes = keyPair.publicKey.serialize();

      final ECPublicKey decoded = decoder.decodeFromBytes(bytes);

      expect(decoded.serialize(), equals(bytes));
    });

    test('decodeFromBase64 and decodeFromBytes produce equal keys for the same source material', () {
      final ECKeyPair keyPair = Curve.generateKeyPair();
      final Uint8List bytes = keyPair.publicKey.serialize();
      final String b64 = base64Encode(bytes);

      final ECPublicKey fromBytes = decoder.decodeFromBytes(bytes);
      final ECPublicKey fromBase64 = decoder.decodeFromBase64(b64);

      expect(fromBytes.serialize(), equals(fromBase64.serialize()));
    });

    test('decodeFromBytes with a too-short buffer throws', () {
      final Uint8List tooShort = Uint8List.fromList(<int>[0x05, 0x10]);

      expect(() => decoder.decodeFromBytes(tooShort), throwsA(isA<Object>()));
    });
  });
}
