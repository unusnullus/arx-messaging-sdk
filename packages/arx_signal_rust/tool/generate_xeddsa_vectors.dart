// AM-1809 Phase 0 spike 4 — writes test/fixtures/xeddsa_vectors.json:
// XEdDSA signatures made by libsignal_protocol_dart 0.7.4 (today's client),
// in the three shapes the app signs with:
//   - identity: IdentityKeyPair.getPrivateKey() (Nexo confirmations, group roles)
//   - raw_private: Curve.decodePrivatePoint(32 bytes) (group ledger)
// Rust (cargo test) and the Dart bridge test verify every vector. The fixture
// is committed: regenerate only on purpose, never in CI.
//
//   dart run tool/generate_xeddsa_vectors.dart

import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart';

Uint8List _bytes(int length, int seed) => Uint8List.fromList(List.generate(length, (i) => (i * 31 + seed) & 0xff));

void main() {
  final messages = <String, Uint8List>{
    'empty': Uint8List(0),
    'ascii': Uint8List.fromList(utf8.encode('arx group ledger entry #1')),
    'binary_32': _bytes(32, 7),
    'binary_4096': _bytes(4096, 11),
  };

  final vectors = <Map<String, Object>>[];
  for (var k = 0; k < 4; k++) {
    final identity = generateIdentityKeyPair();
    final private = identity.getPrivateKey();
    final public = identity.getPublicKey().serialize();
    final rawPrivate = private.serialize();
    for (final entry in messages.entries) {
      final shape = k.isEven ? 'identity' : 'raw_private';
      final key = shape == 'identity' ? private : Curve.decodePrivatePoint(rawPrivate);
      final signature = Curve.calculateSignature(key, entry.value);
      // Dart's verifySig clears signature[63]'s top bit in place: verify a
      // copy, or the stored vector loses the Edwards sign bit.
      if (!Curve.verifySignature(identity.getPublicKey().publicKey, entry.value, Uint8List.fromList(signature))) {
        throw StateError('Dart failed to verify its own signature');
      }
      vectors.add({
        'shape': shape,
        'message_name': entry.key,
        'identity_key_pair': base64.encode(identity.serialize()),
        'private_key': base64.encode(rawPrivate),
        'public_key': base64.encode(public),
        'message': base64.encode(entry.value),
        'signature': base64.encode(signature),
      });
    }
  }

  final out = File('test/fixtures/xeddsa_vectors.json');
  out.writeAsStringSync(
    '${const JsonEncoder.withIndent('  ').convert({'source': 'libsignal_protocol_dart 0.7.4 Curve.calculateSignature', 'vectors': vectors})}\n',
  );
  stdout.writeln('wrote ${vectors.length} vectors to ${out.path}');
}
