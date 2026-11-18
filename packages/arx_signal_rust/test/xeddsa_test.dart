// AM-1809 Phase 0 spike 4 — XEdDSA identity signatures, both directions.
//
// Group ledger, group roles and Nexo confirmations store identity-key
// signatures long term; switching those signers to the bridge must not
// invalidate anything already stored, and Rust signatures must verify on Dart
// 0.7.4 clients during the mixed-fleet period.

import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:arx_signal_rust/arx_signal_rust.dart';
import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' as dart;
import 'package:test/test.dart';

/// Dart's verifySig clears signature[63]'s top bit (and the key's) in place,
/// so always hand it copies.
bool dartVerify(Uint8List publicKey, Uint8List message, Uint8List signature) =>
    dart.Curve.verifySignature(dart.Curve.decodePoint(Uint8List.fromList(publicKey), 0), message, Uint8List.fromList(signature));

void main() {
  setUpAll(initArxSignalRust);

  final messages = <Uint8List>[
    Uint8List(0),
    Uint8List.fromList(utf8.encode('nexo confirmation')),
    Uint8List.fromList(List.generate(4096, (i) => i & 0xff)),
  ];

  test('Dart 0.7.4 fixture vectors verify through the bridge', testOn: 'vm', () async {
    final doc = jsonDecode(File('test/fixtures/xeddsa_vectors.json').readAsStringSync()) as Map<String, dynamic>;
    final vectors = (doc['vectors'] as List).cast<Map<String, dynamic>>();
    expect(vectors, hasLength(16));
    for (final v in vectors) {
      Uint8List b(String f) => base64.decode(v[f] as String);
      expect(
        identityVerify(publicKey: b('public_key'), message: b('message'), signature: b('signature')),
        isTrue,
        reason: '${v['shape']} / ${v['message_name']}',
      );
    }
  });

  test('Rust signatures with a Dart identity verify in Dart', () async {
    // 16 keys: about half have the Edwards sign bit set, which is the case a
    // mismatch would break.
    for (var k = 0; k < 16; k++) {
      final identity = dart.generateIdentityKeyPair();
      final public = identity.getPublicKey().serialize();
      for (final m in messages) {
        final viaPair = identitySign(identityKeyPair: identity.serialize(), message: m);
        expect(dartVerify(public, m, viaPair), isTrue);

        final viaRaw = privateKeySign(privateKey: identity.getPrivateKey().serialize(), message: m);
        expect(dartVerify(public, m, viaRaw), isTrue);
      }
    }
  });

  test('Rust identity keys sign for Dart and Dart signs for Rust', () async {
    for (var k = 0; k < 16; k++) {
      final rust = generateIdentityKeyPair();
      final dartPair = dart.IdentityKeyPair.fromSerialized(rust.keyPair);
      expect(dartPair.getPublicKey().serialize(), rust.publicKey);
      for (final m in messages) {
        final rustSig = identitySign(identityKeyPair: rust.keyPair, message: m);
        expect(dartVerify(rust.publicKey, m, rustSig), isTrue);

        final dartSig = dart.Curve.calculateSignature(dartPair.getPrivateKey(), m);
        expect(identityVerify(publicKey: rust.publicKey, message: m, signature: dartSig), isTrue);
      }
    }
  });

  test('wrong message or signature does not verify', () async {
    final rust = generateIdentityKeyPair();
    final m = messages[1];
    final sig = identitySign(identityKeyPair: rust.keyPair, message: m);
    final other = Uint8List.fromList([...m, 0]);
    expect(identityVerify(publicKey: rust.publicKey, message: other, signature: sig), isFalse);
    final bad = Uint8List.fromList(sig)..[10] ^= 1;
    expect(identityVerify(publicKey: rust.publicKey, message: m, signature: bad), isFalse);
    expect(dartVerify(rust.publicKey, other, sig), isFalse);
  });
}
