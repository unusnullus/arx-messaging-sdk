// AM-1809 Phase 0 spike 4 — XEdDSA identity signatures.
//
// Group ledger, group roles and Nexo confirmations store identity-key
// signatures long term; the bridge must verify everything the Dart 0.7.4
// client already stored (frozen vectors, test/fixtures/xeddsa_vectors.json)
// and what Rust signs must verify again and match the key's own public part.

import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:arx_signal_rust/arx_signal_rust.dart';
import 'package:test/test.dart';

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

  test('Rust signatures verify, through the key pair and through the raw private key', () async {
    // 16 keys: about half have the Edwards sign bit set, the case a mismatch
    // between signer and verifier would break.
    for (var k = 0; k < 16; k++) {
      final id = generateIdentityKeyPair();
      // IdentityKeyPairStructure: 0x0a 0x21 <33-byte public> 0x12 0x20 <32-byte private>.
      final privateKey = id.keyPair.sublist(id.keyPair.length - 32);
      expect(publicKeyOf(privateKey: privateKey), id.publicKey);
      for (final m in messages) {
        final viaPair = identitySign(identityKeyPair: id.keyPair, message: m);
        expect(identityVerify(publicKey: id.publicKey, message: m, signature: viaPair), isTrue);
        expect(viaPair, hasLength(64));

        final viaRaw = privateKeySign(privateKey: privateKey, message: m);
        expect(identityVerify(publicKey: id.publicKey, message: m, signature: viaRaw), isTrue);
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
  });
}
