import 'dart:typed_data';

import 'package:fixnum/fixnum.dart';
import 'package:protobuf/protobuf.dart' show InvalidProtocolBufferException;
import 'package:signal_crypto/signal_crypto_messaging.dart'
    show RustSignalEngine;
import 'package:signal_crypto/signal_types.dart';
import 'package:test/test.dart';

/// AM-1809 — byte compatibility of the repo's own Signal value types.
///
/// Existing devices hold SQLite rows written by the Dart libsignal client 0.7.4
/// and by Rust libsignal. These vectors were produced by 0.7.4 before it was
/// removed; the types must parse every one and write the identical bytes back.
Uint8List hex(String s) => Uint8List.fromList(<int>[
  for (int i = 0; i < s.length; i += 2)
    int.parse(s.substring(i, i + 2), radix: 16),
]);

Uint8List seq(int start, int n) =>
    Uint8List.fromList(<int>[for (int i = 0; i < n; i++) (start + i) & 0xff]);

// Private keys are seq(1, 32), seq(101, 32), seq(201, 32), clamped.
final Uint8List aPriv = hex(
  '0002030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f60',
);
final Uint8List aPub = hex(
  '0507a37cbc142093c8b755dc1b10e86cb426374ad16aa853ed0bdfc0b2b86d1c7c',
);
final Uint8List bPriv = hex(
  '60666768696a6b6c6d6e6f707172737475767778797a7b7c7d7e7f8081828344',
);
final Uint8List bPub = hex(
  '055714769d116bf76436ae74bc793d2c30ad1903c59ac5273805c7e2698b410c36',
);
final Uint8List cPriv = hex(
  'c8cacbcccdcecfd0d1d2d3d4d5d6d7d8d9dadbdcdddedfe0e1e2e3e4e5e6e768',
);
final Uint8List cPub = hex(
  '054c29f4996985e80d247e80b70303824592ff9fbad74904ea7c3d2bda24e51c12',
);

ECKeyPair pair(Uint8List pub, Uint8List priv) =>
    ECKeyPair(Curve.decodePoint(pub, 0), Curve.decodePrivatePoint(priv));

const String identityKeyPairHex =
    '0a210507a37cbc142093c8b755dc1b10e86cb426374ad16aa853ed0bdfc0b2b86d1c7c12200002030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f60';
const String preKeyHex =
    '08d2091221055714769d116bf76436ae74bc793d2c30ad1903c59ac5273805c7e2698b410c361a2060666768696a6b6c6d6e6f707172737475767778797a7b7c7d7e7f8081828344';
const String preKeyZeroHex =
    '08001221055714769d116bf76436ae74bc793d2c30ad1903c59ac5273805c7e2698b410c361a2060666768696a6b6c6d6e6f707172737475767778797a7b7c7d7e7f8081828344';
const String preKeyMaxHex =
    '08ffffff071221055714769d116bf76436ae74bc793d2c30ad1903c59ac5273805c7e2698b410c361a2060666768696a6b6c6d6e6f707172737475767778797a7b7c7d7e7f8081828344';
const String signedPreKeyTail =
    '1221054c29f4996985e80d247e80b70303824592ff9fbad74904ea7c3d2bda24e51c121a20c8cacbcccdcecfd0d1d2d3d4d5d6d7d8d9dadbdcdddedfe0e1e2e3e4e5e6e76822400708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f40414243444546';
const String signedPreKeyHex = '0805${signedPreKeyTail}297b68e5cf8b010000';
const String signedPreKeyMaxIdHex =
    '08ffffffff0f${signedPreKeyTail}290100000000000000';
const String signedPreKeyZeroHex = '0800${signedPreKeyTail}290000000000000000';
const String signedPreKeyNegativeHex =
    '0809${signedPreKeyTail}29fbffffffffffffff';
const String xeddsaSignatureHex =
    'c3009666b22d2f0024d8f5511ba2c57c61f1968af32d9e66d5c403ce11c105e13f5f811d9aa80f08a1b1017e2d1f5d5cea3ccf10994f613f1ac9bfadb3669b8c';

void main() {
  setUpAll(RustSignalEngine.ensureInitialized);

  group('EC keys', () {
    test('a public key is 33 bytes: the 0x05 type byte then the key', () {
      final ECPublicKey key = Curve.decodePoint(aPub, 0);
      expect(key.serialize(), aPub);
      expect(key.getType(), 0x05);
      expect((key as DjbECPublicKey).publicKey, aPub.sublist(1));
    });

    test(
      'decodePoint reads at an offset and rejects short, empty and unknown-type input',
      () {
        expect(
          Curve.decodePoint(
            Uint8List.fromList(<int>[9, 9, ...aPub]),
            2,
          ).serialize(),
          aPub,
        );
        expect(
          () => Curve.decodePoint(Uint8List(0), 0),
          throwsA(
            isA<InvalidKeyException>().having(
              (InvalidKeyException e) => e.detailMessage,
              'msg',
              'No key type identifier',
            ),
          ),
        );
        expect(
          () => Curve.decodePoint(aPub.sublist(0, 20), 0),
          throwsA(
            isA<InvalidKeyException>().having(
              (InvalidKeyException e) => e.detailMessage,
              'msg',
              'Bad key length: 20',
            ),
          ),
        );
        expect(
          () => Curve.decodePoint(
            Uint8List.fromList(<int>[0x07, ...aPub.sublist(1)]),
            0,
          ),
          throwsA(
            isA<InvalidKeyException>().having(
              (InvalidKeyException e) => e.detailMessage,
              'msg',
              'Bad key type: 7',
            ),
          ),
        );
      },
    );

    test('keys are equal by content, with a matching hash code', () {
      final ECPublicKey a1 = Curve.decodePoint(aPub, 0);
      final ECPublicKey a2 = Curve.decodePoint(Uint8List.fromList(aPub), 0);
      expect(a1, a2);
      expect(a1.hashCode, a2.hashCode);
      expect(a1, isNot(Curve.decodePoint(bPub, 0)));
      expect(IdentityKey(a1), IdentityKey(a2));
      expect(IdentityKey(a1).hashCode, IdentityKey(a2).hashCode);
      expect(
        IdentityKey.fromBytes(Uint8List.fromList(<int>[1, ...aPub]), 1),
        IdentityKey(a1),
      );
    });

    test(
      'compareTo orders by the key read as a little-endian number, as 0.7.4 did',
      () {
        final ECPublicKey a = Curve.decodePoint(aPub, 0);
        final ECPublicKey b = Curve.decodePoint(bPub, 0);
        expect(a.compareTo(a), 0);
        expect(a.compareTo(b), isNot(0));
        expect(a.compareTo(b), -b.compareTo(a));
      },
    );

    test(
      'generateKeyPairFromPrivate clamps and derives the public key in Rust',
      () {
        final ECKeyPair keyPair = Curve.generateKeyPairFromPrivate(seq(1, 32));
        expect(keyPair.privateKey.serialize(), aPriv);
        expect(keyPair.publicKey.serialize(), aPub);
        expect(
          () => Curve.generateKeyPairFromPrivate(seq(1, 31)),
          throwsA(isA<InvalidKeyException>()),
        );
      },
    );

    test('generateKeyPair returns a clamped, consistent key pair', () {
      final ECKeyPair keyPair = Curve.generateKeyPair();
      final Uint8List priv = keyPair.privateKey.serialize();
      expect(priv, hasLength(32));
      expect(priv[0] & 7, 0);
      expect(priv[31] & 0x80, 0);
      expect(priv[31] & 0x40, 0x40);
      expect(
        Curve.generateKeyPairFromPrivate(priv).publicKey,
        keyPair.publicKey,
      );
      expect(Curve.generateKeyPair().publicKey, isNot(keyPair.publicKey));
    });
  });

  group('XEdDSA', () {
    final Uint8List message = Uint8List.fromList(
      'AM-1809 golden message'.codeUnits,
    );

    test('a signature written by the Dart libsignal client 0.7.4 verifies', () {
      expect(
        Curve.verifySignature(
          Curve.decodePoint(aPub, 0),
          message,
          hex(xeddsaSignatureHex),
        ),
        isTrue,
      );
    });

    test('verification does not modify the signature bytes it is given', () {
      final Uint8List signature = hex(xeddsaSignatureHex);
      Curve.verifySignature(Curve.decodePoint(aPub, 0), message, signature);
      expect(signature, hex(xeddsaSignatureHex));
    });

    test(
      'a signature made here verifies, and a wrong message, key or length does not',
      () {
        final ECKeyPair keyPair = pair(aPub, aPriv);
        final Uint8List signature = Curve.calculateSignature(
          keyPair.privateKey,
          message,
        );
        expect(signature, hasLength(64));
        expect(
          Curve.verifySignature(keyPair.publicKey, message, signature),
          isTrue,
        );
        expect(
          Curve.verifySignature(
            keyPair.publicKey,
            Uint8List.fromList(<int>[...message, 1]),
            signature,
          ),
          isFalse,
        );
        expect(
          Curve.verifySignature(Curve.decodePoint(bPub, 0), message, signature),
          isFalse,
        );
        expect(
          Curve.verifySignature(
            keyPair.publicKey,
            message,
            signature.sublist(0, 63),
          ),
          isFalse,
        );
        // Randomised: two signatures of one message differ, both verify.
        final Uint8List second = Curve.calculateSignature(
          keyPair.privateKey,
          message,
        );
        expect(second, isNot(signature));
        expect(
          Curve.verifySignature(keyPair.publicKey, message, second),
          isTrue,
        );
      },
    );
  });

  group('IdentityKeyPair', () {
    test('serializes to the IdentityKeyPairStructure bytes 0.7.4 wrote', () {
      final IdentityKeyPair identity = IdentityKeyPair(
        IdentityKey(Curve.decodePoint(aPub, 0)),
        Curve.decodePrivatePoint(aPriv),
      );
      expect(identity.serialize(), hex(identityKeyPairHex));
    });

    test('parses them and writes the identical bytes back', () {
      final IdentityKeyPair identity = IdentityKeyPair.fromSerialized(
        hex(identityKeyPairHex),
      );
      expect(identity.getPublicKey().serialize(), aPub);
      expect(identity.getPublicKey().publicKey, Curve.decodePoint(aPub, 0));
      expect(identity.getPrivateKey().serialize(), aPriv);
      expect(identity.serialize(), hex(identityKeyPairHex));
    });

    test(
      'an empty or key-less buffer fails as 0.7.4 did: no key type identifier',
      () {
        expect(
          () => IdentityKeyPair.fromSerialized(Uint8List(0)),
          throwsA(isA<InvalidKeyException>()),
        );
      },
    );

    test('a truncated buffer is an InvalidProtocolBufferException', () {
      expect(
        () => IdentityKeyPair.fromSerialized(
          hex(identityKeyPairHex).sublist(0, 10),
        ),
        throwsA(isA<InvalidProtocolBufferException>()),
      );
    });
  });

  group('PreKeyRecord', () {
    test(
      'serializes to the PreKeyRecordStructure bytes 0.7.4 wrote, id 0 included',
      () {
        expect(
          PreKeyRecord(1234, pair(bPub, bPriv)).serialize(),
          hex(preKeyHex),
        );
        expect(
          PreKeyRecord(0, pair(bPub, bPriv)).serialize(),
          hex(preKeyZeroHex),
        );
        expect(
          PreKeyRecord(16777215, pair(bPub, bPriv)).serialize(),
          hex(preKeyMaxHex),
        );
      },
    );

    test('parses them and writes the identical bytes back', () {
      for (final (String h, int id) in <(String, int)>[
        (preKeyHex, 1234),
        (preKeyZeroHex, 0),
        (preKeyMaxHex, 16777215),
      ]) {
        final PreKeyRecord record = PreKeyRecord.fromBuffer(hex(h));
        expect(record.id, id);
        expect(record.getKeyPair().publicKey.serialize(), bPub);
        expect(record.getKeyPair().privateKey.serialize(), bPriv);
        expect(record.serialize(), hex(h));
        expect(PreKeyRecord.fromSerialized(hex(h)).serialize(), hex(h));
      }
    });
  });

  group('SignedPreKeyRecord', () {
    final Uint8List signature = seq(7, 64);

    test('serializes to the SignedPreKeyRecordStructure bytes 0.7.4 wrote', () {
      expect(
        SignedPreKeyRecord(
          5,
          Int64(1700000000123),
          pair(cPub, cPriv),
          signature,
        ).serialize(),
        hex(signedPreKeyHex),
      );
      expect(
        SignedPreKeyRecord(
          0xFFFFFFFF,
          Int64(1),
          pair(cPub, cPriv),
          signature,
        ).serialize(),
        hex(signedPreKeyMaxIdHex),
      );
      expect(
        SignedPreKeyRecord(
          0,
          Int64(0),
          pair(cPub, cPriv),
          signature,
        ).serialize(),
        hex(signedPreKeyZeroHex),
      );
      expect(
        SignedPreKeyRecord(
          9,
          Int64(-5),
          pair(cPub, cPriv),
          signature,
        ).serialize(),
        hex(signedPreKeyNegativeHex),
      );
    });

    test('parses them and writes the identical bytes back', () {
      final Map<String, (int, Int64)> cases = <String, (int, Int64)>{
        signedPreKeyHex: (5, Int64(1700000000123)),
        signedPreKeyMaxIdHex: (0xFFFFFFFF, Int64(1)),
        signedPreKeyZeroHex: (0, Int64(0)),
        signedPreKeyNegativeHex: (9, Int64(-5)),
      };
      cases.forEach((String h, (int, Int64) expected) {
        final SignedPreKeyRecord record = SignedPreKeyRecord.fromSerialized(
          hex(h),
        );
        expect(record.id, expected.$1);
        expect(record.timestamp, expected.$2);
        expect(record.signature, signature);
        expect(record.getKeyPair().publicKey.serialize(), cPub);
        expect(record.getKeyPair().privateKey.serialize(), cPriv);
        expect(record.serialize(), hex(h));
      });
    });

    test('the signature getter is a copy', () {
      final SignedPreKeyRecord record = SignedPreKeyRecord.fromSerialized(
        hex(signedPreKeyHex),
      );
      record.signature[0] = 0xFF;
      expect(record.signature, signature);
    });
  });

  group('SessionRecord', () {
    test('keeps the stored bytes exactly, including state no model knows', () {
      final Uint8List bytes = Uint8List.fromList(<int>[
        0x0a,
        0x03,
        1,
        2,
        3,
        0x7a,
        0x02,
        9,
        9,
      ]);
      final SessionRecord record = SessionRecord.fromSerialized(bytes);
      expect(record.isFresh(), isFalse);
      expect(record.serialize(), bytes);
      bytes[0] = 0;
      expect(record.serialize()[0], 0x0a, reason: 'the record owns a copy');
    });

    test('a new record is fresh and empty', () {
      final SessionRecord record = SessionRecord();
      expect(record.isFresh(), isTrue);
      expect(record.serialize(), isEmpty);
    });
  });

  group('SignalProtocolAddress', () {
    test('equality, hashCode and toString', () {
      const SignalProtocolAddress a = SignalProtocolAddress('alice', 1);
      expect(a, const SignalProtocolAddress('alice', 1));
      expect(a.hashCode, const SignalProtocolAddress('alice', 1).hashCode);
      expect(a, isNot(const SignalProtocolAddress('alice', 2)));
      expect(a, isNot(const SignalProtocolAddress('bob', 1)));
      expect(a.toString(), 'alice:1');
      expect(a.getName(), 'alice');
      expect(a.getDeviceId(), 1);
    });
  });

  group('exceptions', () {
    test('keep the 0.7.4 toString text', () {
      expect(InvalidKeyException('x').toString(), 'InvalidKeyException - x');
      expect(
        InvalidKeyIdException('x').toString(),
        'InvalidKeyIdException - x',
      );
      expect(
        InvalidMessageException('x').toString(),
        'InvalidMessageException - x',
      );
      expect(InvalidMacException('x').toString(), 'InvalidMacException - x');
      expect(NoSessionException('x').toString(), 'NoSessionException - x');
      expect(
        DuplicateMessageException('x').toString(),
        'DuplicateMessageException - x',
      );
      expect(
        LegacyMessageException('x').toString(),
        'LegacyMessageException - x',
      );
      final UntrustedIdentityException untrusted = UntrustedIdentityException(
        'peer',
        null,
      );
      expect(untrusted.name, 'peer');
      expect(untrusted.key, isNull);
    });
  });
}
