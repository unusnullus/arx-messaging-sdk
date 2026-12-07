// Temporary AM-1809 interop check against the library being removed. It is
// deleted together with the dependency; test/types/signal_types_golden_test.dart
// keeps the fixed byte vectors it was checked against.
import 'dart:math';
import 'dart:typed_data';

import 'package:fixnum/fixnum.dart';
import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' as dart;
import 'package:signal_crypto/signal_crypto_messaging.dart' show RustSignalEngine;
import 'package:signal_crypto/signal_types.dart' as own;
import 'package:test/test.dart';

void main() {
  setUpAll(RustSignalEngine.ensureInitialized);
  final Random random = Random(1809);

  Uint8List randomBytes(int n) => Uint8List.fromList(<int>[for (int i = 0; i < n; i++) random.nextInt(256)]);

  test('public keys, identity keys and key pairs: the same bytes both ways', () {
    for (int i = 0; i < 25; i++) {
      final dart.ECKeyPair old = dart.Curve.generateKeyPair();
      final own.ECKeyPair mine = own.Curve.generateKeyPairFromPrivate(old.privateKey.serialize());
      expect(mine.publicKey.serialize(), old.publicKey.serialize(), reason: 'Rust derives the public key 0.7.4 derived');
      expect(mine.privateKey.serialize(), old.privateKey.serialize());
      expect(own.Curve.decodePoint(old.publicKey.serialize(), 0).serialize(), old.publicKey.serialize());
      expect(dart.Curve.decodePoint(mine.publicKey.serialize(), 0).serialize(), mine.publicKey.serialize());
      expect(own.IdentityKey.fromBytes(old.publicKey.serialize(), 0).serialize(), dart.IdentityKey(old.publicKey).serialize());
      expect(own.IdentityKey.fromBytes(old.publicKey.serialize(), 0).getFingerprint(), dart.IdentityKey(old.publicKey).getFingerprint());
    }
  });

  test('identity key pairs: 0.7.4 bytes parse here, our bytes parse in 0.7.4, and both serialize identically', () {
    for (int i = 0; i < 25; i++) {
      final dart.ECKeyPair kp = dart.Curve.generateKeyPair();
      final dart.IdentityKeyPair old = dart.IdentityKeyPair(dart.IdentityKey(kp.publicKey), kp.privateKey);
      final own.IdentityKeyPair mine = own.IdentityKeyPair.fromSerialized(old.serialize());
      expect(mine.serialize(), old.serialize());
      expect(mine.getPublicKey().serialize(), old.getPublicKey().serialize());
      expect(mine.getPrivateKey().serialize(), old.getPrivateKey().serialize());
      final own.IdentityKeyPair built = own.IdentityKeyPair(
        own.IdentityKey(own.Curve.decodePoint(kp.publicKey.serialize(), 0)),
        own.Curve.decodePrivatePoint(kp.privateKey.serialize()),
      );
      expect(built.serialize(), old.serialize());
      expect(dart.IdentityKeyPair.fromSerialized(built.serialize()).serialize(), old.serialize());
    }
  });

  test('prekey records: same bytes both ways, over the id range', () {
    for (final int id in <int>[0, 1, 127, 128, 300, 16383, 16384, 0xFFFFFF, 0x7FFFFFFF, 0xFFFFFFFF]) {
      final dart.ECKeyPair kp = dart.Curve.generateKeyPair();
      final dart.PreKeyRecord old = dart.PreKeyRecord(id, kp);
      final own.PreKeyRecord built = own.PreKeyRecord(id, own.Curve.generateKeyPairFromPrivate(kp.privateKey.serialize()));
      expect(built.serialize(), old.serialize(), reason: 'id $id');
      final own.PreKeyRecord parsed = own.PreKeyRecord.fromBuffer(old.serialize());
      expect(parsed.id, old.id);
      expect(parsed.getKeyPair().publicKey.serialize(), old.getKeyPair().publicKey.serialize());
      expect(parsed.serialize(), old.serialize());
      expect(dart.PreKeyRecord.fromBuffer(built.serialize()).id, id);
    }
  });

  test('signed prekey records: same bytes both ways, over ids and timestamps', () {
    for (final int id in <int>[0, 1, 22, 16383, 0x7FFFFFFF, 0xFFFFFFFF]) {
      for (final Int64 timestamp in <Int64>[Int64(0), Int64(1), Int64(1700000000123), Int64(-1), Int64.MAX_VALUE, Int64.MIN_VALUE]) {
        final dart.ECKeyPair kp = dart.Curve.generateKeyPair();
        final Uint8List signature = randomBytes(64);
        final dart.SignedPreKeyRecord old = dart.SignedPreKeyRecord(id, timestamp, kp, signature);
        final own.SignedPreKeyRecord built = own.SignedPreKeyRecord(
          id,
          timestamp,
          own.Curve.generateKeyPairFromPrivate(kp.privateKey.serialize()),
          signature,
        );
        expect(built.serialize(), old.serialize(), reason: 'id $id timestamp $timestamp');
        final own.SignedPreKeyRecord parsed = own.SignedPreKeyRecord.fromSerialized(old.serialize());
        expect(parsed.id, old.id);
        expect(parsed.timestamp, old.timestamp);
        expect(parsed.signature, old.signature);
        expect(parsed.serialize(), old.serialize());
        final dart.SignedPreKeyRecord back = dart.SignedPreKeyRecord.fromSerialized(built.serialize());
        expect(back.timestamp, timestamp);
        expect(back.id, id);
      }
    }
  });

  test('session records written by 0.7.4 survive unchanged as opaque bytes', () async {
    final dart.SessionRecord old = dart.SessionRecord.fromSessionState(dart.SessionState());
    final Uint8List bytes = old.serialize();
    expect(own.SessionRecord.fromSerialized(bytes).serialize(), bytes);
  });

  test('XEdDSA: each side verifies the other', () {
    for (int i = 0; i < 25; i++) {
      final dart.ECKeyPair kp = dart.Curve.generateKeyPair();
      final own.ECKeyPair mine = own.Curve.generateKeyPairFromPrivate(kp.privateKey.serialize());
      final Uint8List message = randomBytes(1 + random.nextInt(300));
      final Uint8List fromDart = dart.Curve.calculateSignature(kp.privateKey, message);
      expect(own.Curve.verifySignature(mine.publicKey, message, Uint8List.fromList(fromDart)), isTrue);
      final Uint8List fromRust = own.Curve.calculateSignature(mine.privateKey, message);
      expect(dart.Curve.verifySignature(kp.publicKey, message, Uint8List.fromList(fromRust)), isTrue);
      final Uint8List tampered = Uint8List.fromList(<int>[...message, 0]);
      expect(own.Curve.verifySignature(mine.publicKey, tampered, Uint8List.fromList(fromDart)), isFalse);
      expect(dart.Curve.verifySignature(kp.publicKey, tampered, Uint8List.fromList(fromRust)), isFalse);
    }
  });

  test('decode errors and exception text match 0.7.4', () {
    String? dartMessage(void Function() f) {
      try {
        f();
      } on dart.InvalidKeyException catch (e) {
        return e.toString();
      }
      return null;
    }

    String? ownMessage(void Function() f) {
      try {
        f();
      } on own.InvalidKeyException catch (e) {
        return e.toString();
      }
      return null;
    }

    final List<Uint8List> inputs = <Uint8List>[
      Uint8List(0),
      Uint8List.fromList(<int>[5]),
      Uint8List.fromList(<int>[5, ...List<int>.filled(31, 1)]),
      Uint8List.fromList(<int>[7, ...List<int>.filled(32, 1)]),
    ];
    for (final Uint8List input in inputs) {
      expect(ownMessage(() => own.Curve.decodePoint(input, 0)), dartMessage(() => dart.Curve.decodePoint(input, 0)));
    }
    expect(own.NoSessionException('x').toString(), dart.NoSessionException('x').toString());
    expect(
      own.InvalidMessageException('x').toString(),
      dart.InvalidKeyException('x').toString().replaceFirst('InvalidKey', 'InvalidMessage'),
    );
    expect(own.DuplicateMessageException('x').toString(), dart.DuplicateMessageException('x').toString());
    expect(own.InvalidKeyIdException('x').toString(), dart.InvalidKeyIdException('x').toString());
    expect(const own.SignalProtocolAddress('a', 3).toString(), const dart.SignalProtocolAddress('a', 3).toString());
    expect(const own.SignalProtocolAddress('a', 3).hashCode, const dart.SignalProtocolAddress('a', 3).hashCode);
  });
}
