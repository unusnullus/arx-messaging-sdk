import 'dart:typed_data';

import 'package:fixnum/fixnum.dart';

import 'curve.dart';
import 'ec_keys.dart';
import 'protobuf_lite.dart';
import 'signal_exceptions.dart';

ECKeyPair _keyPairOf(Uint8List publicKey, Uint8List privateKey) {
  try {
    return ECKeyPair(
      Curve.decodePoint(publicKey, 0),
      Curve.decodePrivatePoint(privateKey),
    );
  } on InvalidKeyException catch (e) {
    throw AssertionError(e);
  }
}

/// A one-time prekey, persisted as libsignal's `PreKeyRecordStructure`
/// (`id` = 1 uint32, `publicKey` = 2, `privateKey` = 3).
///
/// A record built from stored bytes serializes back to exactly those bytes.
class PreKeyRecord {
  PreKeyRecord(int id, ECKeyPair keyPair)
    : this._(
        id,
        keyPair.publicKey.serialize(),
        keyPair.privateKey.serialize(),
        null,
      );

  factory PreKeyRecord.fromBuffer(Uint8List serialized) {
    final ProtoFields f = ProtoFields.parse(
      serialized,
      bytesFields: const <int>{2, 3},
      varintFields: const <int>{1},
    );
    return PreKeyRecord._(
      f.varint(1),
      f.bytes(2),
      f.bytes(3),
      Uint8List.fromList(serialized),
    );
  }

  factory PreKeyRecord.fromSerialized(Uint8List serialized) =>
      PreKeyRecord.fromBuffer(serialized);

  PreKeyRecord._(this._id, this._publicKey, this._privateKey, this._raw);

  final int _id;
  final Uint8List _publicKey;
  final Uint8List _privateKey;
  final Uint8List? _raw;

  int get id => _id;

  ECKeyPair getKeyPair() => _keyPairOf(_publicKey, _privateKey);

  Uint8List serialize() {
    final Uint8List? raw = _raw;
    if (raw != null) return Uint8List.fromList(raw);
    return (ProtoWriter()
          ..writeUint32(1, _id)
          ..writeBytes(2, _publicKey)
          ..writeBytes(3, _privateKey))
        .toBytes();
  }
}

/// A signed prekey, persisted as libsignal's `SignedPreKeyRecordStructure`
/// (`id` = 1 uint32, `publicKey` = 2, `privateKey` = 3, `signature` = 4,
/// `timestamp` = 5 fixed64).
class SignedPreKeyRecord {
  SignedPreKeyRecord(
    int id,
    Int64 timestamp,
    ECKeyPair keyPair,
    Uint8List signature,
  ) : this._(
        id,
        timestamp,
        keyPair.publicKey.serialize(),
        keyPair.privateKey.serialize(),
        Uint8List.fromList(signature),
        null,
      );

  factory SignedPreKeyRecord.fromSerialized(Uint8List serialized) {
    final ProtoFields f = ProtoFields.parse(
      serialized,
      bytesFields: const <int>{2, 3, 4},
      varintFields: const <int>{1},
      fixed64Fields: const <int>{5},
    );
    return SignedPreKeyRecord._(
      f.varint(1),
      Int64.parseInt(f.fixed64(5).toSigned(64).toString()),
      f.bytes(2),
      f.bytes(3),
      f.bytes(4),
      Uint8List.fromList(serialized),
    );
  }

  SignedPreKeyRecord._(
    this._id,
    this._timestamp,
    this._publicKey,
    this._privateKey,
    this._signature,
    this._raw,
  );

  final int _id;
  final Int64 _timestamp;
  final Uint8List _publicKey;
  final Uint8List _privateKey;
  final Uint8List _signature;
  final Uint8List? _raw;

  int get id => _id;

  Int64 get timestamp => _timestamp;

  ECKeyPair getKeyPair() => _keyPairOf(_publicKey, _privateKey);

  Uint8List get signature => Uint8List.fromList(_signature);

  Uint8List serialize() {
    final Uint8List? raw = _raw;
    if (raw != null) return Uint8List.fromList(raw);
    return (ProtoWriter()
          ..writeUint32(1, _id)
          ..writeBytes(2, _publicKey)
          ..writeBytes(3, _privateKey)
          ..writeBytes(4, _signature)
          ..writeFixed64(5, BigInt.parse(_timestamp.toStringUnsigned())))
        .toBytes();
  }
}
