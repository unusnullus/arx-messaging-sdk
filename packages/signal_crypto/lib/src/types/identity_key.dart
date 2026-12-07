import 'dart:typed_data';

import 'curve.dart';
import 'ec_keys.dart';
import 'protobuf_lite.dart';

class IdentityKey {
  const IdentityKey(this._publicKey);

  /// The key serialized at [offset] of [bytes] (type byte + 32 bytes).
  factory IdentityKey.fromBytes(Uint8List bytes, int offset) =>
      IdentityKey(Curve.decodePoint(bytes, offset));

  final ECPublicKey _publicKey;

  ECPublicKey get publicKey => _publicKey;

  Uint8List serialize() => _publicKey.serialize();

  String getFingerprint() => <String>[
    for (final int b in _publicKey.serialize())
      b.toRadixString(16).padLeft(2, '0'),
  ].join();

  @override
  bool operator ==(Object other) {
    if (other is! IdentityKey) return false;
    return _publicKey == other._publicKey;
  }

  @override
  int get hashCode => _publicKey.hashCode;
}

/// The local identity: the public key (33 bytes) and the raw private key (32),
/// persisted as libsignal's `IdentityKeyPairStructure`.
class IdentityKeyPair {
  IdentityKeyPair(this._publicKey, this._privateKey);

  factory IdentityKeyPair.fromSerialized(Uint8List serialized) {
    final ProtoFields fields = ProtoFields.parse(
      serialized,
      bytesFields: const <int>{1, 2},
    );
    return IdentityKeyPair(
      IdentityKey.fromBytes(fields.bytes(1), 0),
      Curve.decodePrivatePoint(fields.bytes(2)),
    );
  }

  final IdentityKey _publicKey;
  final ECPrivateKey _privateKey;

  IdentityKey getPublicKey() => _publicKey;

  ECPrivateKey getPrivateKey() => _privateKey;

  Uint8List serialize() {
    final ProtoWriter writer = ProtoWriter()
      ..writeBytes(1, _publicKey.serialize())
      ..writeBytes(2, _privateKey.serialize());
    return writer.toBytes();
  }
}
