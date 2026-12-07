import 'dart:typed_data';

abstract class ECPublicKey implements Comparable<ECPublicKey> {
  /// Serialized length: the type byte plus the 32-byte key.
  static const int keySize = 33;

  /// The type byte followed by the key bytes.
  Uint8List serialize();

  int getType();
}

abstract class ECPrivateKey {
  /// The raw 32-byte key.
  Uint8List serialize();

  int getType();
}

/// A Curve25519 public key, serialized with the 0x05 type byte in front.
class DjbECPublicKey extends ECPublicKey {
  DjbECPublicKey(this._publicKey);

  static const int djbType = 0x05;

  final Uint8List _publicKey;

  @override
  int getType() => djbType;

  @override
  Uint8List serialize() => Uint8List.fromList(<int>[djbType, ..._publicKey]);

  /// The raw 32 bytes, without the type byte.
  Uint8List get publicKey => _publicKey;

  @override
  int compareTo(ECPublicKey another) => _decodeBigInt(
    publicKey,
  ).compareTo(_decodeBigInt((another as DjbECPublicKey).publicKey));

  @override
  bool operator ==(Object other) {
    if (other is! DjbECPublicKey) return false;
    if (_publicKey.length != other._publicKey.length) return false;
    for (int i = 0; i < _publicKey.length; i++) {
      if (_publicKey[i] != other._publicKey[i]) return false;
    }
    return true;
  }

  @override
  int get hashCode => Object.hashAll(_publicKey);

  static BigInt _decodeBigInt(List<int> bytes) {
    BigInt result = BigInt.zero;
    for (int i = 0; i < bytes.length; i++) {
      result += BigInt.from(bytes[bytes.length - i - 1]) << (8 * i);
    }
    return result;
  }
}

class DjbECPrivateKey extends ECPrivateKey {
  DjbECPrivateKey(this._privateKey);

  final Uint8List _privateKey;

  @override
  int getType() => DjbECPublicKey.djbType;

  @override
  Uint8List serialize() => privateKey;

  Uint8List get privateKey => _privateKey;
}

class ECKeyPair {
  ECKeyPair(this._publicKey, this._privateKey);

  final ECPublicKey _publicKey;
  final ECPrivateKey _privateKey;

  ECPublicKey get publicKey => _publicKey;

  ECPrivateKey get privateKey => _privateKey;
}
