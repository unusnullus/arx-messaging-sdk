import 'dart:math';
import 'dart:typed_data';

import 'package:arx_signal_rust/arx_signal_rust.dart' as rust;

import 'ec_keys.dart';
import 'signal_exceptions.dart';

/// Curve25519 keys and XEdDSA signatures. The curve arithmetic runs in Rust
/// libsignal (`arx_signal_rust`): nothing here implements it. The operations
/// that need it ([generateKeyPair], [generateKeyPairFromPrivate],
/// [calculateSignature], [verifySignature]) are synchronous and need the Rust
/// library to be loaded; they throw [StateError] before that (see
/// `RustSignalEngine.ensureInitialized`).
class Curve {
  const Curve._();

  /// The type byte of a Curve25519 key.
  static const int djbType = 0x05;

  /// A random key pair: 32 random bytes clamped as libsignal clamps them, and
  /// the public key Rust derives from them.
  static ECKeyPair generateKeyPair() {
    final Random random = Random.secure();
    return generateKeyPairFromPrivate(<int>[
      for (int i = 0; i < 32; i++) random.nextInt(256),
    ]);
  }

  /// The key pair of [private] (32 bytes), clamped. [private] itself is not
  /// modified.
  static ECKeyPair generateKeyPairFromPrivate(List<int> private) {
    if (private.length != 32) {
      throw InvalidKeyException(
        'Invalid private key length: ${private.length}',
      );
    }
    final Uint8List clamped = Uint8List.fromList(private);
    clamped[0] &= 248;
    clamped[31] &= 127;
    clamped[31] |= 64;
    _requireRust();
    final Uint8List serialized = rust.publicKeyOf(privateKey: clamped);
    return ECKeyPair(decodePoint(serialized, 0), DjbECPrivateKey(clamped));
  }

  static ECPublicKey decodePointList(List<int> bytes, int offset) =>
      decodePoint(Uint8List.fromList(bytes), offset);

  /// The key serialized at [offset] of [bytes]: the type byte, then 32 bytes.
  static ECPublicKey decodePoint(Uint8List bytes, int offset) {
    if (bytes.length - offset < 1) {
      throw InvalidKeyException('No key type identifier');
    }
    final int type = bytes[offset] & 0xFF;
    switch (type) {
      case djbType:
        if (bytes.length - offset < 33) {
          throw InvalidKeyException('Bad key length: ${bytes.length}');
        }
        return DjbECPublicKey(
          Uint8List.fromList(bytes.sublist(offset + 1, offset + 33)),
        );
      default:
        throw InvalidKeyException('Bad key type: $type');
    }
  }

  static ECPrivateKey decodePrivatePoint(Uint8List bytes) =>
      DjbECPrivateKey(bytes);

  /// Whether [signature] (64 bytes) is [signingKey]'s XEdDSA signature of
  /// [message]. A wrong or malformed signature is false.
  static bool verifySignature(
    ECPublicKey signingKey,
    Uint8List message,
    Uint8List signature,
  ) {
    if (signingKey.getType() != djbType) {
      throw InvalidKeyException(
        'Unknown Signing Key type${signingKey.getType()}',
      );
    }
    if (signature.length != 64) return false;
    _requireRust();
    try {
      return rust.identityVerify(
        publicKey: signingKey.serialize(),
        message: message,
        signature: signature,
      );
    } on rust.SignalBridgeError {
      return false;
    }
  }

  /// A 64-byte randomised XEdDSA signature of [message] by [signingKey].
  static Uint8List calculateSignature(
    ECPrivateKey signingKey,
    Uint8List message,
  ) {
    if (signingKey.getType() != djbType) {
      throw InvalidKeyException(
        'Unknown Signing Key type${signingKey.getType()}',
      );
    }
    _requireRust();
    return rust.privateKeySign(
      privateKey: signingKey.serialize(),
      message: message,
    );
  }

  static void _requireRust() {
    if (!rust.isArxSignalRustLoaded) {
      throw StateError(
        'The Rust Signal library is not loaded: await RustSignalEngine.ensureInitialized() first',
      );
    }
  }
}
