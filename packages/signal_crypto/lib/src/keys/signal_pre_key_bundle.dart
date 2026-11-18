import 'dart:typed_data';

import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart';

/// A signed Kyber prekey as served in a bundle or uploaded: libsignal's
/// serialization of the public key (type byte + 1,568 bytes) and the identity
/// key's 64-byte signature over those bytes.
class SignalKyberPreKey {
  final int id;
  final Uint8List publicKey;
  final Uint8List signature;

  const SignalKyberPreKey({required this.id, required this.publicKey, required this.signature});
}

/// AM-1809 — a remote device's prekey bundle, with the Kyber prekey of a
/// device on Rust libsignal. With [kyberPreKey] the session is PQXDH; without
/// it (a libsignal_protocol_dart 0.7.4 device, or PQXDH initiation switched
/// off) it is X3DH.
///
/// Extends the Dart library's [PreKeyBundle] so `SignalSessionService
/// .buildSession` keeps its signature through Phase 1.
class SignalPreKeyBundle extends PreKeyBundle {
  final SignalKyberPreKey? kyberPreKey;

  SignalPreKeyBundle({
    required int registrationId,
    required int deviceId,
    required int? preKeyId,
    required ECPublicKey? preKey,
    required int signedPreKeyId,
    required ECPublicKey signedPreKey,
    required Uint8List signedPreKeySignature,
    required IdentityKey identityKey,
    this.kyberPreKey,
  }) : super(registrationId, deviceId, preKeyId, preKey, signedPreKeyId, signedPreKey, signedPreKeySignature, identityKey);
}
