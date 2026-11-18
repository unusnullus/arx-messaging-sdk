import 'registration_key_payload.dart';

/// AM-1809 — a new signed prekey, and the Kyber last-resort prekey the device
/// has after the rotation, for `PUT /api/v3/user/devices/current/signed-prekey`.
///
/// The wallet signature the endpoint requires binds [publicIdentityKey], the
/// new signed prekey and, when present, [kyberLastResortPreKey].
class SignedPreKeyRotationPayload {
  /// This device's identity key (unchanged by a rotation), base64.
  final String publicIdentityKey;
  final String publicSignedPreKey;
  final String signedPreKeySignature;
  final int signedPreKeyId;

  /// The device's last-resort key after the rotation: a new one, or the
  /// current one re-sent (a Kyber-capable device must always send it, or its
  /// wallet binding would stop covering the key). Null for a device that is
  /// not Kyber-capable and is not becoming so.
  final KyberPreKeyEntry? kyberLastResortPreKey;

  const SignedPreKeyRotationPayload({
    required this.publicIdentityKey,
    required this.publicSignedPreKey,
    required this.signedPreKeySignature,
    required this.signedPreKeyId,
    this.kyberLastResortPreKey,
  });
}
