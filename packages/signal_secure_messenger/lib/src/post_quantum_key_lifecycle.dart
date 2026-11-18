import 'package:signal_crypto/signal_crypto_lifecycle.dart';

/// AM-1809 — the parts of the Kyber prekey lifecycle a host drives itself,
/// because they need the wallet and the REST API: dropping a last-resort key
/// the backend did not take at registration, and rotating the signed prekey
/// and the last-resort key (`PUT /api/v3/user/devices/current/signed-prekey`).
///
/// The messenger returned by `SecureMessengerDI` / `SecureMessengerFactory`
/// implements this beside `SecureMessenger`; a host reaches it with
/// `messenger is PostQuantumKeyLifecycle`. One-time Kyber prekeys need none
/// of this: they are refilled with the one-time EC prekeys.
abstract interface class PostQuantumKeyLifecycle {
  /// The fields returned by `generateRegistrationFields()` held a Kyber
  /// last-resort key that was not uploaded. Call before
  /// `onRegistrationConfirmed`, which then leaves the device classic.
  void dropPendingKyberLastResortKey();

  /// True once the server has accepted a Kyber last-resort prekey for this
  /// device.
  Future<bool> isKyberCapable();

  /// When the signed prekey the server is known to hold was generated (ms
  /// since epoch), or null when the device has none.
  Future<int?> currentSignedPreKeyTimestampMs();

  /// True when an earlier rotation was uploaded with an unknown outcome (the
  /// request failed, or the process ended first). The device holds both the
  /// old and the new keys; rotating again settles it.
  Future<bool> hasPendingSignedPreKeyRotation();

  /// A new signed prekey and, while post-quantum keys are switched on, a new
  /// Kyber last-resort prekey. They are stored before this returns, so the
  /// device can answer for them whatever happens to the upload; they count
  /// as the device's keys only after [commitSignedPreKeyRotation].
  Future<SignedPreKeyRotationPayload> generateSignedPreKeyRotation();

  /// Settles a rotation the server accepted.
  Future<void> commitSignedPreKeyRotation(SignedPreKeyRotationPayload rotation);
}
