import 'models/pre_key_batch_payload.dart';
import 'models/registration_key_payload.dart';
import 'models/signed_pre_key_rotation_payload.dart';

/// Manages cryptographic key generation and persistence.
///
/// Used only by adapter layer in signal_secure_messenger.
/// The app never sees this type.
abstract class CryptoKeyManager {
  /// Generates the full set of keys needed for user registration.
  /// Returns an opaque payload — the caller does not inspect individual keys.
  Future<RegistrationKeyPayload> generateRegistrationKeys();

  /// Generates a batch of one-time pre-keys for replenishment.
  Future<PreKeyBatchPayload> generatePreKeyBatch({int count});

  /// Persists registration keys locally after the server confirms the upload,
  /// in place of the signed and last-resort keys of an earlier registration.
  Future<void> commitRegistrationKeys(RegistrationKeyPayload keys, String localAddressId);

  /// Persists a pre-key batch locally after the server confirms the upload.
  Future<void> commitPreKeyBatch(PreKeyBatchPayload batch);

  /// Returns the number of unconsumed one-time pre-keys stored locally.
  /// Used by proactive replenishment (PRD-235 IT-7).
  Future<int> oneTimePreKeyCount();

  // ── AM-1809: Kyber prekeys and signed-prekey rotation ──────────────────

  /// True once the server has accepted a Kyber last-resort prekey for this
  /// device: it can then upload one-time Kyber prekeys and accept PQXDH
  /// sessions. A key staged by a rotation that is still pending does not
  /// count.
  Future<bool> isKyberCapable();

  /// Number of unconsumed one-time Kyber prekeys stored locally.
  Future<int> kyberPreKeyCount();

  /// When the signed prekey the server is known to hold was generated (ms
  /// since epoch), or null when there is none. Drives the rotation schedule.
  Future<int?> currentSignedPreKeyTimestampMs();

  /// True when a rotation was staged and never committed: its upload failed,
  /// or the process ended before the answer arrived, so the server may hold
  /// either the old keys or the new ones. The device holds both; rotate
  /// again to settle it.
  Future<bool> hasPendingSignedPreKeyRotation();

  /// Generates a new signed prekey and, when Kyber is enabled, a new Kyber
  /// last-resort prekey, and stores them before returning (staged): if the
  /// server accepts the upload and the process then dies, the device still
  /// holds the private keys the server serves. Nothing is pruned until
  /// [commitSignedPreKeyRotation]. While a rotation is pending it returns the
  /// same keys again (AM-5443).
  Future<SignedPreKeyRotationPayload> generateSignedPreKeyRotation();

  /// Settles the staged rotation after the server accepted it. The keys it
  /// replaced are kept for bundles still in flight; older ones are removed.
  Future<void> commitSignedPreKeyRotation(SignedPreKeyRotationPayload rotation);
}
