import 'package:signal_crypto/signal_crypto_lifecycle.dart';

/// Callback that uploads a pre-key batch to the server API.
typedef PreKeyUploader = Future<void> Function(PreKeyBatchPayload batch);

/// Handles the entire pre-key replenishment lifecycle.
///
/// Generates keys, uploads to server, persists locally.
/// The caller just triggers it — zero crypto knowledge needed.
class CryptoPreKeyAdapter {
  final CryptoKeyManager _keyManager;
  final PreKeyUploader _uploadPreKeys;
  final LogFn? _onLog;

  CryptoPreKeyAdapter({required CryptoKeyManager keyManager, required PreKeyUploader uploadPreKeys, LogFn? onLog})
    : _keyManager = keyManager,
      _uploadPreKeys = uploadPreKeys,
      _onLog = onLog;

  /// Generates, uploads, and commits a pre-key batch.
  Future<void> replenishPreKeys() async {
    _onLog?.call(LogLevel.info, 'CryptoPreKeyAdapter.replenishPreKeys start');
    final PreKeyBatchPayload batch = await _keyManager.generatePreKeyBatch();
    await _uploadPreKeys(batch);
    await _keyManager.commitPreKeyBatch(batch);
    _onLog?.call(LogLevel.info, 'CryptoPreKeyAdapter.replenishPreKeys done');
  }

  /// The number of unconsumed one-time pre-keys stored locally. PRD-235 IT-7
  /// uses this to proactively top up the pool without a server push.
  Future<int> oneTimePreKeyCount() => _keyManager.oneTimePreKeyCount();

  /// AM-1809 — the number of unconsumed one-time Kyber prekeys stored locally,
  /// or null for a device that is not Kyber-capable (it has no Kyber
  /// inventory to keep topped up).
  Future<int?> kyberPreKeyCount() async => await _keyManager.isKyberCapable() ? await _keyManager.kyberPreKeyCount() : null;

  // ── AM-1809: signed-prekey rotation ─────────────────────────────────────

  Future<bool> isKyberCapable() => _keyManager.isKyberCapable();

  Future<int?> currentSignedPreKeyTimestampMs() => _keyManager.currentSignedPreKeyTimestampMs();

  Future<bool> hasPendingSignedPreKeyRotation() => _keyManager.hasPendingSignedPreKeyRotation();

  Future<SignedPreKeyRotationPayload> generateSignedPreKeyRotation() => _keyManager.generateSignedPreKeyRotation();

  Future<void> commitSignedPreKeyRotation(SignedPreKeyRotationPayload rotation) => _keyManager.commitSignedPreKeyRotation(rotation);
}
