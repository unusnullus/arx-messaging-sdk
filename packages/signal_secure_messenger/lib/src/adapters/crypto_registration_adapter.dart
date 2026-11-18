import 'package:signal_crypto/signal_crypto_lifecycle.dart';

/// Key of the Kyber last-resort prekey (`{id, key, signature}`) in the map
/// [CryptoRegistrationAdapter.generateRegistrationFields] returns (AM-1809).
const String kRegistrationKyberLastResortField = 'kyber_last_resort_pre_key';

/// Bridges crypto key generation to the registration flow.
///
/// The app calls this adapter without knowing what keys are generated,
/// what format they're in, or what crypto protocol is used.
class CryptoRegistrationAdapter {
  final CryptoKeyManager _keyManager;
  final LogFn? _onLog;
  RegistrationKeyPayload? _pendingKeys;

  CryptoRegistrationAdapter({required CryptoKeyManager keyManager, LogFn? onLog}) : _keyManager = keyManager, _onLog = onLog;

  /// Generates opaque server-API fields for the registration request.
  /// Returns a Map that the caller merges into RegisterRequest.toJson().
  /// The caller MUST NOT inspect or modify these fields.
  Future<Map<String, dynamic>> generateRegistrationFields() async {
    _onLog?.call(LogLevel.info, 'CryptoRegistrationAdapter.generateRegistrationFields');
    final RegistrationKeyPayload keys = await _keyManager.generateRegistrationKeys();
    _pendingKeys = keys;
    return <String, dynamic>{
      'public_identity_key': keys.publicIdentityKey,
      'public_signed_pre_key': keys.publicSignedPreKey,
      'signed_pre_key_signature': keys.signedPreKeySignature,
      'signed_pre_key_id': keys.signedPreKeyId,
      'one_time_pre_keys': keys.oneTimePreKeys
          .map((OneTimePreKeyEntry e) => <String, dynamic>{'id': e.id, 'public_key': e.publicKey})
          .toList(),
      // AM-1809 — present only while post-quantum keys are switched on. The
      // caller sends it as `kyber_last_resort_prekey` when the backend takes
      // it, and otherwise calls [dropPendingKyberLastResortKey].
      if (keys.kyberLastResortPreKey != null) kRegistrationKyberLastResortField: keys.kyberLastResortPreKey!.toJson(),
    };
  }

  /// The pending registration did not upload its Kyber last-resort key (the
  /// backend does not accept it yet), so [onRegistrationConfirmed] must not
  /// store it: the device registers as a classic device. No-op when there is
  /// no pending registration or it has no such key.
  void dropPendingKyberLastResortKey() {
    final RegistrationKeyPayload? keys = _pendingKeys;
    if (keys?.kyberLastResortPreKey != null) {
      _onLog?.call(LogLevel.info, 'CryptoRegistrationAdapter.dropPendingKyberLastResortKey');
      _pendingKeys = keys!.withoutKyberLastResortPreKey();
    }
  }

  /// Persists crypto keys locally after the server confirms registration.
  /// Called AFTER the server API succeeds.
  Future<void> onRegistrationConfirmed(String address) async {
    _onLog?.call(LogLevel.info, 'CryptoRegistrationAdapter.onRegistrationConfirmed');
    final RegistrationKeyPayload? keys = _pendingKeys;
    if (keys == null) {
      throw StateError(
        'onRegistrationConfirmed called without a preceding '
        'generateRegistrationFields call.',
      );
    }
    await _keyManager.commitRegistrationKeys(keys, address);
    _pendingKeys = null;
  }
}
