import 'package:signal_crypto/signal_crypto_codec.dart';

/// Bridges server-signaled contact restores to the crypto layer.
///
/// The app calls [onPeerRestored] — it doesn't know about sessions,
/// keys, or any crypto concepts.
class CryptoSessionAdapter {
  final SignalCodec _codec;
  final LogFn? _onLog;

  CryptoSessionAdapter({required SignalCodec codec, LogFn? onLog}) : _codec = codec, _onLog = onLog;

  /// Called when the server signals that a contact restored/re-registered.
  /// Discards the session but preserves its identity pin and trust decision.
  /// The next message attempts establishment under the existing trust policy.
  Future<void> onPeerRestored(String peerId) {
    _onLog?.call(LogLevel.info, 'CryptoSessionAdapter.onPeerRestored');
    return _codec.resetPeerSession(peerId);
  }

  /// PRD-203 hardening — non-destructive variant of [onPeerRestored]. Rebuilds
  /// the session for [peerId] by fetching a fresh pre-key bundle first and only
  /// resetting if that succeeds. Used by the recipient-side heal so a failed
  /// rebuild never strands the peer with a deleted session it cannot rebuild.
  Future<void> rebuildPeerSession(String peerId) {
    _onLog?.call(LogLevel.info, 'CryptoSessionAdapter.rebuildPeerSession');
    return _codec.rebuildPeerSession(peerId);
  }

  Future<bool> restartUnansweredSession(String peerId) => _codec.restartUnansweredSession(peerId);

  /// PRD-153D — proactively establish a session with [peerId] from an already
  /// fetched pre-key bundle (a sibling device's `signal_identities` entry).
  /// Idempotent: no-op if a session already exists. The app passes the raw
  /// base64 bundle fields; the crypto DTO stays inside the package.
  Future<void> ensureSessionWithBundle({
    required String peerId,
    required String identityKey,
    required String signedPreKey,
    required int signedPreKeyId,
    required String signedPreKeySignature,
    String? oneTimePreKey,
    int? oneTimePreKeyId,
    PeerDeviceBinding? binding,
    int? kyberPreKeyId,
    String? kyberPreKey,
    String? kyberPreKeySignature,
  }) {
    _onLog?.call(LogLevel.info, 'CryptoSessionAdapter.ensureSessionWithBundle');
    return _codec.ensureSessionWithBundle(
      peerId,
      RemotePreKeyData(
        publicIdentityKey: identityKey,
        publicSignedPreKey: signedPreKey,
        signedPreKeySignature: signedPreKeySignature,
        signedPreKeyId: signedPreKeyId,
        publicOneTimePreKey: oneTimePreKey,
        oneTimePreKeyId: oneTimePreKeyId,
        binding: binding,
        kyberPreKeyId: kyberPreKeyId,
        publicKyberPreKey: kyberPreKey,
        kyberPreKeySignature: kyberPreKeySignature,
      ),
    );
  }

  /// Removes a sibling device session, preserving its identity pin and decision.
  Future<void> removeSession(String peerId) {
    _onLog?.call(LogLevel.info, 'CryptoSessionAdapter.removeSession');
    return _codec.removeSession(peerId);
  }
}
