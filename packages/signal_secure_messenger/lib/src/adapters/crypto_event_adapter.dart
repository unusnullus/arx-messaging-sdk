import 'package:signal_crypto/signal_crypto.dart';

import '../types/secure_channel_event.dart';

/// Subscribes to the package's [CryptoEventStream] and re-emits
/// transport-agnostic [SecureChannelEvent]s.
///
/// The app never imports CryptoEvents directly — this adapter
/// bridges them to the public event type.
class CryptoEventAdapter {
  final CryptoEventStream _cryptoEventStream;

  CryptoEventAdapter({required CryptoEventStream cryptoEventStream}) : _cryptoEventStream = cryptoEventStream;

  /// Stream of transport-level events the UI may optionally display.
  Stream<SecureChannelEvent> onSecureChannelEvent() {
    return _cryptoEventStream.events.map((CryptoEvent event) {
      return switch (event) {
        PeerSecureChannelRefreshed(:final String peerId) => SecureChannelRefreshed(peerId: peerId),
        PeerSecureChannelReset(:final String peerId) => SecureChannelReset(peerId: peerId),
        PeerMissingKyberPreKey(:final String peerId) => SecureChannelMissingKyberPreKey(peerId: peerId),
        // PRD-235B Phase A — carry the opaque kind name so the host can record
        // `inbound_decrypt_fail{kind}` without importing the crypto enum.
        PeerSecureChannelDecryptFailed(:final String peerId, :final DecryptFailureKind kind) => SecureChannelDecryptFailed(
          peerId: peerId,
          kind: kind.name,
        ),
      };
    });
  }
}
