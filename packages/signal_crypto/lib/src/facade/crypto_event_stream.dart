import 'decrypt_failure_kind.dart';

export 'decrypt_failure_kind.dart';

/// Observable stream of crypto-layer events.
///
/// Consumed by CryptoEventAdapter in the adapter layer, which bridges
/// these events to app-facing SecureChannelEvent types.
abstract class CryptoEventStream {
  /// Stream of crypto events emitted by the codec/session layer.
  Stream<CryptoEvent> get events;
}

/// Sink for emitting crypto events from internal codec/session code.
abstract class CryptoEventSink {
  /// Adds a [CryptoEvent] to the stream.
  void add(CryptoEvent event);
}

/// Internal crypto-layer events.
///
/// No "SessionRepaired", "SessionBroken", or "SessionExpired" events —
/// sessions are never broken. The Double Ratchet is self-healing.
sealed class CryptoEvent {
  const CryptoEvent();
}

/// The secure channel with a peer was refreshed because a
/// PreKeySignalMessage was received (peer re-established it).
/// This is normal operation — not an error.
class PeerSecureChannelRefreshed extends CryptoEvent {
  final String peerId;
  const PeerSecureChannelRefreshed(this.peerId);
}

/// The secure channel with a peer was reset because the server
/// signaled that the peer re-registered or restored their account.
class PeerSecureChannelReset extends CryptoEvent {
  final String peerId;
  const PeerSecureChannelReset(this.peerId);
}

/// No session could be started with a peer because it publishes no Kyber
/// prekey (AM-5076): nothing can be sent to it until it updates its app.
/// Emitted on every send refused for this reason.
class PeerMissingKyberPreKey extends CryptoEvent {
  final String peerId;
  const PeerMissingKyberPreKey(this.peerId);
}

/// Terminal decryption failure for a peer's inbound ciphertext.
///
/// Emitted when both the [SignalMessage] and [PreKeySignalMessage] paths
/// fail, or when the [SignalMessage] path fails with a non-recoverable error
/// other than [DuplicateMessageException]. Consumed by the host heal service
/// (PRD-203) to trigger session reset + heal-ping.
class PeerSecureChannelDecryptFailed extends CryptoEvent {
  final String peerId;

  /// Typed classification of the failure (PRD-235 IT-0). Defaults to
  /// [DecryptFailureKind.other] for call sites that have not classified.
  final DecryptFailureKind kind;

  const PeerSecureChannelDecryptFailed(this.peerId, {this.kind = DecryptFailureKind.other});
}
