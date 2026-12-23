/// Transport-level events the UI may optionally display.
///
/// Emitted by [SecureMessenger.onSecureChannelEvent] and bridged from
/// the internal crypto event stream. No app action is required — the
/// transport layer handles everything automatically.
sealed class SecureChannelEvent {
  final String peerId;
  const SecureChannelEvent({required this.peerId});
}

/// The secure channel with a peer was refreshed.
///
/// This happens when the peer re-established the channel (sent a
/// PreKeySignalMessage). Normal operation — future messages use the
/// new channel automatically.
class SecureChannelRefreshed extends SecureChannelEvent {
  const SecureChannelRefreshed({required super.peerId});
}

/// The secure channel with a peer was reset.
///
/// This happens when the server signals that the peer re-registered
/// or restored their account (new identity keys). The next message
/// to this peer will auto-establish a fresh channel.
class SecureChannelReset extends SecureChannelEvent {
  const SecureChannelReset({required super.peerId});
}

/// Nothing can be sent to the peer until it updates its app: it publishes no
/// Kyber prekey, so no session can be started (AM-5076). Emitted on every send
/// refused for this reason; the recipient's ticket also ends as failed.
class SecureChannelMissingKyberPreKey extends SecureChannelEvent {
  const SecureChannelMissingKyberPreKey({required super.peerId});
}

/// Terminal decryption failure for a peer's inbound ciphertext.
///
/// The host may react by resetting the local session and sending a
/// heal-ping (PRD-203). Not emitted for benign duplicate redeliveries.
class SecureChannelDecryptFailed extends SecureChannelEvent {
  /// PRD-235B Phase A — the opaque decrypt-failure classification name
  /// (`missingPreKey` / `noSession` / `malformed` / …) so the host can record
  /// `inbound_decrypt_fail{kind}` observability without importing crypto types.
  /// Null when the event was synthesised without a classification (e.g. a
  /// reconnect-driven heal retry).
  final String? kind;

  const SecureChannelDecryptFailed({required super.peerId, this.kind});
}
