/// Implemented beside `SecureMessenger` by the messenger of `SecureMessengerDI` / `SecureMessengerFactory`; a host reaches
/// it with `messenger is UnansweredSessionRestart`.
abstract interface class UnansweredSessionRestart {
  /// Like `rebuildPeerSession`, but only when the session was started here and never answered. For a host whose peer asks
  /// for a new session.
  Future<void> restartUnansweredSession(String peerId);
}
