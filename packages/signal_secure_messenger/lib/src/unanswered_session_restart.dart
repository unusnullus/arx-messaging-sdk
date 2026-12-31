/// Implemented beside `SecureMessenger` by the messenger of `SecureMessengerDI` / `SecureMessengerFactory`; a host reaches
/// it with `messenger is UnansweredSessionRestart`.
abstract interface class UnansweredSessionRestart {
  /// Like `rebuildPeerSession`, but only when the session was started here and never answered. For a host whose peer asks
  /// for a new session. False when there was nothing to start again.
  ///
  /// After ten seconds it throws, but the new session may still come later, with its `SecureChannelReset`.
  Future<bool> restartUnansweredSession(String peerId);
}
