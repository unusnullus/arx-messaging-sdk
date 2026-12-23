/// How the inbound pipe should treat a decrypt failure surfaced by a codec,
/// WITHOUT the transport-agnostic pipe knowing the codec's concrete crypto
/// exception types. (PRD-235 IT-2a.)
///
/// A crypto codec (e.g. the app's Signal codec adapter) maps its own typed
/// failure into one of these classes and throws a [CodecDecryptFailure]; the
/// pipe routes on the class alone.
enum InboundRetryClass {
  /// The ciphertext may decode on a later attempt — e.g. a wrong-address lookup
  /// that resolves once the address is corrected. Retry with backoff, capped;
  /// on exhaustion it falls back to quarantine (never a hard delete).
  retryable,

  /// Not locally recoverable — e.g. the one-time prekey is already consumed, the
  /// session is unusable, or the peer's identity changed. Keep the ciphertext
  /// quarantined for visibility / content re-request; never blind-delete it.
  quarantine,

  /// A benign replay whose message key was already consumed — the plaintext was
  /// (almost certainly) already committed on the first delivery. Kept in IT-2a;
  /// IT-2b may hard-delete once a terminal-outcome ledger proves the original
  /// committed.
  duplicate,

  /// The codec cannot decide yet (AM-5073: the sender's identity is not yet
  /// verified, e.g. offline). Retry with backoff without spending the retry
  /// budget; quarantine only once the event is older than the quarantine TTL.
  deferred,
}

/// Thrown by a codec (via the app's crypto adapter) when a decrypt fails, so the
/// transport-agnostic pipe can classify the outcome without importing the crypto
/// layer. (PRD-235 IT-2a.)
class CodecDecryptFailure implements Exception {
  final InboundRetryClass retryClass;
  final String reason;

  /// PRD-241 §4.0 IT-0 — the cleartext group id when this is a GROUP (Sender-Key)
  /// decode failure, else null. The codec adapter reads it from the group frame
  /// (the id is cleartext) and forwards it here so the pipe can quarantine the
  /// hole in the right group and the app can send a `group_key_nack` to re-exchange
  /// the sender key. It is metadata only — the pipe still routes on [retryClass].
  final String? groupId;

  const CodecDecryptFailure({required this.retryClass, required this.reason, this.groupId});

  @override
  String toString() => 'CodecDecryptFailure(class: ${retryClass.name}, reason: $reason)';
}
