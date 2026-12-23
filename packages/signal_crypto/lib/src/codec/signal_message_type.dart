/// Wire type of a Signal Protocol message.
///
/// Determined before decryption so the correct deserialization path is used.
enum SignalMessageType {
  /// Standard ratchet message — both parties have an established session.
  signal,

  /// Initial key exchange message (PQXDH) — sender built a new session.
  /// Receiving this automatically resets the ratchet (normal operation).
  preKey,
}
