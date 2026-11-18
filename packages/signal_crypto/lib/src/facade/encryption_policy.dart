/// Determines which event types skip encryption.
///
/// Configured once at construction. Plaintext event types are transmitted
/// compressed but not encrypted (e.g., seen_message, chat_typing).
///
/// The caller is responsible for providing the correct set of plaintext
/// wire values — typically derived from `EventType.notencrypted` at the
/// integration layer.
class EncryptionPolicy {
  final Set<String> plaintextEventTypes;

  const EncryptionPolicy({required this.plaintextEventTypes});

  /// Returns true if this event type should be encrypted.
  bool shouldEncrypt(String eventTypeWireValue) => !plaintextEventTypes.contains(eventTypeWireValue);
}
