/// Why [SignalCodec.decode] refused to process a wire payload.
enum DecodeRejectionReason { emptyPayload, plaintextOnEncryptedType, malformedPlaintext }

/// Thrown when a wire payload is rejected before decryption (policy violation).
///
/// Distinct from [DecryptionFailure]: rejection is terminal and must not retry.
class EventDecodeRejected implements Exception {
  final DecodeRejectionReason reason;
  final String? eventType;

  const EventDecodeRejected({required this.reason, this.eventType});

  @override
  String toString() => 'EventDecodeRejected(reason: $reason, eventType: $eventType)';
}
