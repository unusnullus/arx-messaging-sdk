/// Why [SignalCodec.decode] refused to process a wire payload.
enum DecodeRejectionReason {
  emptyPayload,
  plaintextOnEncryptedType,
  malformedPlaintext,

  /// AM-5664: over the size limit once unpacked. The only one found after the
  /// decrypt. `SignalCodec.decodeStoring` leaves its key unused, `decode` doesn't.
  tooLarge,
}

/// Thrown when a wire payload is rejected by policy.
///
/// Distinct from [DecryptionFailure]: rejection is terminal and must not retry.
class EventDecodeRejected implements Exception {
  final DecodeRejectionReason reason;
  final String? eventType;

  const EventDecodeRejected({required this.reason, this.eventType});

  @override
  String toString() => 'EventDecodeRejected(reason: $reason, eventType: $eventType)';
}
