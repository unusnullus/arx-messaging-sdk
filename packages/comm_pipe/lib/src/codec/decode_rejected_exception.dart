/// Why an [EventCodec] refused to decode a wire payload.
enum DecodeRejectionReason { emptyPayload, plaintextOnEncryptedType, malformedPlaintext }

/// Codec-level rejection — terminal, must not be retried by the inbound pipe.
///
/// Thrown by codec implementations (e.g. Signal via [SignalEventCodec] adapter)
/// when policy forbids accepting the wire shape. The inbound pipe logs at warn
/// and drops the event without requeue.
class DecodeRejectedException implements Exception {
  final DecodeRejectionReason reason;
  final String? eventType;

  const DecodeRejectedException({required this.reason, this.eventType});

  @override
  String toString() => 'DecodeRejectedException(reason: $reason, eventType: $eventType)';
}
