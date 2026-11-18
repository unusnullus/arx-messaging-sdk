/// Lifecycle status of an outbound event tracked by the pipe.
enum EventStatus {
  /// Persisted in the local queue, not yet picked up by the batcher.
  queued,

  /// Codec is encoding / encrypting the payload.
  encoding,

  /// Handed to the outbound transport; waiting for server confirmation.
  sending,

  /// Server confirmed receipt (batch response success).
  sent,

  /// Recipient acknowledged delivery.
  delivered,

  /// Final state for events that do not require ACK.
  deliveredNoAck,

  /// Terminal failure after exhausting retries.
  failed,

  /// Cancelled by the caller before sending.
  cancelled,
}

extension EventStatusX on EventStatus {
  /// Returns true when this status should no longer be tracked.
  bool get isTerminal =>
      this == EventStatus.delivered || this == EventStatus.deliveredNoAck || this == EventStatus.failed || this == EventStatus.cancelled;
}
