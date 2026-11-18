import 'event_type.dart';

/// Universal wrapper around a communication event — used for both inbound
/// and outbound payloads.
class Envelope {
  /// Unique identifier for this event instance.
  final String id;

  /// The kind of event this envelope carries.
  final EventType type;

  /// Decoded / plaintext payload. The pipe never inspects the contents;
  /// domain interpretation is left to the subscriber.
  final Map<String, dynamic> payload;

  /// Registration ID of the sender (populated for inbound events).
  final String? sender;

  /// Registration IDs of the intended recipients (populated for outbound).
  final List<String> recipients;

  /// Server or local timestamp in milliseconds since epoch. Ties inside the
  /// same millisecond are broken by `seqno` when ordering pending inbound
  /// events (PRD-CP-34).
  final int timestamp;

  /// Optional transport-level metadata (chatId, isGroup, isSecret, etc.).
  final Map<String, dynamic> metadata;

  /// AM-2066 — true when the pipe is holding this event's inbound row open,
  /// waiting for the subscriber to confirm it durably committed the content.
  ///
  /// The retain decision is made ONCE, at dispatch, and carried here. Before
  /// this, the pipe decided whether to keep the row and the subscriber
  /// separately re-derived whether to confirm it, both reading a live remote
  /// flag — so a flip in the window between them orphaned the row: kept by the
  /// pipe, never confirmed by the app, replayed at every launch until the
  /// store's requeue cap quarantined it as `failed`. One decision, carried,
  /// cannot disagree with itself.
  ///
  /// Always false for outbound envelopes.
  final bool awaitsDurableCommit;

  Envelope({
    required this.id,
    required this.type,
    required this.payload,
    this.sender,
    this.recipients = const [],
    required this.timestamp,
    this.metadata = const {},
    this.awaitsDurableCommit = false,
  });

  @override
  String toString() =>
      'Envelope(id: $id, type: $type, sender: $sender, '
      'recipients: $recipients, timestamp: $timestamp)';
}
