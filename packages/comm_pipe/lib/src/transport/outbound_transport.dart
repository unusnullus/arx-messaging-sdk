/// Single outbound event ready for the transport layer.
class OutboundEnvelope {
  final String eventId;

  /// Local row/tracker identity, excluded from the transport payload.
  final String? storedEventId;
  String get outboxId => storedEventId ?? eventId;
  final String type;
  final String recipientAddr;
  final String encodedPayload;
  final int timestamp;
  final Map<String, dynamic> metadata;

  /// Per-recipient sequence number for encrypted events, or `null`.
  final int? seqno;

  const OutboundEnvelope({
    required this.eventId,
    this.storedEventId,
    required this.type,
    required this.recipientAddr,
    required this.encodedPayload,
    required this.timestamp,
    this.metadata = const {},
    this.seqno,
  });
}

/// Server-reported disposition of an individual event in the batch response.
enum EventDisposition {
  /// Server accepted the event for delivery.
  accepted,

  /// Server explicitly rejected the event (terminal).
  rejected,

  /// AM-3697 — the transport did not put the event on the wire in this
  /// request because the batch body would have exceeded the size limit (or
  /// the server answered 413). Not an attempt: the event stays queued with
  /// its attempt count unchanged and goes out in a later, smaller batch.
  deferred,

  /// Server returned an unrecognised disposition value.
  unknown,
}

/// Per-event result parsed from the batch response `events` map.
class EventResult {
  final String eventId;
  final EventDisposition disposition;

  /// Server disposition preserved for callers, including unknown values.
  /// Null for local results. Diagnostic logs only quote recognised codes.
  final String? rawStatus;

  /// Optional server explanation. Treat this as untrusted text that may
  /// contain private data. Do not copy it verbatim to diagnostics.
  final String? reason;

  const EventResult({required this.eventId, required this.disposition, this.rawStatus, this.reason});
}

/// Per-recipient delivery result from the batch API.
class RecipientResult {
  final String recipientAddr;
  final bool isOnline;

  const RecipientResult({required this.recipientAddr, required this.isOnline});
}

/// Aggregated result of a batch send.
class BatchResult {
  /// Server timestamp from the response (milliseconds).
  final int serverTimestamp;

  /// Per-recipient delivery information.
  final List<RecipientResult> recipientResults;

  /// Per-event disposition parsed from the response `events` map.
  final List<EventResult> eventResults;

  /// `true` when the server accepted the batch.
  final bool success;

  /// Human-readable error if [success] is `false`.
  final String? error;

  /// Raw response data from the server (e.g. per-recipient online status map).
  final Map<String, dynamic>? responseData;

  const BatchResult({
    required this.serverTimestamp,
    required this.recipientResults,
    this.eventResults = const <EventResult>[],
    required this.success,
    this.error,
    this.responseData,
  });

  /// AM-3697 — events the transport held back for a later batch
  /// ([EventDisposition.deferred]). They were not sent, whatever [success]
  /// says about the rest of the batch.
  Set<String> get deferredEventIds => <String>{
    for (final EventResult r in eventResults)
      if (r.disposition == EventDisposition.deferred) r.eventId,
  };
}

/// Batch outbound transport interface (e.g. HTTP batch API).
abstract class OutboundTransport {
  /// Send a batch of encoded outbound envelopes and return the result.
  Future<BatchResult> sendBatch(List<OutboundEnvelope> events);
}
