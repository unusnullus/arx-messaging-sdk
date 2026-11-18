import '../types/envelope.dart';

/// AM-3856 — one inbound event the pipe decoded and dispatched, which the host
/// had not handled yet when it had to stop, kept with its DECODED payload.
///
/// A dispatched envelope cannot be decoded again: the Signal ratchet advanced
/// when the pipe decoded it, so a re-decode of its ciphertext raises a
/// duplicate and the content is gone. Parking keeps what the host was handed
/// instead, and the pipe hands exactly that over again later, never through a
/// codec.
///
/// [payload] is plaintext. It lives in the account's own local event store,
/// the same file and the same protection as the inbound rows, and only until
/// the host settles it (see [DecodedInboundParkingStore]).
final class ParkedInboundEntry {
  final String eventId;
  final String eventName;
  final String? senderAddr;
  final int timestamp;
  final Map<String, dynamic> payload;

  /// The wire `into` chat id the inbound row carried, if any, so a parked
  /// envelope that later fails to commit surfaces its hole in the right chat
  /// (PRD-261 IT-3), as the inbound row would have.
  final String? cleartextChatId;

  /// The store's order of this entry; 0 for an entry not read from a store.
  final int parkSeq;

  /// The dispatch-time retain decision the envelope carried
  /// (`Envelope.awaitsDurableCommit`), so the host confirms exactly what it
  /// would have confirmed the first time.
  final bool awaitsDurableCommit;

  /// How many times the pipe has handed this entry over again.
  final int redeliveries;

  const ParkedInboundEntry({
    required this.eventId,
    required this.eventName,
    required this.senderAddr,
    required this.timestamp,
    required this.payload,
    required this.awaitsDurableCommit,
    this.redeliveries = 0,
    this.cleartextChatId,
    this.parkSeq = 0,
  });
}

/// AM-3856 — optional store capability: keep decoded envelopes across a stop.
///
/// Lifecycle of one entry:
///   1. [parkDecodedInbound] writes it, and in the same transaction deletes its
///      inbound row (so `requeueInFlight` never re-decodes it) and records its
///      id in the dedup ledger (so a server redelivery of the same ciphertext is
///      dropped at ingest; the parked copy is now the durable one);
///   2. the pipe redelivers it, from the stored payload, once per session;
///   3. the host's commit confirmation (`markCommitted`) deletes it, or, for an
///      entry nothing confirms, the pipe deletes it one pass after redelivery.
abstract interface class DecodedInboundParkingStore {
  /// Parks [entries] atomically. An entry already parked keeps its first copy.
  /// Each entry takes the `into` chat id from its inbound row, when it has one.
  /// Returns how many entries are parked after the call.
  Future<int> parkDecodedInbound(List<ParkedInboundEntry> entries);

  /// Parked entries in the order they were parked, oldest first, from after
  /// [afterParkSeq] (a page's last [ParkedInboundEntry.parkSeq]).
  Future<List<ParkedInboundEntry>> getParkedInbound({int limit = 100, int afterParkSeq = 0});

  /// [eventId]'s parked entry, or null.
  Future<ParkedInboundEntry?> getParkedInboundById(String eventId);

  /// Counts one more redelivery of [eventId].
  Future<void> markParkedRedelivered(String eventId);

  /// Removes [eventId]'s parked entry, if any.
  Future<void> deleteParked(String eventId);
}

/// AM-3856 — optional facade capability: park the envelopes a host was handed
/// and has not handled, while the event store is still open. See
/// [DecodedInboundParkingStore].
abstract interface class DecodedInboundParking {
  /// Parks [envelopes]; returns how many are parked. Never throws: an envelope
  /// it could not park is logged and counted out.
  Future<int> parkDecodedInbound(List<Envelope> envelopes);
}
