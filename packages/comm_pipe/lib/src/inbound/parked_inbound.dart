import '../codec/event_codec.dart';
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

  /// How often it was handed over again and the process ended without an answer.
  final int redeliveries;

  /// AM-5301 — whether the host has shown the hole of this one, which it could
  /// not save yet.
  final bool isHoleShown;

  /// When it was parked, in milliseconds; 0 for an entry not read from a store.
  final int parkedAt;

  /// AM-5301 — false for one the store has and cannot read, which has no
  /// [payload].
  final bool isReadable;

  /// AM-5301 — what has to be in the store for this one to be parked.
  final ParkedInboundOrigin origin;

  const ParkedInboundEntry({
    required this.eventId,
    required this.eventName,
    required this.senderAddr,
    required this.timestamp,
    required this.payload,
    required this.awaitsDurableCommit,
    this.redeliveries = 0,
    this.isHoleShown = false,
    this.parkedAt = 0,
    this.isReadable = true,
    this.origin = ParkedInboundOrigin.host,
    this.cleartextChatId,
    this.parkSeq = 0,
  });
}

/// AM-5301 — where a [ParkedInboundEntry] comes from.
enum ParkedInboundOrigin {
  /// Its inbound row, which it replaces. Without that the store was cleared
  /// meanwhile, and nothing may come back.
  row,

  /// It is parked already and the host gives it back: only its
  /// [ParkedInboundEntry.redeliveries] start again. Without its entry it was
  /// settled meanwhile.
  parked,

  /// The host had it alone.
  host,
}

/// AM-3856 — optional store capability: keep decoded envelopes across a stop.
///
/// AM-5301 — also how durable content survives an end of the process: a codec
/// that uses up a one-time key has its payload parked before that key is settled
/// ([StoringEventCodec]), if the host lets it be kept.
///
/// Lifecycle of one entry:
///   1. [parkDecodedInbound] writes it, and in the same transaction deletes its
///      inbound row (so `requeueInFlight` never re-decodes it) and records its
///      id in the dedup ledger (so a server redelivery of the same ciphertext is
///      dropped at ingest; the parked copy is now the durable one);
///   2. the pipe redelivers it, from the stored payload, once per session;
///   3. the host's commit confirmation (`markCommitted`) deletes it, or, for an
///      entry nothing confirms, the pipe deletes it one pass after redelivery;
///   4. one the host cannot save is deleted as well, once its hole is shown.
/// An event with the id of a parked one is never taken in, also when the dedup
/// ledger has forgotten it.
abstract interface class DecodedInboundParkingStore {
  /// Parks [entries] atomically, each as its [ParkedInboundEntry.origin] allows.
  /// The order is that of [entries], among what is parked already.
  /// An entry already parked keeps its first copy, and its
  /// [ParkedInboundEntry.redeliveries] start again at zero: the host was alive
  /// to give it back. Nothing is parked when the store was cleared since the
  /// call.
  /// Each entry takes the `into` chat id from its inbound row, when it has one.
  /// Returns how many entries are parked after the call.
  Future<int> parkDecodedInbound(List<ParkedInboundEntry> entries);

  /// Parked entries in the order they were parked, oldest first, from after
  /// [afterParkSeq] (a page's last [ParkedInboundEntry.parkSeq]). One that
  /// cannot be read is among them, not [ParkedInboundEntry.isReadable].
  Future<List<ParkedInboundEntry>> getParkedInbound({int limit = 100, int afterParkSeq = 0});

  /// [eventId]'s parked entry, or null.
  Future<ParkedInboundEntry?> getParkedInboundById(String eventId);

  /// Counts one more redelivery of [eventId].
  Future<void> markParkedRedelivered(String eventId);

  /// AM-5301 — the host answered that it could not save [eventId] yet: its
  /// [ParkedInboundEntry.redeliveries] start again at zero.
  Future<void> markParkedAnswered(String eventId);

  /// AM-5301 — marks [eventId]'s hole as shown. Returns whether this call did
  /// it: not if it was, nor if the entry is gone.
  Future<bool> markParkedHoleShown(String eventId);

  /// Removes [eventId]'s parked entry, if any.
  Future<void> deleteParked(String eventId);
}

/// AM-5356 — a store that can name every inbound event it still has something of.
abstract interface class HeldInboundStore {
  /// Their ids, whatever state they are in. A host that forgets after a while what it took has to remember these: the pipe asks about
  /// each before it opens it, however old it is.
  Future<Set<String>> heldInboundIds();
}

/// AM-3856 — optional facade capability: park the envelopes a host was handed
/// and has not handled, while the event store is still open. See
/// [DecodedInboundParkingStore].
abstract interface class DecodedInboundParking {
  /// Parks [envelopes]; returns how many are parked. Never throws: an envelope
  /// it could not park is logged and counted out. This writes down what the
  /// host gives, also what `mayKeepDecoded` refused: its key is used up, and
  /// without this it would be gone.
  Future<int> parkDecodedInbound(List<Envelope> envelopes);
}

/// AM-5301 — optional facade capability: a third answer besides
/// `confirmInboundCommitted` and `confirmInboundFailed`, for an envelope that is
/// `Envelope.isKept`. A committed one is gone, also when the host never wants
/// it, and so is a failed one once its hole is shown.
abstract interface class KeptInboundRetry {
  /// The host could not save [eventId] now and may be able to later, on a full
  /// disk above all. Its hole shows at once, and the envelope is handed over
  /// again at every start of the process, with `Envelope.isRetry`, for a week
  /// after it came. Returns false when nothing is kept of it: then the host
  /// reports it as failed. Never throws.
  Future<bool> retryKeptInbound(String eventId, String reason);
}

/// Parking store that can count a try only for the redelivery count the caller read.
abstract interface class ConditionalParkedRedeliveryStore implements DecodedInboundParkingStore {
  Future<bool> countParkedRedelivery(String eventId, {required int expectedRedeliveries});

  Future<bool> deleteParkedAtCount(String eventId, {required int expectedRedeliveries});
}
