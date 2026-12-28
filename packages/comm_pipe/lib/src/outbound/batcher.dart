import '../store/event_store.dart';
import '../transport/outbound_transport.dart';
import 'send_options.dart';
import 'recipient_delivery.dart';

/// PRD-CP-42 — hard upper bound on the number of events
/// `/api/v3/batch` accepts in a single request. Used as both the
/// default for `HttpBatchOutboundTransportConfig.maxEventsPerBatch`
/// and the upper bound enforced by [BatchConfig].
const int kBatchApiMaxEvents = 150;

/// PRD-CP-42 — hard upper bound on the character length of each
/// event's `payload` field that `/api/v3/batch` accepts. Length is
/// measured using Dart `String.length` (UTF-16 code units), matching
/// what the JSON encoder emits between the surrounding quote chars.
const int kBatchApiMaxInnerPayloadChars = 16000;

/// PRD-151E §6.7.3 — batch nodes whose events may carry a larger `payload`
/// than [kBatchApiMaxInnerPayloadChars], measured the same way. The server
/// holds each node to the same cap. Every node not listed keeps the global
/// one.
///
/// `sync.secure_items` (`secure_items_sync`): one part of a snapshot of the
/// account's passwords and two-factor accounts, sent to the account's own
/// devices only. The app sizes its parts so one fits this cap through the
/// whole codec stack.
///
/// `sync.ai_history` (`ai_history_sync`, AM-5492, PRD-319D): one part of the
/// ARX AI conversation, sent to the account's own devices only and sized the
/// same way.
///
/// AM-4538 (PRD-330A §6.1) — group calls. The app admits a body of up to 32 KiB
/// in a ring (`calls.group.ring`) and 16 KiB in a signal (`calls.group.signal`);
/// base64 of that plus the envelope needs 44 716 and 22 872 characters. The caps
/// leave room above those floors. A ring cancel (`calls.group.ring_cancel`, a
/// body of up to 4 KiB, 6 488 characters) fits the global cap and has no entry.
/// batch-ingest holds the same two nodes to the same numbers.
///
/// AM-5007 (PRD-336 §9.3): the 1:1 call nodes that carry an SDP or a candidate list
/// (`calls.e2e.offer`, `.accept`, `.renegotiate`, `.candidates`) sit at 49152 as the group ring does.
/// A Signal-encrypted, base64 payload is about a third larger than the plaintext one, and today's 1:1
/// nodes sit at the 16000 default. The other `calls.e2e` nodes carry a small body and keep the default.
const Map<String, int> kBatchApiMaxInnerPayloadCharsByNode = <String, int>{
  'sync.secure_items': 65536,
  'sync.ai_history': 65536,
  'calls.group.ring': 49152,
  'calls.group.signal': 24576,
  'calls.e2e.offer': 49152,
  'calls.e2e.accept': 49152,
  'calls.e2e.renegotiate': 49152,
  'calls.e2e.candidates': 49152,
};

/// The `payload` cap of an event placed under [batchNode]: its entry in
/// [kBatchApiMaxInnerPayloadCharsByNode], else [kBatchApiMaxInnerPayloadChars].
int batchApiMaxInnerPayloadCharsFor(String batchNode) => kBatchApiMaxInnerPayloadCharsByNode[batchNode] ?? kBatchApiMaxInnerPayloadChars;

/// AM-3697 — upper bound on the UTF-8 size of the whole `/api/v3/batch`
/// request body. edge-gateway answers 413 above it. A full legal batch
/// ([kBatchApiMaxEvents] × [kBatchApiMaxInnerPayloadChars] of ASCII) is
/// about 2.4 MB, so the limit only bites for non-ASCII payloads or if the
/// per-event caps grow.
///
/// PRD-151E — the caps of [kBatchApiMaxInnerPayloadCharsByNode] are such a
/// growth: 16 `sync.secure_items` events of 64 KiB already fill 1 MiB, the
/// edge-gateway's body limit, well below this value. A body the server
/// refuses with 413 halves this limit for the rest of the transport's life,
/// and the events that do not fit are deferred to the next batch, so a
/// burst of snapshot parts drains over several batches.
const int kBatchApiMaxBodyBytes = 4 * 1024 * 1024;

/// Configuration for how a batch is assembled from the outbound queue.
class BatchConfig {
  /// Maximum number of events in a single batch.
  ///
  /// Hard-bounded above by [kBatchApiMaxEvents] (PRD-CP-42) so the
  /// `Batcher` can never produce a batch the `/api/v3/batch` endpoint
  /// would reject as oversized.
  final int maxBatchSize;

  /// Cooldown before retrying an event that has already been attempted.
  final Duration retryCooldown;

  /// Maximum number of send attempts per outbound entry. When an entry's
  /// `send_attempts` counter reaches this value the entry is considered
  /// permanently failed: it is removed from the store and its ticket
  /// transitions to [EventStatus.failed] without further retries. A hang-up
  /// or a decline has [kCallEndQuickRetries] more (AM-5418).
  ///
  /// Must be `>= 1`. The factory throws [ArgumentError] for `0` because
  /// "zero attempts" means "send is impossible" — that should be loud,
  /// not silent.
  final int maxAttempts;

  const BatchConfig({this.maxBatchSize = 100, this.retryCooldown = const Duration(seconds: 60), this.maxAttempts = 5})
    : assert(maxAttempts >= 1, 'maxAttempts must be >= 1'),
      assert(maxBatchSize >= 1, 'maxBatchSize must be >= 1'),
      assert(maxBatchSize <= kBatchApiMaxEvents, 'maxBatchSize must be <= kBatchApiMaxEvents');

  /// Validating factory for runtime values (e.g. wired from
  /// [RetryPolicy.maxAttempts] which is not a compile-time constant at
  /// the call site).
  factory BatchConfig.checked({int maxBatchSize = 100, Duration retryCooldown = const Duration(seconds: 60), int maxAttempts = 5}) {
    if (maxAttempts < 1) {
      throw ArgumentError.value(maxAttempts, 'maxAttempts', 'must be >= 1');
    }
    if (maxBatchSize < 1) {
      throw ArgumentError.value(maxBatchSize, 'maxBatchSize', 'must be >= 1');
    }
    if (maxBatchSize > kBatchApiMaxEvents) {
      throw ArgumentError.value(maxBatchSize, 'maxBatchSize', 'must be <= $kBatchApiMaxEvents');
    }
    return BatchConfig(maxBatchSize: maxBatchSize, retryCooldown: retryCooldown, maxAttempts: maxAttempts);
  }
}

/// Assembles the next batch of [OutboundEnvelope]s from the [EventStore],
/// respecting its tier ordering and the retry cooldown.
///
/// The order and the cooldown are the store's, decided by WIRE TYPE, not by
/// [Priority] (AM-2559 — this doc used to describe a priority ordering that no
/// store implemented): call signaling first and never cooled down, then
/// `message_reaction`, also never cooled down, then everything else, which
/// waits [BatchConfig.retryCooldown] after a failed attempt (a hang-up or a
/// decline only 5 seconds before its [kCallEndQuickRetries], AM-5418). One cooldown, not one
/// per priority. See [EventStore.dequeueReady].
class Batcher {
  final EventStore _store;
  final BatchConfig config;

  Batcher({required EventStore store, this.config = const BatchConfig()}) : _store = store;

  /// Pull the next batch of ready entries from the store and map them
  /// to transport-level [OutboundEnvelope]s.
  Future<List<OutboundEnvelope>> buildBatch({Set<String> excluding = const <String>{}}) async {
    final entries = await _store.dequeueReady(
      limit: config.maxBatchSize,
      cooldown: config.retryCooldown,
      maxAttempts: config.maxAttempts,
      excluding: excluding,
    );

    final Set<String> wireIds = <String>{};
    final List<OutboundEnvelope> batch = <OutboundEnvelope>[];
    for (final OutboundEntry entry in entries) {
      final String wireId = entry.logicalEventId ?? entry.eventId;
      if (entry.logicalEventId != null &&
          (!entry.type.recipientScopedId ||
              !isCanonicalLogicalEventId(wireId) ||
              entry.eventId != recipientDeliveryStorageId(wireId, entry.recipientAddr))) {
        throw StateError('Invalid persisted recipient-scoped delivery');
      }
      // The batch response is UUID -> disposition, not (UUID, recipient).
      // Serialize explicitly shared copies, preserving ordinary fanout rows.
      if (entry.logicalEventId != null && !wireIds.add(wireId)) continue;
      batch.add(
        OutboundEnvelope(
          eventId: wireId,
          storedEventId: entry.logicalEventId == null ? null : entry.eventId,
          type: entry.type.wireValue,
          recipientAddr: entry.recipientAddr,
          encodedPayload: entry.encodedPayload,
          timestamp: entry.createdAt,
          metadata: entry.metadata,
          seqno: entry.seqno,
        ),
      );
    }
    return batch;
  }
}
