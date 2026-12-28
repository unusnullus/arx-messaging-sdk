import '../outbound/send_options.dart';
import '../types/event_status.dart';
import '../types/event_type.dart';
import '../types/inbound_entry_status.dart';

/// A hang-up or a decline: until it arrives, the other phone rings or shows the call (AM-5418).
const Set<String> kCallEndTypes = <String>{'end_call', 'reject_call', 'call_e2e_end', 'call_e2e_reject'};

/// How many retries, each a few seconds after the failed attempt, one of [kCallEndTypes] gets on top of the usual attempts.
const int kCallEndQuickRetries = 2;

/// Persisted outbound queue entry.
class OutboundEntry {
  /// Group ID shared across recipients from the same send call.
  final String groupId;
  final String eventId;

  /// Shared logical wire UUID; [eventId] remains the unique local row key.
  /// Null preserves the ordinary first-write-wins contract.
  final String? logicalEventId;
  final EventType type;
  final String recipientAddr;
  final String encodedPayload;
  final int createdAt;
  final EventStatus status;
  final Priority priority;
  final int sendAttempts;

  /// Server timestamp of the successful submission, set by the pipe together
  /// with [EventStatus.sent]. `null` until then.
  final int? sentAt;

  /// AM-2559 — when the pipe last recorded a FAILED attempt for this row, as
  /// ms since epoch on the store clock: stamped by
  /// [EventStore.incrementSendAttempts], which the pipe calls once `sendBatch`
  /// has failed or timed out, so up to the transport timeout after the row was
  /// handed over. A successful submission writes [sentAt] and does not touch
  /// this: a row that failed once and then went out keeps both stamps, and
  /// `null` means "never failed", not "never attempted".
  /// [EventStore.dequeueReady]'s cooldown runs from whichever of the two is
  /// set, the later one when both are.
  final int? lastAttemptAt;
  final Map<String, dynamic> metadata;

  /// Per-recipient sequence number for encrypted events.
  /// `null` for non-encrypted events or pre-migration rows.
  final int? seqno;

  /// Optional idempotency key for replace-by-key enqueue (last-write-wins).
  /// `null` for rows that always append (default / pre-migration).
  final String? replaceKey;

  const OutboundEntry({
    this.groupId = '',
    required this.eventId,
    this.logicalEventId,
    required this.type,
    required this.recipientAddr,
    required this.encodedPayload,
    required this.createdAt,
    this.status = EventStatus.queued,
    this.priority = Priority.normal,
    this.sendAttempts = 0,
    this.sentAt,
    this.lastAttemptAt,
    this.metadata = const {},
    this.seqno,
    this.replaceKey,
  });

  OutboundEntry copyWith({
    String? groupId,
    EventStatus? status,
    int? sendAttempts,
    int? sentAt,
    int? lastAttemptAt,
    String? encodedPayload,
  }) => OutboundEntry(
    groupId: groupId ?? this.groupId,
    eventId: eventId,
    logicalEventId: logicalEventId,
    type: type,
    recipientAddr: recipientAddr,
    encodedPayload: encodedPayload ?? this.encodedPayload,
    createdAt: createdAt,
    status: status ?? this.status,
    priority: priority,
    sendAttempts: sendAttempts ?? this.sendAttempts,
    sentAt: sentAt ?? this.sentAt,
    lastAttemptAt: lastAttemptAt ?? this.lastAttemptAt,
    metadata: metadata,
    seqno: seqno,
    replaceKey: replaceKey,
  );
}

/// Persisted inbound queue entry (pre-decode).
class InboundEntry {
  final String eventId;
  final String eventName;
  final String rawData;
  final String senderAddr;
  final int timestamp;
  final InboundEntryStatus status;
  final bool isBusy;

  /// Per-sender sequence number from the wire payload.
  /// `null` for non-encrypted events or legacy senders without seqno support.
  final int? seqno;

  /// PRD-235 IT-2a — number of failed decode/decrypt attempts so far. Drives
  /// the retry cap before a row is quarantined.
  final int attempts;

  /// PRD-235 IT-2a — earliest time (ms since epoch) this row may be re-selected
  /// for a retry. `null` for a first-time or non-retry row.
  final int? nextAttemptAt;

  /// PRD-235 IT-2a — last decode/decrypt error breadcrumb (diagnostics).
  final String? lastError;

  /// AM-1310 — opaque wire routing hint (the app's `encryption_type`), carried
  /// so the injected codec can route group (Sender-Key) vs pairwise on this
  /// authoritative field instead of only the in-band frame byte. comm_pipe never
  /// interprets it. Null for legacy rows / senders that do not stamp it.
  final String? encryptionType;

  /// PRD-261 IT-3 — cleartext destination chat id (the app's `into` sibling
  /// field), carried so a decrypt FAILURE can be routed to the right chat even
  /// though the payload (and its in-frame group id) is opaque. Persisted (a
  /// nullable column) so it survives a cross-restart requeue. comm_pipe never
  /// interprets it. Null for legacy rows / senders that do not stamp it.
  final String? cleartextChatId;

  const InboundEntry({
    required this.eventId,
    required this.eventName,
    required this.rawData,
    required this.senderAddr,
    required this.timestamp,
    this.status = InboundEntryStatus.pending,
    this.isBusy = false,
    this.seqno,
    this.attempts = 0,
    this.nextAttemptAt,
    this.lastError,
    this.encryptionType,
    this.cleartextChatId,
  });
}

/// Persistence interface for the pipe's outbound and inbound queues, the
/// per-peer seqno counters and the dedup ledger.
///
/// Backends: `EventStoreSqlite` (comm_pipe, native sqlite3 — the app's
/// `cp_*` tables), the ARX Web store (SQLite-WASM over IndexedDB, same SQL)
/// and the web diagnostics' volatile store. Every backend passes the
/// behaviour contract in `test/store/event_store_contract.dart`, which is the
/// executable form of the documentation on each member below: where this
/// file says "pinned", a contract case fails a backend that does otherwise.
///
/// Two outbound states are persisted — PENDING (ready, subject to the cooldown
/// and the attempt cap) and SUBMITTED (sent, awaiting an ACK, never ready
/// again) — and terminal outcomes are expressed by deleting the row
/// ([removeCompleted]), not by a stored status.
abstract class EventStore {
  // ── Outbound ──────────────────────────────────────────────────────

  /// Insert a new outbound entry into the queue.
  ///
  /// `eventId` identifies the row: a second enqueue with an id that is already
  /// stored is ignored, and the first write wins — the same first-write-wins
  /// rule [storeInbound] has (AM-2559, pinned). Callers mint a fresh id per
  /// logical send; replace-by-key re-sends arrive under new ids.
  Future<void> enqueue(OutboundEntry entry);

  /// Return PENDING entries ready for the next batch.
  ///
  /// **Cooldown.** A row that has been attempted — [OutboundEntry.lastAttemptAt]
  /// stamped by [incrementSendAttempts] after a failed send, or a `sentAt` —
  /// is held back until [cooldown] has elapsed since that time on the store
  /// clock (AM-2559; before it, cooldown read `sentAt` alone, which the pipe
  /// writes only on success, so a failed send was retried on the very next
  /// tick and burned its whole attempt budget in seconds). The boundary is
  /// inclusive: a row attempted exactly `cooldown` ago is ready.
  ///
  /// **Tiers.** Rows are returned in three tiers, oldest first within each:
  /// the call-signaling wire types first (`incoming_call`, `accepted_call`,
  /// `renegotiate_call`, `call_candidate_add`, and since AM-5007 the encrypted
  /// `call_e2e_offer`, `call_e2e_accept`, `call_e2e_renegotiate`,
  /// `call_e2e_keepalive`, `call_e2e_candidates` — not `end_call`, nor any
  /// `call_e2e_reject` / `call_e2e_end` / `call_e2e_recording_*`), then
  /// `message_reaction`, then everything else. The first two tiers are EXEMPT from the cooldown — call signaling
  /// is time-critical, and a reaction is cheap and idempotent — and only the
  /// third tier waits. In it a hang-up or a decline ([kCallEndTypes]) waits only
  /// 5 seconds after its first and after its second failed attempt, or [cooldown]
  /// if that is shorter, and the whole [cooldown] from the third on (AM-5418). [OutboundEntry.priority] is stored and round-tripped
  /// but is NOT an ordering input: the tier is decided by the wire type, so a
  /// `Priority.high` message still queues behind a `Priority.low` call (pinned;
  /// `Batcher`'s doc used to describe a priority ordering that never existed).
  ///
  /// When [maxAttempts] is non-null, entries whose `send_attempts` counter
  /// has reached or exceeded it are skipped, tiers included; a hang-up or a
  /// decline has [kCallEndQuickRetries] more (AM-5418). `null` preserves
  /// legacy "no upper bound" behaviour. A non-positive [limit] returns nothing.
  ///
  /// Rows whose [OutboundEntry.eventId] is in [excluding] (the ones a transport
  /// holds) are not returned in any tier and take none of the [limit].
  Future<List<OutboundEntry>> dequeueReady({
    int limit = 100,
    Duration cooldown = const Duration(seconds: 60),
    int? maxAttempts,
    Set<String> excluding = const <String>{},
  });

  /// Update the status of a single outbound entry; [sentAt] and
  /// [sendAttempts] overwrite their columns only when given.
  ///
  /// Only two states are persisted. `sent`, `delivered` and `deliveredNoAck`
  /// store SUBMITTED, after which the row is never ready again. EVERY other
  /// status — `queued`, `encoding`, `sending`, and also `failed` and
  /// `cancelled` — stores PENDING, so a row updated to `failed` or `cancelled`
  /// is ready for the next batch (pinned, AM-2559). A terminal outcome is
  /// therefore expressed by [removeCompleted], which is what the pipe does;
  /// nothing in the pipe passes `failed` or `cancelled` here. An unknown id
  /// completes and creates nothing.
  Future<void> updateOutboundStatus(String eventId, EventStatus status, {int? sentAt, int? sendAttempts});

  /// Atomically increment `send_attempts` for [eventId], stamp
  /// [OutboundEntry.lastAttemptAt] with the store clock, and return the new
  /// count. Returns `0` if the row no longer exists (e.g. the user cancelled
  /// the send between flush and increment). Neither the status nor `sentAt`
  /// changes. The pipe calls this on a failed send; the stamp is what starts
  /// the [dequeueReady] cooldown (AM-2559).
  Future<int> incrementSendAttempts(String eventId);

  /// Remove completed outbound entries by ID.
  Future<void> removeCompleted(List<String> eventIds);

  /// Returns `true` when an outbound entry with [eventId] exists in storage.
  Future<bool> hasOutboundEvent(String eventId);

  /// AM-3011 — delete SUBMITTED outbound rows whose send time is older than
  /// [cutoffMs] (ms since epoch), returning how many were removed.
  ///
  /// A SUBMITTED row is awaiting an ACK that may never come: [dequeueReady]
  /// never re-selects it, retries filter PENDING only, and the pipe never
  /// returns it to PENDING. Without a TTL the table only grows — one reporter
  /// measured 50k rows / 53 MB of ciphertext for messages long since deleted.
  /// Dropping one is safe; the only consequence is a late ACK finding no row.
  ///
  /// The age basis is the row's send time, falling back to its creation time
  /// when a backend stored SUBMITTED without stamping one (`updateOutboundStatus`
  /// takes `sentAt` as optional) or stamped a `0` sentinel, so no row can be
  /// ageless and immortal. It is ALSO floored by the creation time, and that
  /// floor is load-bearing: `sentAt` is the batch endpoint's own timestamp,
  /// stored verbatim and never validated, so a `0`, a seconds-epoch value or
  /// any other server bug would otherwise make a row the device created
  /// seconds ago read as decades old. Sweeping a row that is still genuinely
  /// in flight costs more than disk: the ACK then finds no row,
  /// `OutboundPipe.onDelivered` never runs, and the message sits on one tick
  /// forever. Implementations MUST apply both bounds — a backend that keeps
  /// only the null fallback passes every other case in the contract.
  ///
  /// Deletion is guarded on SUBMITTED a second time at the delete step:
  /// `eventId` has no UNIQUE constraint, so a legacy database can hold
  /// duplicates, and a delete keyed on id alone would take a PENDING sibling
  /// with it while reporting only the rows it meant to remove.
  ///
  /// [limit] bounds one pass: the sweep shares the outbound batch timer's
  /// isolate, so a first run against a 50k-row backlog must not become a
  /// single multi-second DELETE. A caller drains a backlog by sweeping again,
  /// not by raising the limit. A non-positive [limit] deletes nothing.
  Future<int> deleteSubmittedBefore(int cutoffMs, {int limit = 500});

  /// PRD-229 B1 — cheap existence probe used by the outbound batch timer to
  /// quiesce when the queue is empty. `true` means a PENDING row exists that
  /// may still need flushing — including a retry whose cooldown has not
  /// elapsed yet, which [dequeueReady] would (correctly) not return right now.
  /// A SUBMITTED row awaiting its ACK does not count: nothing the batch timer
  /// does can move it — the pipe never returns a submitted row to PENDING, and
  /// its ACK arrives through the inbound side — so keeping the timer awake for
  /// it only costs a query per tick (AM-2559, pinned; it used to count every
  /// row).
  ///
  /// The conservative default keeps the periodic flush polling exactly as
  /// before for stores that do not override this: returning `true` can never
  /// strand an entry, it only costs the pre-PRD-229 query per tick.
  Future<bool> hasPendingOutbound({Set<String> excluding = const <String>{}}) async => true;

  /// Entries still safely replaceable for [replaceKey] + [recipientAddr]
  /// (queued / PENDING, not yet submitted). Default: no-op for stores without
  /// replace-key support.
  Future<List<OutboundEntry>> findReplaceableByKey(String replaceKey, String recipientAddr) async => const <OutboundEntry>[];

  /// Wire ids of entries still safely cancellable (queued / PENDING, not yet
  /// submitted) whose metadata holds [metadataKey] equal to [metadataValue].
  ///
  /// Returns ids only so a caller can drop a whole logical send without
  /// loading the encoded payloads. The comparison is exact, on the decoded
  /// value — case, type and nesting all matter, and a value JSON escapes (a
  /// quote, a backslash, a control character) is found (AM-2611, pinned).
  /// Default: no-op for stores without metadata query support.
  Future<List<String>> findPendingEventIdsByMetadata(String metadataKey, String metadataValue) async => const <String>[];

  /// Atomically allocate and return the next sequence number for [recipientAddr].
  Future<int> allocateSeqno(String recipientAddr);

  // ── Inbound Seqno ──────────────────────────────────────────────────

  /// Return the last validated inbound seqno for [senderAddr], or 0 if none.
  Future<int> getLastInboundSeqno(String senderAddr);

  /// Record the seqno of the inbound event just processed for [senderAddr].
  ///
  /// This is LAST-SEEN, not a high-water mark: a lower value replaces the
  /// stored one (pinned, AM-2559). Deliberate: a peer that reinstalls restarts
  /// its counter at 1, and the watermark has to follow it or every later
  /// message from that peer reads as out of sequence forever. Since PRD-235B
  /// the pipe's gap check is a diagnostic — a mismatch logs and delivery
  /// proceeds — so a monotonic mark (as PRD-240 / PRD-136 first described it)
  /// would buy nothing and cost that permanent false alarm.
  Future<void> updateLastInboundSeqno(String senderAddr, int seqno);

  // ── Inbound ───────────────────────────────────────────────────────

  /// Persist a raw inbound event for queued processing.
  ///
  /// Every field of [entry] is stored as given, the `status` and the retry
  /// state (`attempts`, `nextAttemptAt`, `lastError`) included (AM-2559,
  /// pinned; the retry fields used to be dropped). The pipe always stores
  /// `pending` with no retry state; the other states exist for an import or
  /// restore that carries rows mid-lifecycle. An id that is already stored is
  /// left untouched — first write wins — so a racing re-ingest cannot reset a
  /// claimed row (PRD-235 IT-3).
  Future<void> storeInbound(InboundEntry entry);

  /// PRD-240 A4 — persist [entry] AND record its dedup ledger row (see
  /// [recordProcessed]) as one storage operation.
  ///
  /// Guarantees the same observable outcome as calling [storeInbound] followed
  /// by `recordProcessed(entry.eventId)`; backends that support transactions
  /// perform both writes atomically so ingestion pays one commit instead of
  /// two. Callers on the durable commit-ledger path (PRD-235B) must keep using
  /// plain [storeInbound] — their ledger record is deferred to the app's
  /// commit confirmation.
  Future<void> storeInboundRecordingProcessed(InboundEntry entry) async {
    await storeInbound(entry);
    await recordProcessed(entry.eventId);
  }

  /// Fetch the next batch of pending inbound entries, oldest first.
  ///
  /// Order: `timestamp` ascending; among equal timestamps, numbered rows
  /// before `null`-seqno ones (pinned), by `seqno` ascending; then insertion order. The
  /// seqno tie-break is GLOBAL, not per sender (pinned, AM-2559): seqnos are
  /// per-sender counters, so two senders' rows sharing a timestamp interleave
  /// by their numbers, which is harmless — ordering only matters within one
  /// sender, where the numbers are comparable.
  ///
  /// When [nowMs] is provided (ms since epoch), entries scheduled for a future
  /// retry (`next_attempt_at > nowMs`, PRD-235 IT-2a) are skipped (the bound is
  /// inclusive: a row due at exactly `nowMs` is returned); `null` preserves the
  /// legacy "select all pending" behaviour. The store clock plays no part.
  Future<List<InboundEntry>> getPendingInbound({int limit = 100, int? nowMs});

  /// AM-1925 — read a single inbound row by wire event id, whatever its status,
  /// or `null` when no such row is retained.
  ///
  /// Used by [InboundPipe.confirmFailed] to recover the sender / event name /
  /// cleartext chat id needed to route a downstream-failure hole, which the
  /// app's confirmation call does not carry.
  ///
  /// Defaults to `null` so a store that does not retain rows individually keeps
  /// working — the caller degrades to "quarantine without a routed placeholder"
  /// rather than failing. A store whose events the host confirms
  /// (`awaitInboundCommit`) must implement it: the confirmation of an event it
  /// does not find is not recorded.
  Future<InboundEntry?> getInboundById(String eventId) async => null;

  /// Mark an inbound entry as processing.
  ///
  /// Returns `true` when the transition from pending to processing succeeded,
  /// or `false` when the entry is missing or no longer pending.
  Future<bool> markProcessing(String eventId);

  /// PRD-240 A4 — claim a whole batch of pending inbound rows in one storage
  /// operation. Returns the ids whose pending → processing transition
  /// succeeded; ids that are missing or no longer pending (e.g. claimed by a
  /// concurrent pass) are simply absent from the result, mirroring a `false`
  /// return from [markProcessing].
  Future<Set<String>> markProcessingMany(List<String> eventIds) async {
    final Set<String> claimed = <String>{};
    for (final String eventId in eventIds) {
      if (await markProcessing(eventId)) {
        claimed.add(eventId);
      }
    }
    return claimed;
  }

  /// Mark an inbound entry as successfully processed and remove it
  /// from inbound queue storage (terminal state).
  ///
  /// **Source-state guard (PRD-235 IT-3, pinned):** only a `processing` row —
  /// the one the caller just claimed — is deleted; any other state is left
  /// untouched. The same guard applies to [markFailed], [markDispatched],
  /// [markRetryable] and [markQuarantined], so a late completion from a
  /// previous claim can never move a row that decode has since rescheduled
  /// or quarantined.
  Future<void> markProcessed(String eventId);

  /// PRD-224 C2 — two-phase completion, phase 1: mark an inbound entry as
  /// dispatched to subscribers (status `processed`) WITHOUT deleting the
  /// row. Deleting the row at dispatch time opened a data-loss window: a
  /// crash between the delete and the handler's durable app-DB commit lost
  /// the event with no local trace (the NSE staging write that used to mask
  /// this is gone since PRD-223). Retained rows are removed one processing
  /// tick later by [deleteDispatched]; rows surviving a crash are requeued
  /// by [requeueInFlight] and re-delivered (handlers are idempotent by
  /// event/message id). Guarded on `processing` (see [markProcessed]); an
  /// `acked` row stays acked — whether it should become `processed` is left
  /// open by the contract.
  Future<void> markDispatched(String eventId);

  /// PRD-240 A4 — batch variant of [markDispatched]: advance every id in
  /// [eventIds] from `processing` to `processed` in one storage operation.
  /// Rows not currently `processing` (e.g. moved to `acked` by a racing ACK
  /// completion, or deleted) are left untouched — identical to the per-row
  /// guard in [markDispatched].
  Future<void> markDispatchedMany(List<String> eventIds) async {
    for (final String eventId in eventIds) {
      await markDispatched(eventId);
    }
  }

  /// PRD-224 C2 — two-phase completion, phase 2: delete every inbound row
  /// previously retained by [markDispatched] (and any row a late ACK moved
  /// back to `acked` after dispatch). Called at the start of each processing
  /// tick, so dispatched rows persist for at least one full tick interval —
  /// the grace period covering the handler's async app-DB commit.
  ///
  /// It deletes EVERY `processed` and EVERY `acked` row — an acked row that was
  /// never dispatched included (pinned, AM-2559). That is safe only because
  /// the pipe runs this sweep at tick start, serialised against its own
  /// processing loop, so no still-undispatched row can be in either state when
  /// it runs; the store does not know the difference.
  ///
  /// Returns the number of deleted rows.
  Future<int> deleteDispatched();

  /// PRD-235B Phase C — commit-confirmed deletion. Removes the inbound row for
  /// [eventId] once the app-layer handler has DURABLY committed the event to its
  /// own DB, regardless of its current in-flight status (`processing` when the
  /// commit-ledger path left it un-dispatched, or `processed`/`acked` on the
  /// legacy grace path). Unlike [deleteDispatched] (a time-based grace sweep),
  /// this is driven by an explicit downstream commit signal, so a dispatched-
  /// but-uncommitted event is never removed on a timer — it stays `processing`
  /// for [requeueInFlight] to re-deliver after a crash. A terminal
  /// `pending`/`failed` row is left untouched (it is mid-retry or quarantined).
  Future<void> markCommitted(String eventId);

  /// PRD-224 C2 — crash recovery: move every `processing` / `processed` /
  /// `acked` inbound row back to `pending` so it is re-delivered. Called once
  /// from `InboundPipe.start()`. Rows in these states at start time are
  /// leftovers of a session that died between claim/dispatch and the durable
  /// commit — previously `processing` rows were orphaned forever (never
  /// re-selected) and `processed` rows did not exist (deleted eagerly).
  /// `acked` is included because the async ACK send can move a row into that
  /// state BEFORE dispatch, so a surviving acked row may be undispatched;
  /// re-delivery of an already-committed one is an idempotent no-op.
  ///
  /// **Poison cap (PRD-235C W4, pinned):** a row counts its requeues; one that
  /// has already been requeued the backend's cap number of times (5 in
  /// `EventStoreSqlite`) is quarantined — moved to `failed` with a last-error
  /// note — instead of being requeued again, so an event whose app commit never
  /// succeeds stops being re-delivered every session. [clear] resets the count.
  ///
  /// Returns the number of requeued rows (quarantined rows are not counted).
  Future<int> requeueInFlight();

  /// Mark an inbound entry as acknowledged.
  ///
  /// Only a `processing` or `processed` row becomes `acked` (pinned): the
  /// transport ACK completes asynchronously and must not resurrect a row that
  /// decode has since returned to `pending` or quarantined. ACKED is swept by
  /// [deleteDispatched] and deleted by [markCommitted]. The pipe no longer
  /// calls this — the ACK is sent by the transport and the row's lifecycle is
  /// driven by [markDispatched] / [markCommitted] (PRD-224, PRD-235B) — but it
  /// stays part of the contract for backends and tools that import rows.
  Future<void> markAcked(String eventId);

  /// Mark an inbound entry as failed and remove it
  /// from inbound queue storage (terminal state).
  ///
  /// PRD-235 IT-2a — this hard delete is NO LONGER the transient-failure path
  /// (which would silently lose a received message). A transient decode or
  /// decrypt failure routes to [markRetryable], an unrecoverable one and an
  /// unknown type to [markQuarantined], and a proven duplicate or a transport
  /// control frame to [markProcessed]; the pipe has no caller left for this
  /// member. It stays in the contract, guarded on `processing` like
  /// [markProcessed], for tools that need to drop a claimed row outright.
  Future<void> markFailed(String eventId);

  /// PRD-235 IT-2a — return a failed-to-decode inbound row to `pending` with an
  /// incremented [attempts] count and a backoff time [nextAttemptAt] (ms since
  /// epoch), so [getPendingInbound] re-selects it once the backoff elapses.
  /// [lastError] is stored as a diagnostic breadcrumb. Never deletes the row.
  Future<void> markRetryable(String eventId, {required int attempts, required int nextAttemptAt, required String lastError});

  /// PRD-235 IT-2a — move an inbound row to the terminal `FAILED` state WITHOUT
  /// deleting it: the ciphertext is not locally recoverable (missing prekey /
  /// dead session / changed identity / unknown type) but is retained for
  /// visibility and content re-request, then TTL-swept by
  /// [deleteQuarantinedBefore]. [lastError] records why.
  Future<void> markQuarantined(String eventId, {required String lastError});

  /// PRD-235 IT-2a — delete quarantined (`FAILED`) inbound rows whose
  /// `timestamp` is older than [cutoffMs] (ms since epoch), bounding quarantine
  /// growth (Risk R8). Returns the number of deleted rows.
  Future<int> deleteQuarantinedBefore(int cutoffMs);

  // ── Dedup ─────────────────────────────────────────────────────────

  /// Check whether [eventUuid] has already been received / processed.
  Future<bool> isDuplicate(String eventUuid);

  /// Record [eventUuid] so future [isDuplicate] checks return `true`.
  Future<void> recordProcessed(String eventUuid);

  /// Remove dedup records older than [cutoffTimestamp] (ms since epoch).
  ///
  /// Returns the number of deleted rows.
  Future<int> evictProcessedBefore(int cutoffTimestamp);

  // ── Maintenance ────────────────────────────────────────────────────

  /// Remove ALL persisted state (outbound queue, inbound queue, dedup,
  /// seqno counters). Schema and connection are preserved so the store
  /// can keep accepting new entries immediately.
  ///
  /// Used by app-level data wipe flows (account reset / self-destruct).
  Future<void> clear();

  // ── Lifecycle ──────────────────────────────────────────────────────

  /// Reclaims WAL space held by this store.
  ///
  /// [truncate] requests a full reclaim (may block on active readers); the
  /// default is a non-blocking best-effort pass that never waits for another
  /// reader or writer. Neither retries: a truncating pass that finds a reader
  /// holding the WAL fails fast rather than waiting, and the caller decides
  /// whether to try again. Never closes the connection — the store stays
  /// usable. No-op for backends without a write-ahead log.
  Future<void> checkpoint({bool truncate = false}) async {}

  /// Enables or disables this store's own background WAL reclaim.
  ///
  /// While enabled, the store may reclaim WAL space on its own, at an
  /// arbitrary moment inside a write. No-op for backends without a
  /// write-ahead log.
  Future<void> configureAutoReclaim({required bool enabled}) async {}

  /// Release underlying resources (e.g. close a database connection).
  ///
  /// Default no-op; override in implementations that hold resources.
  void close() {}
}
