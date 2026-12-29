import 'dart:async';
import 'dart:convert';

import 'package:comm_pipe/comm_pipe.dart';

/// In-memory [EventStore] for testing.
///
/// Mirrors EventStoreSqlite's observable rules where a pipe test can see them
/// (first-write-wins ids, the attempt stamp, PENDING-only `hasPendingOutbound`).
/// Its [Clock] stamps `last_attempt_at` and the dedup ledger; [dequeueReady]
/// alone ignores it, deliberately: no cooldown, every queued row under the
/// attempt cap is ready. A test that needs the cooldown binds the contract to
/// EventStoreSqlite instead (AM-2559).
class InMemoryEventStore implements EventStore {
  /// [clock] stamps `last_attempt_at` and the dedup ledger, as the real
  /// stores do with theirs: a test that drives the pipe with a fake clock
  /// passes the same one, so the stamps it observes are deterministic.
  InMemoryEventStore({Clock? clock}) : _clock = clock ?? SystemClock();

  final Clock _clock;

  Future<int> _nowMs() async => (await _clock.now()).millisecondsSinceEpoch;

  /// As it is at this moment, for a test that goes on from here later.
  InMemoryEventStore copy() => InMemoryEventStore(clock: _clock)
    ..outbound.addAll(outbound)
    ..inbound.addAll(inbound)
    .._processed.addAll(_processed)
    .._seqnoCounters.addAll(_seqnoCounters)
    .._inboundSeqnoCounters.addAll(_inboundSeqnoCounters);

  final List<OutboundEntry> outbound = [];
  final List<InboundEntry> inbound = [];
  final Map<String, int> _processed = <String, int>{};
  Iterable<String> get processedIds => _processed.keys;
  final Map<String, int> _seqnoCounters = <String, int>{};
  final Map<String, int> _inboundSeqnoCounters = <String, int>{};
  int evictProcessedBeforeCallCount = 0;
  int? lastEvictProcessedBeforeCutoff;
  int deleteSubmittedBeforeCallCount = 0;

  /// Calls to [hasPendingOutbound]. The pipe's tick asks it right after a
  /// flush returns, so a test can wait for a flush to be over.
  int hasPendingOutboundCallCount = 0;
  int? lastDeleteSubmittedBeforeCutoff;

  /// What happens while an entry is being stored.
  Future<void> Function()? beforeEnqueue;

  @override
  Future<void> enqueue(OutboundEntry entry) async {
    await beforeEnqueue?.call();
    if (outbound.any((OutboundEntry e) => e.eventId == entry.eventId)) return;
    outbound.add(entry);
  }

  @override
  Future<List<OutboundEntry>> dequeueReady({
    int limit = 100,
    Duration cooldown = const Duration(seconds: 60),
    int? maxAttempts,
    Set<String> excluding = const <String>{},
  }) async {
    final ready = outbound
        .where((e) => e.status == EventStatus.queued && !excluding.contains(e.eventId))
        .where((e) => maxAttempts == null || e.sendAttempts < maxAttempts)
        .take(limit)
        .toList();
    return ready;
  }

  @override
  Future<void> updateOutboundStatus(String eventId, EventStatus status, {int? sentAt, int? sendAttempts}) async {
    final idx = outbound.indexWhere((e) => e.eventId == eventId);
    if (idx >= 0) {
      outbound[idx] = outbound[idx].copyWith(status: status, sentAt: sentAt, sendAttempts: sendAttempts);
    }
  }

  @override
  Future<int> incrementSendAttempts(String eventId) async {
    // The clock first: the read-modify-write below stays synchronous, so two
    // concurrent increments cannot both read the same count (Copilot 4158033334).
    final int now = await _nowMs();
    final int idx = outbound.indexWhere((OutboundEntry e) => e.eventId == eventId);
    if (idx < 0) return 0;
    final int newAttempts = outbound[idx].sendAttempts + 1;
    outbound[idx] = outbound[idx].copyWith(sendAttempts: newAttempts, lastAttemptAt: now);
    return newAttempts;
  }

  @override
  Future<void> removeCompleted(List<String> eventIds) async {
    outbound.removeWhere((e) => eventIds.contains(e.eventId));
  }

  @override
  Future<bool> hasOutboundEvent(String eventId) async {
    return outbound.any((e) => e.eventId == eventId);
  }

  /// AM-3011 — same semantics as the SQLite store: SUBMITTED rows only (the
  /// three statuses that map to SUBMITTED there), aged on `sentAt` with
  /// `createdAt` as the fallback for a null or `0` stamp, floored by
  /// `createdAt` so a bad server `sentAt` cannot age a fresh row, at most
  /// [limit] per pass.
  @override
  Future<int> deleteSubmittedBefore(int cutoffMs, {int limit = 500}) async {
    deleteSubmittedBeforeCallCount++;
    lastDeleteSubmittedBeforeCutoff = cutoffMs;
    if (limit <= 0) return 0;
    final List<String> doomed = <String>[
      for (final OutboundEntry e in outbound)
        if (_isSubmitted(e) && _sweepAgeBasis(e) < cutoffMs && e.createdAt < cutoffMs) e.eventId,
    ];
    if (doomed.isEmpty) return 0;
    final Set<String> ids = doomed.take(limit).toSet();
    // `_isSubmitted` is re-checked, as the SQL's DELETE does: an event id is
    // not unique, so a PENDING sibling must not go with a swept row.
    outbound.removeWhere((OutboundEntry e) => _isSubmitted(e) && ids.contains(e.eventId));
    return ids.length;
  }

  static bool _isSubmitted(OutboundEntry e) =>
      e.status == EventStatus.sent || e.status == EventStatus.delivered || e.status == EventStatus.deliveredNoAck;

  /// `SQL COALESCE(NULLIF(sent_at, 0), created_at)`, in Dart.
  static int _sweepAgeBasis(OutboundEntry e) => (e.sentAt == null || e.sentAt == 0) ? e.createdAt : e.sentAt!;

  @override
  Future<bool> hasPendingOutbound({Set<String> excluding = const <String>{}}) async {
    hasPendingOutboundCallCount++;
    return outbound.any((OutboundEntry e) => e.status == EventStatus.queued && !excluding.contains(e.eventId));
  }

  @override
  Future<List<OutboundEntry>> findReplaceableByKey(String replaceKey, String recipientAddr) async {
    return outbound
        .where((OutboundEntry e) => e.replaceKey == replaceKey && e.recipientAddr == recipientAddr && e.status == EventStatus.queued)
        .toList(growable: false);
  }

  @override
  Future<List<String>> findPendingEventIdsByMetadata(String metadataKey, String metadataValue) async {
    return outbound
        .where((OutboundEntry e) => e.status == EventStatus.queued && e.metadata[metadataKey] == metadataValue)
        .map((OutboundEntry e) => e.eventId)
        .toList(growable: false);
  }

  @override
  Future<int> allocateSeqno(String recipientAddr) async {
    final int current = _seqnoCounters[recipientAddr] ?? 1;
    _seqnoCounters[recipientAddr] = current + 1;
    return current;
  }

  @override
  Future<int> getLastInboundSeqno(String senderAddr) async {
    return _inboundSeqnoCounters[senderAddr] ?? 0;
  }

  @override
  Future<void> updateLastInboundSeqno(String senderAddr, int seqno) async {
    _inboundSeqnoCounters[senderAddr] = seqno;
  }

  @override
  Future<void> storeInbound(InboundEntry entry) async {
    // PRD-235 IT-3 — mirror sqlite's ON CONFLICT(event_id) DO NOTHING: a racing
    // re-ingest must not reset a claimed row.
    if (inbound.any((InboundEntry e) => e.eventId == entry.eventId)) return;
    inbound.add(entry);
  }

  @override
  Future<void> storeInboundRecordingProcessed(InboundEntry entry) async {
    await storeInbound(entry);
    await recordProcessed(entry.eventId);
  }

  @override
  Future<List<InboundEntry>> getPendingInbound({int limit = 100, int? nowMs}) async {
    return inbound
        .where((e) => e.status == InboundEntryStatus.pending && (nowMs == null || e.nextAttemptAt == null || e.nextAttemptAt! <= nowMs))
        .take(limit)
        .toList();
  }

  @override
  Future<InboundEntry?> getInboundById(String eventId) async {
    final int idx = inbound.indexWhere((InboundEntry e) => e.eventId == eventId);
    return idx < 0 ? null : inbound[idx];
  }

  @override
  Future<bool> markProcessing(String eventId) async {
    final idx = inbound.indexWhere((e) => e.eventId == eventId);
    if (idx < 0) return false;

    final entry = inbound[idx];
    if (entry.status != InboundEntryStatus.pending) return false;

    inbound[idx] = _withStatus(entry, InboundEntryStatus.processing);
    return true;
  }

  @override
  Future<Set<String>> markProcessingMany(List<String> eventIds) async {
    final Set<String> claimed = <String>{};
    for (final String eventId in eventIds) {
      if (await markProcessing(eventId)) claimed.add(eventId);
    }
    return claimed;
  }

  @override
  Future<void> markProcessed(String eventId) async {
    // PRD-235 IT-3 — only the claimant (PROCESSING) may delete.
    inbound.removeWhere((e) => e.eventId == eventId && e.status == InboundEntryStatus.processing);
  }

  @override
  Future<void> markDispatched(String eventId) async {
    final idx = inbound.indexWhere((e) => e.eventId == eventId);
    if (idx < 0 || inbound[idx].status != InboundEntryStatus.processing) return;
    inbound[idx] = _withStatus(inbound[idx], InboundEntryStatus.processed);
  }

  @override
  Future<void> markDispatchedMany(List<String> eventIds) async {
    for (final String eventId in eventIds) {
      await markDispatched(eventId);
    }
  }

  @override
  Future<int> deleteDispatched() async {
    final int before = inbound.length;
    inbound.removeWhere((e) => e.status == InboundEntryStatus.processed || e.status == InboundEntryStatus.acked);
    return before - inbound.length;
  }

  @override
  Future<void> markCommitted(String eventId) async {
    // PRD-235B Phase C — delete the row for a durably-committed event whether it
    // is still `processing` (commit-ledger path) or `processed`/`acked` (grace).
    inbound.removeWhere(
      (InboundEntry e) =>
          e.eventId == eventId &&
          (e.status == InboundEntryStatus.processing || e.status == InboundEntryStatus.processed || e.status == InboundEntryStatus.acked),
    );
  }

  @override
  Future<int> requeueInFlight() async {
    int requeued = 0;
    for (int i = 0; i < inbound.length; i++) {
      final InboundEntryStatus status = inbound[i].status;
      if (status == InboundEntryStatus.processing || status == InboundEntryStatus.processed || status == InboundEntryStatus.acked) {
        inbound[i] = _withStatus(inbound[i], InboundEntryStatus.pending);
        requeued += 1;
      }
    }
    return requeued;
  }

  /// AM-1925 — the single rebuild path for every inbound status transition.
  ///
  /// A transition must not drop persisted columns: the SQLite store only ever
  /// UPDATEs the status (and the fields a given transition owns), so
  /// `encryptionType` / `cleartextChatId` survive there. This fake used to
  /// rebuild `InboundEntry` from scratch in three separate places, each
  /// silently clearing them — which lets a test that asserts on those columns
  /// after a dispatch, retry or quarantine pass or fail for the wrong reason.
  /// Every transition goes through here so the divergence cannot come back one
  /// method at a time.
  InboundEntry _withStatus(
    InboundEntry entry,
    InboundEntryStatus status, {
    int? attempts,
    int? nextAttemptAt,
    bool clearNextAttemptAt = false,
    String? lastError,
  }) => InboundEntry(
    eventId: entry.eventId,
    eventName: entry.eventName,
    rawData: entry.rawData,
    senderAddr: entry.senderAddr,
    timestamp: entry.timestamp,
    status: status,
    isBusy: entry.isBusy,
    seqno: entry.seqno,
    attempts: attempts ?? entry.attempts,
    nextAttemptAt: clearNextAttemptAt ? null : (nextAttemptAt ?? entry.nextAttemptAt),
    lastError: lastError ?? entry.lastError,
    encryptionType: entry.encryptionType,
    cleartextChatId: entry.cleartextChatId,
  );

  @override
  Future<void> markAcked(String eventId) async {
    final idx = inbound.indexWhere((e) => e.eventId == eventId);
    if (idx < 0) return;
    // PRD-235 IT-2a — mirror the sqlite guard: an ACK (fired before decode) must
    // not resurrect a row decode has routed to PENDING/FAILED.
    final InboundEntryStatus status = inbound[idx].status;
    if (status != InboundEntryStatus.processing && status != InboundEntryStatus.processed) return;
    inbound[idx] = _withStatus(inbound[idx], InboundEntryStatus.acked);
  }

  @override
  Future<void> markFailed(String eventId) async {
    // PRD-235 IT-3 — only the claimant (PROCESSING) may hard-delete.
    inbound.removeWhere((e) => e.eventId == eventId && e.status == InboundEntryStatus.processing);
  }

  @override
  Future<void> markRetryable(String eventId, {required int attempts, required int nextAttemptAt, required String lastError}) async {
    final int idx = inbound.indexWhere((InboundEntry e) => e.eventId == eventId);
    if (idx < 0 || inbound[idx].status != InboundEntryStatus.processing) return;
    inbound[idx] = _withStatus(
      inbound[idx],
      InboundEntryStatus.pending,
      attempts: attempts,
      nextAttemptAt: nextAttemptAt,
      lastError: lastError,
    );
  }

  @override
  Future<void> markQuarantined(String eventId, {required String lastError}) async {
    final int idx = inbound.indexWhere((InboundEntry e) => e.eventId == eventId);
    if (idx < 0 || inbound[idx].status != InboundEntryStatus.processing) return;
    inbound[idx] = _withStatus(inbound[idx], InboundEntryStatus.failed, clearNextAttemptAt: true, lastError: lastError);
  }

  @override
  Future<int> deleteQuarantinedBefore(int cutoffMs) async {
    final int before = inbound.length;
    inbound.removeWhere((InboundEntry e) => e.status == InboundEntryStatus.failed && e.timestamp < cutoffMs);
    return before - inbound.length;
  }

  @override
  Future<bool> isDuplicate(String eventUuid) async => _processed.containsKey(eventUuid);

  @override
  Future<void> recordProcessed(String eventUuid) async {
    _processed[eventUuid] = await _nowMs();
  }

  @override
  Future<int> evictProcessedBefore(int cutoffTimestamp) async {
    evictProcessedBeforeCallCount++;
    lastEvictProcessedBeforeCutoff = cutoffTimestamp;
    final int before = _processed.length;
    _processed.removeWhere((_, int recordedAt) => recordedAt < cutoffTimestamp);
    return before - _processed.length;
  }

  @override
  Future<void> clear() async {
    clearCallCount++;
    outbound.clear();
    inbound.clear();
    _processed.clear();
    _seqnoCounters.clear();
    _inboundSeqnoCounters.clear();
  }

  @override
  Future<void> checkpoint({bool truncate = false}) async {
    checkpointCallCount++;
    lastCheckpointTruncate = truncate;
  }

  /// AM-2585 (PRD-292) — counted so a test can prove the pipe actually owns this
  /// store. `CommPipeDI` used to drop it on the floor, which silently disabled
  /// every WAL-reclaim path while events still stored and read correctly.
  int checkpointCallCount = 0;
  bool? lastCheckpointTruncate;
  bool? lastAutoReclaimEnabled;

  /// AM-2585 — the two paths this PR is actually about. `clearStore()` backs
  /// `wipeAllData()` (account reset / self-destruct) and `shutdown()` backs
  /// logout, and a null `_store` made both silently do nothing while the rest
  /// of the pipe behaved. Counted so the suite fails if the store is dropped
  /// from the DI registration again, rather than only if a specific test is
  /// deleted.
  int clearCallCount = 0;
  int closeCallCount = 0;

  @override
  Future<void> configureAutoReclaim({required bool enabled}) async {
    lastAutoReclaimEnabled = enabled;
  }

  @override
  void close() {
    closeCallCount++;
  }
}

/// [OutboundTransport] that records sent batches and returns a configurable result.
class MockOutboundTransport implements OutboundTransport {
  final List<List<OutboundEnvelope>> sentBatches = [];
  BatchResult Function(List<OutboundEnvelope>)? resultBuilder;

  /// Optional delay before [sendBatch] returns. Used by tests that need to
  /// observe the in-flight `_sending` window in `OutboundPipe._flush`
  /// (e.g. shutdown semantics).
  Duration? sendDelay;

  /// AM-1724 — when set, [sendBatch] parks on this completer until a test
  /// releases it. Models a transport that never returns (a half-open socket,
  /// a stalled callback, a fake that forgets to complete) so shutdown's
  /// bound can be exercised without any real waiting.
  Completer<void>? gate;

  /// Completes as soon as [sendBatch] has been entered, so a test can await
  /// the in-flight window deterministically instead of guessing a delay.
  final Completer<void> sendStarted = Completer<void>();

  /// When true, [sendBatch] throws after the gate is released.
  bool throwOnSend = false;

  @override
  Future<BatchResult> sendBatch(List<OutboundEnvelope> events) async {
    sentBatches.add(events);
    if (!sendStarted.isCompleted) sendStarted.complete();
    if (gate != null) await gate!.future;
    if (throwOnSend) throw StateError('transport failed');
    if (sendDelay != null) await Future<void>.delayed(sendDelay!);
    if (resultBuilder != null) return resultBuilder!(events);
    return BatchResult(
      serverTimestamp: DateTime.now().millisecondsSinceEpoch,
      recipientResults: events.map((e) => RecipientResult(recipientAddr: e.recipientAddr, isOnline: true)).toList(),
      success: true,
    );
  }
}

/// [FetchInboundTransport] that records [drainPending] calls and emits
/// pre-queued events on each call.
class MockFetchInboundTransport implements FetchInboundTransport {
  final StreamController<RawInboundEvent> _controller = StreamController<RawInboundEvent>.broadcast();
  final List<List<RawInboundEvent>> _queued = <List<RawInboundEvent>>[];
  final List<Duration> drainCalls = <Duration>[];
  bool disposed = false;
  Duration? delay;

  /// AM-3269 — when set, the next [drainPending] answers this verbatim and
  /// emits nothing. Lets a pipe test drive a timeout / non-2xx / truncated
  /// drain without an HTTP layer.
  FetchDrainResult? nextResult;

  /// AM-3269 — when set, [drainPending] throws this instead of answering, so a
  /// pipe test can drive `_runDrain`'s belt-and-braces catch.
  Object? throwOnDrain;

  void enqueueBatch(List<RawInboundEvent> events) => _queued.add(events);

  @override
  Stream<RawInboundEvent> get events => _controller.stream;

  @override
  Future<FetchDrainResult> drainPending({Duration timeout = const Duration(seconds: 10)}) async {
    drainCalls.add(timeout);
    if (delay != null) await Future<void>.delayed(delay!);
    final Object? explode = throwOnDrain;
    if (explode != null) throw explode;
    final FetchDrainResult? scripted = nextResult;
    if (scripted != null) {
      nextResult = null;
      return scripted;
    }
    if (disposed || _queued.isEmpty) return const FetchDrainResult(outcome: FetchDrainOutcome.empty);
    final List<RawInboundEvent> batch = _queued.removeAt(0);
    for (final RawInboundEvent event in batch) {
      _controller.add(event);
    }
    return FetchDrainResult(outcome: FetchDrainOutcome.drained, emitted: batch.length, available: batch.length);
  }

  @override
  Future<void> dispose() async {
    disposed = true;
    if (!_controller.isClosed) await _controller.close();
  }
}

/// [InboundTransport] backed by a [StreamController] for test injection.
class MockInboundTransport implements InboundTransport {
  final StreamController<RawInboundEvent> _controller = StreamController<RawInboundEvent>.broadcast();
  final StreamController<InboundTransportConnectionState> _connectionEventsController =
      StreamController<InboundTransportConnectionState>.broadcast();

  bool _connected = false;
  Object? waitForConnectionError;
  Object? confirmAcceptedError;
  final List<RawInboundEvent> acceptedEvents = <RawInboundEvent>[];

  /// AM-2324 — when true, [waitForConnection] flips [isConnected] to `true`
  /// and THEN throws [waitForConnectionError]: the socket came up while the
  /// waiter was parked, but the waiter still timed out.
  bool connectBeforeWaitError = false;

  @override
  Stream<RawInboundEvent> get events => _controller.stream;

  @override
  Stream<void> get liveness => const Stream<void>.empty();

  @override
  Future<void> connect() async => _connected = true;

  /// When set, [disconnect] waits for it before the socket reads closed.
  Completer<void>? disconnectGate;

  int disconnects = 0;

  @override
  Future<void> disconnect() async {
    disconnects++;
    final Completer<void>? gate = disconnectGate;
    if (gate != null) {
      await gate.future;
    }
    _connected = false;
  }

  @override
  Future<void> waitForConnection({Duration timeout = const Duration(seconds: 10)}) async {
    if (waitForConnectionError != null) {
      if (connectBeforeWaitError) _connected = true;
      throw waitForConnectionError!;
    }
    _connected = true;
  }

  @override
  bool get isConnected => _connected;

  /// PRD-CP-43 — count heartbeat-watchdog reconnects. Mirrors the default
  /// (disconnect + connect) so callers can assert the cycle ran.
  int reconnectCount = 0;

  @override
  Future<void> reconnect() async {
    reconnectCount++;
    await disconnect();
    await connect();
  }

  /// PRD-253 — counted separately from [reconnect] so tests can assert which
  /// healer ran: the disconnect/connect cycle, or the last-resort client rebuild.
  int rebuildCount = 0;

  @override
  Future<void> rebuild({bool keepBackoff = false}) async {
    rebuildCount++;
    await reconnect();
  }

  @override
  Stream<InboundTransportConnectionState> get connectionEvents => _connectionEventsController.stream;

  bool get hasConnectionEventListener => _connectionEventsController.hasListener;

  @override
  Future<void> confirmAccepted(RawInboundEvent event) async {
    if (confirmAcceptedError case final Object error) throw error;
    acceptedEvents.add(event);
  }

  /// Test-only seam: drive [isConnected] without going through
  /// [connect]/[disconnect] so [InboundPipe] can observe a
  /// false→true transition on the next [processQueue] tick.
  void setConnected(bool value) => _connected = value;

  /// Test-only seam: emit a connection-lifecycle event to drive
  /// `CommPipe._setConnectionState` from a real-looking transport
  /// transition. PRD-125 §7 — used by the connection-state-truth
  /// tests in `comm_pipe_test.dart`.
  void emitConnectionEvent(InboundTransportConnectionState state) {
    if (!_connectionEventsController.isClosed) {
      _connectionEventsController.add(state);
    }
  }

  void emit(RawInboundEvent event) => _controller.add(event);

  void dispose() {
    _controller.close();
    if (!_connectionEventsController.isClosed) {
      _connectionEventsController.close();
    }
  }
}

String b64(String s) => base64Encode(utf8.encode(s));

/// A periodic [Timer] a test fires by hand.
///
/// [HeartbeatController]'s `timerFactory` seam, and [InboundPipe]'s
/// `heartbeatTimerFactory`, which forwards to it, hand the controller this in
/// place of [Timer.periodic], so a tick happens exactly when the test calls
/// [fire] and never on a wall clock. Once cancelled it ignores [fire], as a
/// cancelled periodic timer stops ticking.
class FakePeriodicTimer implements Timer {
  FakePeriodicTimer(this.onTick);

  final void Function() onTick;
  bool _active = true;
  int _ticks = 0;

  /// Runs one tick, as [Timer.periodic] would at the end of a period.
  void fire() {
    if (!_active) return;
    _ticks++;
    onTick();
  }

  @override
  int get tick => _ticks;

  @override
  bool get isActive => _active;

  @override
  void cancel() => _active = false;
}
