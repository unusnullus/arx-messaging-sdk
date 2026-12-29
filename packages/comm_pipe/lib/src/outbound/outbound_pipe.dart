import 'dart:async';
import 'dart:math' show min;

import 'package:meta/meta.dart';
import 'package:pipe_log/pipe_log.dart';
import 'package:uuid/data.dart';
import 'package:uuid/uuid.dart';

import '../codec/codec_registry.dart';
import '../status/status_tracker.dart';
import '../store/event_store.dart';
import '../store/recipient_outbox_store.dart';
import '../store/write_through_store.dart';
import 'recipient_delivery.dart';
import '../time/clock.dart';
import '../transport/outbound_transport.dart';
import '../types/event_ack.dart';
import '../types/event_channel.dart';
import '../types/event_status.dart';
import '../types/event_type.dart';
import '../types/event_type_registry.dart';
import '../types/send_ticket.dart';
import 'batcher.dart';
import 'momentary_outbox.dart';
import 'outbound_stall.dart';
import 'send_options.dart';

/// Callback invoked after a successful batch send, before the next flush cycle.
typedef PostFlushCallback = Future<void> Function(List<OutboundEnvelope> batch, BatchResult result);

typedef OutboundPipeLog = LogFn;

/// AM-1724 — explicit lifecycle of an [OutboundPipe].
///
/// Shutdown used to be a bare `while (_sending)` busy-poll with no upper
/// bound: any transport that never released the send flag (a stalled
/// callback, a disposal race, a test fake that never completes) made
/// logout / account switch / teardown wait forever. The lifecycle makes
/// "no new send may start" a checkable state rather than an implicit
/// consequence of cancelling a timer.
enum OutboundPipeLifecycle {
  /// Accepting enqueues and starting flushes normally.
  running,

  /// [OutboundPipe.shutdown] was requested. No new flush may start; an
  /// already in-flight batch may finish within the grace period.
  draining,

  /// Shutdown finished — gracefully or by grace-period expiry. Terminal:
  /// [OutboundPipe.start] can never re-arm the pipe from here, so a late
  /// transport completion cannot resurrect a disposed instance.
  shutdown,
}

/// AM-1724 — how [OutboundPipe.shutdown] completed.
///
/// Shutdown reports a result rather than throwing: teardown callers
/// (logout, account switch, app shutdown) must not be forced into a
/// try/catch to make progress, and a degraded shutdown is still a
/// completed shutdown.
enum OutboundShutdownOutcome {
  /// Nothing was in flight — shutdown completed immediately.
  idle,

  /// An in-flight batch finished within the grace period.
  drained,

  /// The grace period expired with a batch still in flight. The send was
  /// detached, not cancelled: its rows keep their store state and are
  /// retried next session under the same event ids (at-least-once, server
  /// deduplicates). Nothing is marked sent on this path.
  timedOut,
}

/// Manages the outbound event lifecycle: enqueue → encode → batch → send.
class OutboundPipe {
  final EventStore _store;
  final OutboundTransport _transport;
  final CodecRegistry _codecs;
  final StatusTracker _statusTracker;
  final EventTypeRegistry _registry;
  final Batcher _batcher;
  final Clock _clock;
  final OutboundPipeLog? _onLog;

  /// Optional hook for app-layer side effects (contact status, message state, UI refresh).
  PostFlushCallback? onPostFlush;

  Timer? _batchTimer;

  /// Guard against overlapping flushes. AM-1724: this is a re-entrancy
  /// guard only — [_sendingDone] is the completion signal, so shutdown
  /// never has to poll it.
  bool _sending = false;

  /// AM-1724 — completes when the in-flight [_flush] leaves its `finally`,
  /// so [shutdown] can await the active send with a bounded timeout instead
  /// of spinning on [_sending]. Non-null exactly while [_sending] is true;
  /// both are assigned and cleared together, synchronously, so a shutdown
  /// racing the flush boundary can never observe a torn pair.
  Completer<void>? _sendingDone;

  /// AM-1724 — current lifecycle state. Every path that could start new
  /// work checks this, so "draining" genuinely means no new send.
  OutboundPipeLifecycle _lifecycle = OutboundPipeLifecycle.running;

  /// AM-1724 — non-null once [shutdown] has been called. Every caller
  /// awaits this same future, so concurrent and repeated shutdowns share
  /// one completion and one outcome.
  Completer<OutboundShutdownOutcome>? _shutdownCompleter;

  /// Diagnostic for the "outbound wedges until app restart" bug
  /// (macos-outbound-wedge-hung-batch-post): a stopwatch for the current
  /// in-flight flush, or `null` when nothing is in flight. A batch POST that
  /// never returns — a half-open connection after sleep / a network change,
  /// with no effective request timeout — leaves [_sending] stuck `true`
  /// because the `finally` never runs, so every later flush early-returns and
  /// the queue silently freezes until the process restarts. This lets [_flush]
  /// surface that stall instead of failing silently.
  Stopwatch? _sendingStopwatch;

  /// AM-2071 — suspension accounting for [_sendingStopwatch]'s send, reset with
  /// it. See [OutboundStallClock].
  OutboundStallClock? _stallClock;

  /// A skipped flush is logged as a probable stall once the in-flight send has
  /// exceeded this. Kept comfortably above a healthy batch round-trip (the
  /// intended POST timeout is ~10s) so ordinary flush concurrency never trips
  /// it.
  static const int _stallWarnAfterMs = 15000;

  final Duration _batchInterval;

  /// macos-outbound-wedge-hung-batch-post — hard ceiling on a single batch
  /// send. Defence-in-depth: even when a transport has no request timeout of
  /// its own (the app's injected `post` historically dropped it, and a
  /// half-open socket after sleep / a network change never returns), the pipe
  /// treats a send that exceeds this as a whole-batch failure and re-queues, so
  /// [_sending] is always released in `finally` and the queue can never wedge
  /// until restart. Kept well above the intended ~10s POST timeout so it only
  /// ever fires as a true backstop.
  final Duration _sendTimeout;

  /// AM-1724 — default upper bound on how long [shutdown] waits for an
  /// already in-flight batch. Sized for interactive teardown (logout,
  /// account switch): long enough that a healthy send well inside the
  /// ~10s POST timeout usually finishes, short enough that a user never
  /// watches an indefinite spinner. Injectable so tests are deterministic.
  static const Duration kDefaultShutdownGrace = Duration(seconds: 5);

  final Duration _shutdownGrace;

  /// PRD-229 B1 — wake signal for the periodic batch tick. `true` when rows
  /// may be waiting in the store; `false` lets the tick return without the
  /// per-tick store query that previously ran even on an empty queue.
  /// Starts `true` so a persisted backlog from a previous session is flushed.
  bool _maybeHasWork = true;

  /// AM-3011 — how long a SUBMITTED row is kept before the TTL sweep drops it.
  /// 7 days is the conservative end of the safe range: nothing in the pipe acts
  /// on a submitted row at any age (retries filter PENDING, requeue paths are
  /// inbound-only, `cp_outbound_events` is not in the chat backup), so the only
  /// consequence of sweeping one is a late ACK finding no row.
  static const Duration kDefaultSubmittedRetention = Duration(days: 7);

  /// AM-3011 — minimum spacing between TTL sweeps. The sweep rides the 500 ms
  /// batch tick, so it must throttle itself; roughly hourly is far more often
  /// than a 7-day TTL needs and still bounds a backlog's drain time.
  static const Duration kDefaultSubmittedSweepInterval = Duration(hours: 1);

  /// AM-3011 — rows deleted per sweep pass. A full pass means more remain and
  /// the throttle is released, so a 50k backlog drains over the following
  /// ticks instead of in one multi-second DELETE on the batch timer's isolate.
  static const int kDefaultSubmittedSweepBatch = 500;

  /// AM-3011 — how long after [start] the first sweep is held off.
  ///
  /// The sweep decides what is old from the DEVICE wall clock, and the network
  /// clock offset is a process-global that resets to 0 on every launch and is
  /// only corrected once the first server exchange lands. A device whose clock
  /// runs days fast would, without this, sweep genuinely live rows ~500 ms
  /// after launch, before anything could correct it. The grace also keeps the
  /// pass out of cold start, next to the decrypt storm.
  static const Duration kDefaultSubmittedSweepStartupGrace = Duration(minutes: 1);

  final Duration _submittedRetention;

  /// AM-3011 — the configured TTL, so a test can prove a wiring site actually
  /// threads [CommPipeConfig.submittedRetention] through. Both sites once
  /// omitted it, which left the kill switch unreachable from the host while
  /// the parameter and its documentation suggested otherwise.
  @visibleForTesting
  Duration get submittedRetention => _submittedRetention;

  final Duration _submittedSweepInterval;
  final int _submittedSweepBatch;
  final Duration _submittedSweepStartupGrace;

  /// AM-3011 — store clock time of the last sweep, or `null` when none has run
  /// yet. The first pass is gated by [_submittedSweepStartupGrace] rather than
  /// by this, so an idle device still sweeps within a minute of launch even
  /// though it may never see a second hour of uptime.
  DateTime? _lastSubmittedSweepAt;

  /// AM-3011 — the origin of the startup grace, as a monotonic elapsed time
  /// since the first [OutboundPipe] of this PROCESS was started.
  ///
  /// Process-wide, deliberately. Anchoring it to this instance's [start] meant
  /// every reconnect re-armed the minute — `quiesceForSuspend` disconnects, so
  /// each background→foreground cycle did — and a user whose foreground
  /// sessions are all shorter than the grace would then never sweep at all.
  /// That is close to the population this ticket is for. An account switch
  /// builds a new pipe and must not re-arm it either, which a static gets for
  /// free.
  ///
  /// A [Stopwatch], not a wall clock: the grace exists because the device
  /// clock may be wrong at cold start, so it must not be measured with it.
  static final Stopwatch _processSweepGraceClock = Stopwatch();

  /// Lets a test place the process clock at an arbitrary point; a [Stopwatch]
  /// has no setter.
  static Duration _processSweepGraceOffset = Duration.zero;

  static Duration get _sweepGraceElapsed => _processSweepGraceClock.elapsed + _processSweepGraceOffset;

  /// AM-3011 — rewinds the process-wide startup grace to [elapsed].
  ///
  /// Test-only, and required rather than convenient: the grace is static by
  /// design (see [_processSweepGraceClock]), so without this one test's elapsed
  /// time leaks into every later one in the same process.
  @visibleForTesting
  static void debugResetSubmittedSweepGrace({Duration elapsed = Duration.zero}) {
    _processSweepGraceClock
      ..stop()
      ..reset();
    _processSweepGraceOffset = elapsed;
  }

  /// AM-3011 — guards against a second sweep starting while one is in flight.
  /// The tick does not await the sweep (a sweep must never delay a send), so
  /// without this a slow pass would be re-entered every 500 ms.
  bool _submittedSweepInFlight = false;

  /// Wire event ids currently held in an in-memory flush batch: from
  /// [Batcher.buildBatch] to the end of [_flush], or until they are queued
  /// again. Replace-by-key must not delete these: `dequeueReady` is a
  /// non-mutating SELECT, so removing the SQLite row would not cancel an
  /// already-built send.
  final Set<String> _inFlightEventIds = <String>{};

  /// AM-5405 — those of them that were cancelled since. Their request cannot be called back, but no other one follows it.
  final Set<String> _cancelledInFlight = <String>{};

  /// Rows the transport holds ([EventResult.holdUntil]), by outbox id, each with the future that releases it.
  final Map<String, Future<void>> _held = <String, Future<void>>{};

  /// What is never stored; see [EventType.momentary].
  final MomentaryOutbox _momentary = MomentaryOutbox();

  void _dropMomentary(List<String> eventIds) {
    for (final String id in eventIds) {
      _statusTracker.advance(id, EventStatus.cancelled);
    }
  }

  /// The momentary events for the room that the stored ones in [batch] leave in a request.
  List<OutboundEnvelope> _takeMomentary(List<OutboundEnvelope> batch) {
    final (:List<OutboundEntry> due, :List<String> over) = _momentary.take(_batcher.config.maxBatchSize - batch.length);
    _dropMomentary(over);
    if (due.isEmpty) return const <OutboundEnvelope>[];
    // The answer goes by the event's id: one that a stored event has too would be taken for that.
    final Set<String> stored = <String>{for (final OutboundEnvelope it in batch) it.eventId};
    bool isDouble(OutboundEntry entry) => stored.contains(entry.logicalEventId);
    _dropMomentary(due.where(isDouble).map((OutboundEntry it) => it.eventId).toList(growable: false));
    return <OutboundEnvelope>[
      for (final OutboundEntry entry in due)
        if (!isDouble(entry))
          OutboundEnvelope(
            eventId: entry.logicalEventId!,
            storedEventId: entry.eventId,
            momentary: true,
            type: entry.type.wireValue,
            recipientAddr: entry.recipientAddr,
            encodedPayload: entry.encodedPayload,
            timestamp: entry.createdAt,
            metadata: entry.metadata,
          ),
    ];
  }

  /// Their one request is over: what it did not take is not sent again.
  void _settleMomentary(List<OutboundEnvelope> momentary, BatchResult result) {
    final Set<String> left = <String>{
      for (final EventResult it in result.eventResults)
        if (it.disposition == EventDisposition.rejected || it.disposition == EventDisposition.deferred) it.eventId,
    };
    for (final OutboundEnvelope envelope in momentary) {
      if (result.success && !left.contains(envelope.eventId)) {
        _statusTracker.advance(envelope.outboxId, EventStatus.sent);
        _statusTracker.advance(envelope.outboxId, EventStatus.deliveredNoAck);
      } else {
        _statusTracker.advance(envelope.outboxId, EventStatus.failed);
      }
    }
  }

  /// Whether [eventId] was sent and never stored: nothing here waits for its acknowledgement.
  bool hasSentMomentary(String eventId) => _momentary.hasTaken(eventId);

  void _hold(String outboxId, Future<void> until) {
    _held[outboxId] = until;
    // A later hold of the same row has its own future: an older one no longer releases it.
    void release() {
      if (!identical(_held[outboxId], until)) return;
      _held.remove(outboxId);
      _maybeHasWork = true;
    }

    unawaited(until.then((_) => release(), onError: (Object _) => release()));
  }

  OutboundPipe({
    required EventStore store,
    required OutboundTransport transport,
    required CodecRegistry codecs,
    required StatusTracker statusTracker,
    required Clock clock,
    required EventTypeRegistry registry,
    BatchConfig batchConfig = const BatchConfig(),
    Duration batchInterval = const Duration(milliseconds: 500),
    Duration sendTimeout = const Duration(seconds: 30),
    Duration shutdownGrace = kDefaultShutdownGrace,
    Duration submittedRetention = kDefaultSubmittedRetention,
    Duration submittedSweepInterval = kDefaultSubmittedSweepInterval,
    int submittedSweepBatch = kDefaultSubmittedSweepBatch,
    Duration submittedSweepStartupGrace = kDefaultSubmittedSweepStartupGrace,
    OutboundPipeLog? onLog,
    Future<void Function()?> Function()? acquireEncodeLease,
    Future<void> Function()? settleEncoded,
    Duration writeThroughPatience = const Duration(seconds: 5),
  }) : _store = store,
       _transport = transport,
       _codecs = codecs,
       _statusTracker = statusTracker,
       _registry = registry,
       _clock = clock,
       _batchInterval = batchInterval,
       _sendTimeout = sendTimeout,
       _shutdownGrace = shutdownGrace,
       _submittedRetention = submittedRetention,
       _submittedSweepInterval = submittedSweepInterval,
       _submittedSweepBatch = submittedSweepBatch,
       _submittedSweepStartupGrace = submittedSweepStartupGrace,
       _batcher = Batcher(store: store, config: batchConfig),
       _onLog = onLog,
       _acquireEncodeLease = acquireEncodeLease,
       _settleEncoded = settleEncoded,
       _writeThroughPatience = writeThroughPatience;

  /// AM-497 (PRD-332 D9) — see [CommPipeConfig.acquireEncodeLease].
  final Future<void Function()?> Function()? _acquireEncodeLease;

  /// AM-5305 — see [CommPipeConfig.settleEncoded].
  final Future<void> Function()? _settleEncoded;

  /// AM-5305 — how long a send waits for [_settleEncoded]. On a storage device that hangs it is short, until one call is in time.
  static const Duration _settlePatience = Duration(seconds: 5);
  static const Duration _shortSettlePatience = Duration(seconds: 1);
  Duration _settleWait = _settlePatience;

  /// AM-5305 — the calls that have not come back yet, whether a send still waits for them or not.
  final Set<Future<void>> _settling = <Future<void>>{};

  /// AM-5305 — those of [_settling] that took too long. Until all are back no other is made.
  final Set<Future<void>> _lateSettles = <Future<void>>{};
  bool get _isSettleStuck => _lateSettles.isNotEmpty;

  /// AM-5305 — whether [_settleStored] is at work, and whether events were stored since its last write began.
  bool _isSettlingStored = false;
  bool _hasStoredSince = false;

  /// AM-5305 — from [quiesceForSuspend] on no write is started: the host closes the key store off. Everything leaves all the same.
  /// Until [resumeFromSuspend], the next [start], or until somebody begins to encrypt again, which writes to that store itself.
  bool _isPaused = false;

  /// AM-5305 — raised by [discardRunning]: what was read or encoded before is not wanted any more.
  int _generation = 0;

  /// Start the periodic batch-send loop.
  ///
  /// AM-1724 — a no-op once [shutdown] has been requested. Without this a
  /// teardown racing a re-`start()` (account switch re-initialising while
  /// the old pipe drains) would re-arm the timer behind shutdown's back and
  /// resurrect a pipe whose store is about to close.
  void start() {
    if (_lifecycle != OutboundPipeLifecycle.running) {
      _log(LogLevel.warn, 'outbound start() ignored — pipe is ${_lifecycle.name}');
      return;
    }
    _batchTimer?.cancel();
    _maybeHasWork = true;
    _isPaused = false;
    // AM-3011 — the startup grace starts on the FIRST start of the process and
    // is never restarted. `start` is also the reconnect path, so restarting it
    // here would re-arm the grace on every background→foreground cycle and a
    // user with short foreground sessions would never sweep.
    if (!_processSweepGraceClock.isRunning) _processSweepGraceClock.start();
    _batchTimer = Timer.periodic(_batchInterval, (_) => unawaited(_onBatchTick()));
  }

  /// PRD-229 B1 — gated periodic tick: consume the wake signal, flush, and
  /// re-arm only when work remains. The flag is only ever set back to `true`
  /// after the flush (never assigned `false`), so an [enqueue] racing the
  /// in-flight flush can never have its wake signal overwritten.
  ///
  /// [hasPendingOutbound] (not the flush result) decides quiescence at the
  /// drain boundary because rows can exist without being flushable right now
  /// — retries waiting out their cooldown must keep the tick armed.
  Future<void> _onBatchTick() async {
    // AM-3011 — the TTL sweep hangs ABOVE the work gate on purpose.
    // `hasPendingOutbound()` counts PENDING rows only (AM-2559, by design), so
    // `_maybeHasWork` is false on exactly the idle devices carrying the worst
    // SUBMITTED backlog. A sweep inside the body below would never run there.
    // Deliberately not awaited: a sweep must never sit in front of a send.
    unawaited(_maybeSweepSubmitted());

    if (!_maybeHasWork) return;
    _maybeHasWork = false;
    try {
      final bool didWork = await _flush();
      if (didWork || _momentary.isNotEmpty || await _store.hasPendingOutbound(excluding: _held.keys.toSet())) {
        _maybeHasWork = true;
      }
    } catch (error) {
      // The signal was consumed before the flush — restore it so a store
      // error can never strand queued work until the next enqueue.
      _maybeHasWork = true;
      _log(LogLevel.warn, 'batch tick failed (will retry next tick): ${error.runtimeType}');
    }
  }

  /// AM-3011 — self-throttled TTL sweep of SUBMITTED outbound rows.
  ///
  /// Called from every tick but does real work at most once per
  /// [kDefaultSubmittedSweepInterval], and deletes at most
  /// [kDefaultSubmittedSweepBatch] rows per pass. A full pass releases the
  /// throttle so the next tick continues: a large backlog drains over a minute
  /// of 500 ms ticks rather than in one long DELETE.
  ///
  /// No reclaim runs here. The host already issues a truncating checkpoint on
  /// foreground resume, and SQLite does not return freed pages to the OS
  /// anyway — this bounds the table's growth, it does not shrink the file.
  ///
  /// It also folds the WAL back between passes, which bounds it DURING a
  /// drain — but only when no long-lived reader is attached. Measured at
  /// 50k × 1 KB with `wal_autocheckpoint = 0`: peak WAL 40.2 MB with no
  /// checkpoint, 0.4 MB with it, and **40.2 MB again with one persistent
  /// reader**, because a passive checkpoint cannot reclaim frames a reader
  /// still needs. The iOS NSE is exactly such a reader. The checkpoint stays
  /// passive regardless: never blocking the tick on someone else's read
  /// matters more than the bound, and it costs ~1.8 ms a pass. So treat this
  /// as "bounded on an unencumbered device", not as an invariant — a one-time
  /// drain on a device with a live reader can still reach tens of MB, which
  /// the host's own foreground truncate then reclaims.
  ///
  /// Never throws — the tick does not await it, so an unhandled error here
  /// would reach the zone instead of the caller.
  Future<void> _maybeSweepSubmitted() async {
    if (_submittedSweepInFlight) return;
    if (_lifecycle != OutboundPipeLifecycle.running) return;
    // A non-positive retention disables the sweep outright, so a host that
    // wants the old keep-forever behaviour has one knob and no edge cases.
    if (_submittedRetention <= Duration.zero || _submittedSweepBatch <= 0) return;

    _submittedSweepInFlight = true;
    try {
      final DateTime now = await _clock.now();

      // Startup grace. The sweep judges age from the device wall clock, whose
      // network offset is zero until the first server exchange corrects it, so
      // the first pass must not land in cold start. Measured on the monotonic
      // process clock, never on the wall clock this grace exists to distrust.
      if (_sweepGraceElapsed < _submittedSweepStartupGrace) return;

      final DateTime? last = _lastSubmittedSweepAt;
      if (last != null && now.difference(last) < _submittedSweepInterval) return;
      _lastSubmittedSweepAt = now;

      // AM-1724 — `_clock.now()` above is a suspension point, and shutdown only
      // waits on the in-flight SEND. Re-check HERE, before the DELETE: the
      // WRITE is the hazard. On account switch the host may already be closing
      // the store, or it may belong to the previous account. Guarding only the
      // checkpoint below would let the delete through and protect the cheap
      // half.
      //
      // `!= running`, matching the entry check — NOT `== shutdown`. `draining`
      // is a reachable third state: shutdown has been requested and has not
      // returned yet, and in it no new work may start. Testing only the
      // terminal state let a delete through that whole window.
      if (_lifecycle != OutboundPipeLifecycle.running) {
        _log(LogLevel.warn, 'submitted-row sweep reached its delete while ${_lifecycle.name} — not writing to a closing store');
        return;
      }

      final int removed = await _store.deleteSubmittedBefore(
        now.subtract(_submittedRetention).millisecondsSinceEpoch,
        limit: _submittedSweepBatch,
      );
      if (removed <= 0) return;

      // And again after it: the delete is itself a suspension point, so
      // shutdown can land inside it. This one protects the checkpoint.
      if (_lifecycle != OutboundPipeLifecycle.running) {
        _log(LogLevel.warn, 'submitted-row sweep finished while ${_lifecycle.name} — skipping the WAL checkpoint');
        return;
      }

      _log(LogLevel.info, 'swept $removed submitted outbound row(s) older than ${_submittedRetention.inDays}d');
      if (removed < _submittedSweepBatch) return;

      // The pass filled its budget, so more rows are almost certainly left.
      // Release the throttle so the next tick continues, and fold the WAL this
      // pass produced back into the main file first — a PASSIVE checkpoint,
      // which never waits on a reader and so cannot stall the tick. It also
      // reclaims nothing while a reader holds those frames; see the doc above.
      _lastSubmittedSweepAt = null;
      await _store.checkpoint();
    } catch (error) {
      _log(LogLevel.warn, 'submitted-row sweep failed (will retry): ${error.runtimeType}');
    } finally {
      _submittedSweepInFlight = false;
    }
  }

  /// Stop the batch-send loop.
  void stop() {
    _batchTimer?.cancel();
    _batchTimer = null;
    _dropMomentary(_momentary.clear());
  }

  /// Current lifecycle state (AM-1724). Exposed for diagnostics and for
  /// hosts that need to know a pipe is past the point of accepting sends.
  OutboundPipeLifecycle get lifecycle => _lifecycle;

  /// Shut down outbound processing within a bounded time (AM-1724).
  ///
  /// 1. Enter [OutboundPipeLifecycle.draining] atomically — from here no
  ///    new flush may start, whether from the periodic tick or a direct
  ///    [flush] call.
  /// 2. Cancel the batch timer, so nothing further is scheduled.
  /// 3. Await the in-flight send's completion signal, bounded by [grace]
  ///    (default [kDefaultShutdownGrace]).
  /// 4. Enter [OutboundPipeLifecycle.shutdown] and complete exactly once.
  ///
  /// Idempotent and concurrency-safe: every caller — repeated or
  /// simultaneous — awaits the same future and observes the same
  /// [OutboundShutdownOutcome]. Never throws on timeout; the degraded
  /// result is reported as [OutboundShutdownOutcome.timedOut] so teardown
  /// callers always make progress.
  ///
  /// Durability: this never deletes queued work and never marks anything
  /// sent. Rows not yet sent stay queued; a batch still in flight when
  /// [grace] expires keeps its store state and is retried next session
  /// under the same event ids, so delivery stays at-least-once and the
  /// server deduplicates. A send that completes after the timeout is
  /// ignored rather than applied — see [_flush].
  Future<OutboundShutdownOutcome> shutdown({Duration? grace}) {
    final Completer<OutboundShutdownOutcome>? existing = _shutdownCompleter;
    if (existing != null) return existing.future;

    final Completer<OutboundShutdownOutcome> completer = Completer<OutboundShutdownOutcome>();
    _shutdownCompleter = completer;
    // Transition BEFORE any await so a flush racing this call sees
    // `draining` at its synchronous entry check and never starts.
    _lifecycle = OutboundPipeLifecycle.draining;
    stop();
    unawaited(_drain(grace ?? _shutdownGrace, completer));
    return completer.future;
  }

  /// The bounded drain half of [shutdown]. Kept off [shutdown] itself so the
  /// lifecycle transition and timer cancellation happen synchronously with
  /// the caller, closing the "flush started between the two" race.
  Future<void> _drain(Duration grace, Completer<OutboundShutdownOutcome> completer) async {
    final Stopwatch elapsed = Stopwatch()..start();
    // Pessimistic default: if anything below throws before we classify the
    // outcome, callers still learn shutdown did not drain cleanly.
    OutboundShutdownOutcome outcome = OutboundShutdownOutcome.timedOut;

    // EVERY path completes the shared completer, including an unexpected
    // throw. `_drain` is deliberately unawaited, so an escaping exception
    // would otherwise strand every caller of `shutdown()` forever — the
    // precise failure mode this ticket exists to remove. The bound must
    // hold even when something inside the drain misbehaves, not only when
    // the transport does.
    try {
      final Completer<void>? inFlight = _sendingDone;
      // AM-5305 — the write beside the storing as well: the host may close the key store next. Not one that is late already.
      final List<Future<void>> writes = <Future<void>>[
        for (final Future<void> settling in _settling)
          if (!_lateSettles.contains(settling)) settling.catchError((Object _) {}),
      ];
      if ((inFlight == null || inFlight.isCompleted) && writes.isEmpty) {
        outcome = OutboundShutdownOutcome.idle;
      } else {
        try {
          await Future.wait<void>(<Future<void>>[if (inFlight != null) inFlight.future, ...writes]).timeout(grace);
          outcome = OutboundShutdownOutcome.drained;
        } on TimeoutException {
          outcome = OutboundShutdownOutcome.timedOut;
          _log(
            LogLevel.warn,
            'outbound shutdown timed out after ${grace.inMilliseconds}ms with a batch or the write behind it still in flight — '
            'detaching the send; its rows keep their queued state and are retried next session '
            '(at-least-once, deduplicated server-side by event id)',
          );
        }
      }

      // Cleanup is idempotent and independently guarded, so a failure here
      // is reported but never aborts the drain.
      try {
        stop();
      } catch (error) {
        _log(LogLevel.warn, 'outbound shutdown cleanup failed (shutdown still completes): ${error.runtimeType}');
      }
    } finally {
      _lifecycle = OutboundPipeLifecycle.shutdown;
      if (!completer.isCompleted) {
        completer.complete(outcome);
      }
      _log(
        outcome == OutboundShutdownOutcome.timedOut ? LogLevel.warn : LogLevel.info,
        'outbound shutdown complete: outcome=${outcome.name} durationMs=${elapsed.elapsedMilliseconds}',
      );
    }
  }

  /// Enqueue outbound events: one row/ticket per recipient and return
  /// tickets keyed by recipient address.
  ///
  /// When [eventId] is supplied, it is used as the wire envelope id for
  /// the (single-recipient) send instead of a freshly generated one.
  /// This is useful when the caller needs the wire id to match an id it
  /// already controls (e.g. a locally persisted message id, or an id that
  /// must align with an out-of-band push notification). The supplied
  /// value MUST be unique across the outbound store: a collision throws a
  /// [StateError] HERE, before any ticket is registered. (AM-2559 — the store
  /// itself keeps the first row and ignores a second with the same id, so
  /// without this check a ticket would be handed out for a payload that was
  /// never stored, and the row already under that id could advance it.)
  ///
  /// Multi-recipient reuse is allowed only by the registry's explicit
  /// [EventType.recipientScopedId] capability and a capable durable store.
  /// Each copy retains the wire UUID but has a separate local row and ticket.
  /// All ordinary IDs retain the global collision checks above.
  ///
  /// AM-1724 — enqueue policy across shutdown: an enqueue racing or
  /// following [shutdown] still encodes and persists its rows, but this
  /// pipe instance will never send them (no flush can start once draining).
  /// Persisting rather than rejecting is deliberate — the outbound store is
  /// durable, so the message is delivered by the next session instead of
  /// being lost at the teardown boundary. Callers that must not enqueue
  /// after teardown should check [lifecycle].
  ///
  /// With [momentary] an acknowledgement is treated like an event of a type
  /// with [EventType.momentary]: kept in memory, sent at most once. Any other
  /// type is refused: whether it may get lost is for the type to say.
  Future<Map<String, SendTicket>> enqueue({
    required EventType type,
    required Map<String, dynamic> payload,
    required List<String> recipients,
    SendOptions options = SendOptions.defaults,
    Map<String, dynamic> metadata = const {},
    String? eventId,
    bool momentary = false,
  }) async {
    // AM-5305 — before the first await: a wipe or a pause from here on is one that came meanwhile.
    final int generation = _generation;
    if (momentary && type != EventType.commPipeAck || type.momentary && (type.encrypt || type.recipientScopedId)) {
      throw ArgumentError('Only an acknowledgement, or a type marked momentary and not encrypted, can be kept in memory');
    }
    final MomentaryStart? momentaryStart = momentary || type.momentary ? _momentary.begin() : null;
    if (type.encrypt) _isPaused = false;
    final bool scoped = _registry.fromWireValue(type.wireValue)?.recipientScopedId == true;
    final EventStore store = _store;
    if (scoped) {
      if (eventId == null ||
          !isCanonicalLogicalEventId(eventId) ||
          recipients.isEmpty ||
          recipients.any((String peer) => peer.isEmpty) ||
          recipients.toSet().length != recipients.length ||
          options.replaceKey != null) {
        throw ArgumentError('Recipient-scoped sends require one captured UUID, unique recipients and no replace key');
      }
      if (store is! RecipientOutboxStore) throw UnsupportedError('Store has no recipient-scoped outbox capability');
    } else if (eventId != null && recipients.length > 1) {
      throw ArgumentError('eventId can only be supplied when sending to a single recipient (got ${recipients.length})');
    }
    final List<String> claims = eventId == null
        ? <String>[]
        : scoped
        ? recipients.map((String peer) => recipientDeliveryStorageId(eventId, peer)).toList()
        : <String>[eventId];
    if (eventId != null &&
        (claims.any(_suppliedIdsEnqueuing.contains) ||
            (scoped ? _suppliedIdsEnqueuing.contains(eventId) : _sharedLogicalEnqueues.containsKey(eventId)))) {
      throw StateError('eventId is already being enqueued; delivery identities must be unique');
    }
    _suppliedIdsEnqueuing.addAll(claims);
    if (scoped) _sharedLogicalEnqueues.update(eventId!, (int count) => count + 1, ifAbsent: () => 1);
    try {
      if (eventId != null) {
        if (scoped) {
          final RecipientOutboxStore deliveries = store as RecipientOutboxStore;
          if (await deliveries.hasOrdinaryOutboundEvent(eventId)) throw StateError('eventId collides with an ordinary outbound row');
          for (final String peer in recipients) {
            if (await deliveries.findOutboundDelivery(eventId, peer) != null) {
              throw StateError('eventId already exists for this recipient');
            }
          }
        } else if (await store.hasOutboundEvent(eventId)) {
          throw StateError('eventId "$eventId" is already in the outbound store; a supplied id must be unique');
        }
      }
      return await _enqueueResolved(
        type: type,
        payload: payload,
        recipients: recipients,
        options: options,
        metadata: metadata,
        eventId: eventId,
        recipientScoped: scoped,
        generation: generation,
        momentaryStart: momentaryStart,
      );
    } finally {
      _suppliedIdsEnqueuing.removeAll(claims);
      if (scoped) {
        final int remaining = _sharedLogicalEnqueues[eventId!]! - 1;
        if (remaining == 0) {
          _sharedLogicalEnqueues.remove(eventId);
        } else {
          _sharedLogicalEnqueues[eventId] = remaining;
        }
      }
    }
  }

  final Set<String> _suppliedIdsEnqueuing = <String>{};
  final Map<String, int> _sharedLogicalEnqueues = <String, int>{};

  Future<Map<String, SendTicket>> _enqueueResolved({
    required EventType type,
    required Map<String, dynamic> payload,
    required List<String> recipients,
    required SendOptions options,
    required Map<String, dynamic> metadata,
    required String? eventId,
    required bool recipientScoped,
    required int generation,
    required MomentaryStart? momentaryStart,
  }) async {
    final codec = _codecs.resolve(type, override: options.codec);
    final String groupId = recipientScoped ? eventId! : await _generateId();
    final ticketsByRecipient = <String, SendTicket>{};
    bool hasStoredEncrypted = false;

    try {
      for (final recipient in recipients) {
        final String resolvedEventId = eventId ?? await _generateId();
        // A momentary one has a name of its own, so nothing done to it can meet a stored event.
        final bool hasOwnName = recipientScoped || momentaryStart != null;
        final String storedId = recipientScoped
            ? recipientDeliveryStorageId(resolvedEventId, recipient)
            : momentaryStart != null
            ? 'momentary $resolvedEventId'
            : resolvedEventId;

        // PRD-235 IT-6 — register the ticket BEFORE encoding so a failed encode
        // can be surfaced as this recipient's terminal status (via the tracker's
        // central `changes` stream, which the app bridges to markRecipientFailed).
        final ticket = _statusTracker.trackRecipient(
          groupId: groupId,
          eventId: resolvedEventId,
          trackingId: hasOwnName ? storedId : null,
          recipientAddr: recipient,
          onCancelled: (cancelledEventId) {
            if (momentaryStart != null) return _momentary.remove(cancelledEventId);
            unawaited(_store.removeCompleted([cancelledEventId]));
          },
        );
        ticketsByRecipient[recipient] = ticket;
        // AM-5305 — the store was cleared meanwhile: nothing of this event is wanted any more.
        if (generation != _generation) {
          _statusTracker.advance(storedId, EventStatus.failed);
          continue;
        }

        // AM-497 (PRD-332 D9) — an encrypted event advances this peer's Signal session, which the push handler in another
        // process may advance too, so the encode (and the seqno that orders it) runs under the host's lease, one recipient at
        // a time: the push handler never waits behind a whole fan-out. Plaintext events touch no session and take no lease.
        void Function()? releaseEncodeLease;
        if (type.encrypt && _acquireEncodeLease != null) {
          releaseEncodeLease = await _takeEncodeLease();
          if (releaseEncodeLease == null) {
            _log(
              LogLevel.warn,
              'outbound encode skipped: the host lease is unavailable → recipient marked failed (fan-out continues): eventId=$resolvedEventId type=${type.wireValue}',
            );
            _statusTracker.advance(storedId, EventStatus.failed);
            continue;
          }
        }

        final String encoded;
        final int? seqno;
        try {
          // AM-5305 — cleared while it waited for the lease.
          if (generation != _generation) {
            _statusTracker.advance(storedId, EventStatus.failed);
            continue;
          }
          try {
            encoded = await codec.encode(payload, recipientId: recipient, type: type);
          } catch (error) {
            // PRD-235 IT-6 — one un-encryptable recipient (e.g. SessionNotEstablished
            // when its prekeys are exhausted / a degenerate bundle) must NOT abort
            // the whole fan-out. Previously this threw out of `enqueue`, so every
            // LATER recipient was never enqueued (the "group message reached only one
            // recipient" report). Fail THIS recipient's ticket via the tracker so it
            // emits on the central `changes` stream (→ markRecipientFailed) and
            // continue, so every other recipient still gets the message.
            _log(
              LogLevel.warn,
              'outbound encode failed → recipient marked failed (fan-out continues): eventId=$resolvedEventId type=${type.wireValue} error=${error.runtimeType}',
            );
            _statusTracker.advance(storedId, EventStatus.failed);
            continue;
          }
          if (generation != _generation) {
            _statusTracker.advance(storedId, EventStatus.failed);
            continue;
          }
          seqno = type.encrypt ? await _store.allocateSeqno(recipient) : null;
        } finally {
          _releaseEncodeLease(releaseEncodeLease);
        }

        final entryMetadata = <String, dynamic>{...metadata, 'groupId': groupId};

        int? inheritedCreatedAt;
        Set<String> overtaken = const <String>{};
        final String? replaceKey = momentaryStart != null ? null : options.replaceKey;
        if (replaceKey != null) {
          final List<OutboundEntry> superseded = await _store.findReplaceableByKey(replaceKey, recipient);
          // What it would replace is from after the wipe.
          if (generation != _generation) {
            _statusTracker.advance(storedId, EventStatus.failed);
            continue;
          }
          final List<OutboundEntry> removable = superseded
              .where((OutboundEntry e) => !_inFlightEventIds.contains(e.eventId))
              .toList(growable: false);
          overtaken = superseded.map((OutboundEntry e) => e.eventId).where(_inFlightEventIds.contains).toSet();
          if (removable.isNotEmpty) {
            // Preserve FIFO position: a replace must not push the message to the
            // end of the queue behind unrelated later sends.
            inheritedCreatedAt = removable.map((OutboundEntry e) => e.createdAt).reduce(min);
            final List<String> removableIds = removable.map((OutboundEntry e) => e.eventId).toList(growable: false);
            await _store.removeCompleted(removableIds);
            removableIds.forEach(_held.remove);
            for (final String id in removableIds) {
              _statusTracker.cancel(id);
            }
            _log(LogLevel.info, 'outbound superseded ${removableIds.length} queued entry(ies)');
          }
        }

        int createdAt = inheritedCreatedAt ?? await _timestamp();
        // The moment it tells of, however long it took to get here: a message written since is newer.
        if (momentaryStart != null) createdAt -= _momentary.since(momentaryStart).inMilliseconds;
        final entry = OutboundEntry(
          groupId: groupId,
          eventId: storedId,
          logicalEventId: hasOwnName ? resolvedEventId : null,
          type: type,
          recipientAddr: recipient,
          encodedPayload: encoded,
          createdAt: createdAt,
          priority: options.priority,
          metadata: entryMetadata,
          seqno: seqno,
          replaceKey: replaceKey,
        );

        if (generation != _generation) {
          _statusTracker.advance(storedId, EventStatus.failed);
          continue;
        }
        if (momentaryStart != null) {
          final bool isRunning = _lifecycle == OutboundPipeLifecycle.running;
          _dropMomentary(isRunning ? _momentary.add(entry, momentaryStart) : <String>[storedId]);
          _maybeHasWork = true;
          _log(LogLevel.debug, 'outbound, in memory only: eventId=$resolvedEventId eventName=${type.wireValue}');
          continue;
        }
        // "Is typing" never comes after the message that was typed.
        if (type.channel == EventChannel.message) _dropMomentary(_momentary.removeFor(recipient));
        if (eventId != null) _momentary.forget(eventId);
        try {
          await _store.enqueue(entry);
        } catch (_) {
          if (recipientScoped) _statusTracker.advance(storedId, EventStatus.failed);
          rethrow;
        }
        _maybeHasWork = true;
        if (type.encrypt) hasStoredEncrypted = true;
        if (overtaken.isNotEmpty) {
          // AM-5438 — the older ones are given up only now that the new one is stored. A request may have ended meanwhile, so the
          // store is asked again: what was sent stays as it is.
          final List<OutboundEntry> waiting = await _store.findReplaceableByKey(replaceKey!, recipient);
          await _withdraw(waiting.map((OutboundEntry e) => e.eventId).where(overtaken.contains).toList(growable: false));
        }
        // Correlate sends and rejections by wire ID (AM-1936). Never format
        // payloads, recipient addresses or ACK contents for diagnostics.
        if (type == EventType.commPipeAck) {
          _log(LogLevel.debug, 'outbound ack: eventId=$resolvedEventId');
        } else {
          final bool isSteadyState = metadata['keepalive'] == true || type == EventType.commPipeHeartbeat;
          _log(isSteadyState ? LogLevel.debug : LogLevel.info, 'outbound: eventId=$resolvedEventId eventName=${type.wireValue}');
        }
      }
    } finally {
      // Also when the next one could not be stored.
      if (_settleEncoded != null && hasStoredEncrypted) unawaited(_settleStored());
    }
    return ticketsByRecipient;
  }

  /// AM-497 — asks the host for the encode lease. A host that throws counts as "not available": the recipient fails (the
  /// app can resend it), which is safe, where encrypting without the lease would not be.
  Future<void Function()?> _takeEncodeLease() async {
    try {
      return await _acquireEncodeLease!();
    } catch (error) {
      _log(LogLevel.warn, 'encode lease request failed: ${error.runtimeType}');
      return null;
    }
  }

  void _releaseEncodeLease(void Function()? release) {
    if (release == null) return;
    try {
      release();
    } catch (error) {
      _log(LogLevel.error, 'encode lease release failed: ${error.runtimeType}');
    }
  }

  /// Generate a wire-compatible event id using the same scheme the pipe
  /// uses internally. Callers that want to pre-allocate an id (e.g. to
  /// align it with a local DB row that gets persisted before [enqueue]
  /// is called) can use this so the format and ordering invariants stay
  /// in sync with the pipe.
  Future<String> generateEventId() => _generateId();

  /// Cancels every still-queued outbound entry whose metadata holds
  /// [metadataKey] equal to [metadataValue], and returns how many were
  /// cancelled.
  ///
  /// Entries already built into an in-flight batch are not counted: their
  /// request cannot be called back and may still succeed. When it does not,
  /// or has not begun yet, they are cancelled then and not sent (AM-5405).
  Future<int> cancelPendingByMetadata(String metadataKey, String metadataValue) async {
    final List<String> momentary = _momentary.removeByMetadata(metadataKey, metadataValue);
    _dropMomentary(momentary);
    return momentary.length + await _withdraw(await _store.findPendingEventIdsByMetadata(metadataKey, metadataValue));
  }

  /// Takes [pending] out of the queue and returns how many were taken out at once; the others are on their way (AM-5405).
  Future<int> _withdraw(List<String> pending) async {
    final List<String> removable = pending.where((String id) => !_inFlightEventIds.contains(id)).toList(growable: false);
    final List<String> underWay = pending.where(_inFlightEventIds.contains).toList(growable: false);
    _cancelledInFlight.addAll(underWay);
    if (removable.isNotEmpty) {
      await _store.removeCompleted(removable);
      removable.forEach(_held.remove);
      for (final String id in removable) {
        _statusTracker.cancel(id);
      }
      _log(LogLevel.info, 'outbound cancelled ${removable.length} queued entry(ies)');
    }
    // As submitted they are not sent again either when this process ends before the answer.
    for (final String id in underWay) {
      await _store.updateOutboundStatus(id, EventStatus.sent);
    }
    return removable.length;
  }

  /// The request is over and [outboxId] has not left: it is queued again, or gone if it was cancelled meanwhile (AM-5405).
  Future<void> _backToQueue(String outboxId) async {
    _inFlightEventIds.remove(outboxId);
    if (!_cancelledInFlight.remove(outboxId)) return _statusTracker.advance(outboxId, EventStatus.queued);
    await _store.removeCompleted(<String>[outboxId]);
    _statusTracker.advance(outboxId, EventStatus.cancelled);
  }

  /// Force an immediate flush (used during call accept and similar
  /// time-critical paths). Bypasses the periodic tick's wake-signal gate.
  Future<void> flush() async {
    await _flush();
  }

  /// AM-5305 — for a host about to be suspended: starts no write to the key store any more and waits, [timeout] at most, for one
  /// that runs. What leaves meanwhile leaves without.
  Future<void> quiesceForSuspend({required Duration timeout}) async {
    _isPaused = true;
    _dropMomentary(_momentary.clear());
    if (_isSettleStuck) return;
    try {
      await Future.wait<void>(<Future<void>>[
        for (final Future<void> settling in _settling) settling.catchError((Object _) {}),
      ]).timeout(timeout);
    } on TimeoutException {
      // The key store is then left out of the pause.
    }
  }

  /// AM-5305 — the host is back.
  void resumeFromSuspend() => _isPaused = false;

  /// AM-5305 — for a host that clears the store: a batch in hand is not sent any more, and an event in hand not stored.
  void discardRunning() {
    _generation++;
    _dropMomentary(_momentary.clear());
    _cancelledInFlight.clear();
  }

  /// AM-5305 — an unknown type counts as encrypted, and so does an event with a sequence number, which only those get.
  bool _isEncrypted(OutboundEnvelope envelope) => envelope.seqno != null || (_registry.fromWireValue(envelope.type)?.encrypt ?? true);

  /// AM-5305 — settles the state of events right after they are stored, beside everything else: a batch may be long in coming, and
  /// until then nothing else would do it. Events stored while it is at work share one more write.
  Future<void> _settleStored() async {
    _hasStoredSince = true;
    if (_isSettlingStored) return;
    _isSettlingStored = true;
    while (_hasStoredSince && !_isSettleStuck && !_isPaused && _lifecycle == OutboundPipeLifecycle.running) {
      _hasStoredSince = false;
      await _settle();
    }
    _isSettlingStored = false;
  }

  /// AM-5305 — the state the events encoded so far were encoded with is on the storage device, once for all of them. Returns
  /// whether it is. When it cannot be done, or not in time, they are sent all the same.
  Future<bool> _settle() async {
    if (_isSettleStuck) {
      _log(LogLevel.debug, 'outbound: events go on without the state behind them written through, the last write still hangs');
      return false;
    }
    try {
      final Future<void> settling = _settleEncoded!();
      _settling.add(settling);
      settling.whenComplete(() => _settling.remove(settling)).ignore();
      await settling.timeout(
        _settleWait,
        onTimeout: () {
          _lateSettles.add(settling);
          settling.whenComplete(() => _lateSettles.remove(settling)).ignore();
          throw TimeoutException('settleEncoded', _settleWait);
        },
      );
      _settleWait = _settlePatience;
      return true;
    } catch (error) {
      if (_isSettleStuck) _settleWait = _shortSettlePatience;
      _log(
        LogLevel.warn,
        'outbound: events go on before the state behind them is written through: ${error.runtimeType}'
        '${_isSettleStuck ? ' (the write, or its turn in the store, takes too long; the next ones do not wait for it)' : ''}',
      );
      return false;
    }
  }

  /// AM-5689 — how long a request with acknowledgements waits for the store to be written through.
  final Duration _writeThroughPatience;

  /// AM-5689 — a write through that took longer. Until it is back no other is begun.
  Future<void>? _lateWriteThrough;

  /// AM-5689 — how often in a row it has failed.
  int _failedWriteThroughs = 0;
  static const int _mostFailedWriteThroughs = 3;

  /// AM-5689 — whether the events that the acknowledgements in [batch] stand for are on the storage device: once one has left, the
  /// server deletes its copy. After [_mostFailedWriteThroughs] in a row they leave all the same, else everything would come again and
  /// again.
  Future<bool> _mayAcknowledge(List<OutboundEnvelope> batch) async {
    final EventStore store = _store;
    if (store is! WriteThroughEventStore || !batch.any(_isAcknowledgement)) return true;
    try {
      if (_lateWriteThrough != null) throw TimeoutException('the last write through still runs');
      final Future<void> writing = (store as WriteThroughEventStore).writeThrough();
      await writing.timeout(
        _writeThroughPatience,
        onTimeout: () {
          _lateWriteThrough = writing;
          writing.whenComplete(() => _lateWriteThrough = null).ignore();
          throw TimeoutException('writeThrough', _writeThroughPatience);
        },
      );
      _failedWriteThroughs = 0;
      return true;
    } catch (error) {
      if (++_failedWriteThroughs == _mostFailedWriteThroughs) {
        _log(LogLevel.warn, 'outbound: acknowledgements go on, the store cannot be written through: ${error.runtimeType}');
      }
      return _failedWriteThroughs >= _mostFailedWriteThroughs;
    }
  }

  bool _isAcknowledgement(OutboundEnvelope envelope) => envelope.type == EventType.commPipeAck.wireValue;

  /// Returns `true` when a non-empty batch was processed (successfully or
  /// not), `false` when there was nothing to send or a flush was already in
  /// flight.
  Future<bool> _flush() async {
    // AM-1724 — synchronous gate: once shutdown has been requested no new
    // send may start, so the drain below is waiting on a set that can only
    // shrink. Checked before the re-entrancy guard so a draining pipe is
    // never reported as "a flush was already in flight".
    if (_lifecycle != OutboundPipeLifecycle.running) return false;
    if (_sending) {
      _logStallIfOverdue();
      return false;
    }
    _sending = true;
    // Paired with `_sending` and cleared together in `finally` — this is the
    // signal `shutdown` awaits, replacing the old 10ms busy-poll.
    final Completer<void> sendingDone = Completer<void>();
    _sendingDone = sendingDone;
    _sendingStopwatch = Stopwatch()..start();
    _stallClock = OutboundStallClock(tick: _batchInterval);
    final int generation = _generation;
    bool isMoreWaiting = false;
    bool mustStay() => generation != _generation || _lifecycle == OutboundPipeLifecycle.shutdown;

    try {
      final List<OutboundEnvelope> batch = await _batcher.buildBatch(excluding: _held.keys.toSet());
      if (batch.isEmpty && _momentary.isEmpty) return false;
      if (mustStay()) return true;

      for (final envelope in batch) {
        _inFlightEventIds.add(envelope.outboxId);
        if (envelope.storedEventId != null && _statusTracker.getTicket(envelope.outboxId) == null) {
          _statusTracker.trackRecipient(
            groupId: envelope.eventId,
            eventId: envelope.eventId,
            recipientAddr: envelope.recipientAddr,
            trackingId: envelope.outboxId,
            onCancelled: (String id) => unawaited(_store.removeCompleted(<String>[id])),
          );
        }
        _statusTracker.advance(envelope.outboxId, EventStatus.sending);
      }

      // AM-5305 — the batch was read before, so all of it was encoded before this. It does not ask what [_settleStored] has done
      // already: one more small write is cheaper than being wrong about it, and another process may have queued the rows.
      if (_settleEncoded != null && !_isPaused && batch.any(_isEncrypted)) await _settle();
      if (!await _mayAcknowledge(batch) && !mustStay()) {
        for (final OutboundEnvelope envelope in batch.where(_isAcknowledgement).toList()) {
          batch.remove(envelope);
          await _backToQueue(envelope.outboxId);
        }
        _maybeHasWork = true;
      }
      // AM-5405 — what was cancelled during that wait has not left, and does not.
      for (final OutboundEnvelope envelope in batch.toList()) {
        if (mustStay() || !_cancelledInFlight.contains(envelope.outboxId)) continue;
        batch.remove(envelope);
        await _backToQueue(envelope.outboxId);
      }
      if (mustStay()) {
        // Nothing went out, and nobody is left with `sending`. After a wipe the store tells what is still there: rows it could not
        // clear, or a new event under the same id.
        for (final OutboundEnvelope envelope in batch) {
          final bool isStored =
              generation == _generation || await _store.hasOutboundEvent(envelope.outboxId).catchError((Object _) => false);
          _statusTracker.advance(envelope.outboxId, isStored ? EventStatus.queued : EventStatus.failed);
        }
        return true;
      }
      // Last and only now: no stored event waits for one of these, and none of them is on its way when nothing goes out.
      final List<OutboundEnvelope> momentary = _takeMomentary(batch);
      if (batch.isEmpty && momentary.isEmpty) return true;
      for (final OutboundEnvelope envelope in momentary) {
        _statusTracker.advance(envelope.outboxId, EventStatus.sending);
      }

      BatchResult result;
      try {
        result = await _transport.sendBatch(<OutboundEnvelope>[...batch, ...momentary]).timeout(_sendTimeout);
      } on TimeoutException {
        _log(
          LogLevel.warn,
          'outbound sendBatch did not complete within ${_sendTimeout.inSeconds}s — treating as whole-batch failure '
          '(a stalled POST on a half-open socket would otherwise wedge the queue until restart); re-queueing for retry',
        );
        result = BatchResult(
          serverTimestamp: 0,
          recipientResults: const <RecipientResult>[],
          success: false,
          error: 'sendBatch timed out after ${_sendTimeout.inSeconds}s',
        );
      } catch (e) {
        _log(LogLevel.warn, 'outbound transport threw on sendBatch; treating as whole-batch failure: ${e.runtimeType}');
        result = BatchResult(serverTimestamp: 0, recipientResults: const <RecipientResult>[], success: false, error: e.toString());
      }

      // Also after a shutdown: no store knows of them, and nobody else ends their tickets.
      _settleMomentary(momentary, result);

      // AM-1724 — the grace period expired and shutdown already completed
      // while this send was in flight. Applying the result now would mutate
      // a store the host is closing (and, on account switch, one belonging
      // to the previous account). Drop the result instead: every row keeps
      // the state it had, so nothing is marked sent on a detached send and
      // the batch is retried next session under the same event ids.
      if (_lifecycle == OutboundPipeLifecycle.shutdown) {
        _log(
          LogLevel.warn,
          'outbound batch completed after shutdown finished — result ignored, '
          '${batch.length} envelope(s) stay queued for retry (success=${result.success})',
        );
        return true;
      }

      // AM-3697 — events the transport held back to keep the body under the
      // size limit (or after a 413) never went on the wire. They are not an
      // attempt and not sent: leave the row PENDING with its attempt count
      // and cooldown untouched so the next flush picks them up.
      final Set<String> deferredIds = result.deferredEventIds.intersection(<String>{for (final OutboundEnvelope it in batch) it.eventId});
      if (deferredIds.isNotEmpty) {
        final Map<String, Future<void>> holds = <String, Future<void>>{
          for (final EventResult r in result.eventResults)
            if (deferredIds.contains(r.eventId) && r.holdUntil != null) r.eventId: r.holdUntil!,
        };
        final int overLimit = deferredIds.length - holds.length;
        if (overLimit > 0) {
          _log(LogLevel.info, 'outbound deferred $overLimit of ${batch.length} event(s) to the next batch (body size limit)');
        }
        if (holds.isNotEmpty) {
          _log(LogLevel.info, 'outbound held ${holds.length} of ${batch.length} event(s) until released');
        }
        for (final OutboundEnvelope envelope in batch) {
          if (!deferredIds.contains(envelope.eventId)) continue;
          final Future<void>? until = holds[envelope.eventId];
          if (until != null && !_cancelledInFlight.contains(envelope.outboxId)) _hold(envelope.outboxId, until);
          await _backToQueue(envelope.outboxId);
        }
      }

      final Map<String, EventResult> eventResultMap = {for (final er in result.eventResults) er.eventId: er};
      if (result.success) {
        for (final envelope in batch) {
          if (deferredIds.contains(envelope.eventId)) continue;
          final EventResult? eventResult = eventResultMap[envelope.eventId];

          if (eventResult?.disposition == EventDisposition.rejected) {
            await _store.removeCompleted(<String>[envelope.outboxId]);
            _statusTracker.advance(envelope.outboxId, EventStatus.failed);
            continue;
          }

          final EventType? eventType = _registry.fromWireValue(envelope.type);
          final bool needsAck = eventType?.ack == EventAck.needsAck;

          if (needsAck) {
            await _store.updateOutboundStatus(envelope.outboxId, EventStatus.sent, sentAt: result.serverTimestamp, sendAttempts: 1);
            _statusTracker.advance(envelope.outboxId, EventStatus.sent);
          } else {
            await _store.removeCompleted(<String>[envelope.outboxId]);
            _statusTracker.advance(envelope.outboxId, EventStatus.sent);
            _statusTracker.advance(envelope.outboxId, EventStatus.deliveredNoAck);
          }
        }
        isMoreWaiting = deferredIds.isEmpty && batch.length >= _batcher.config.maxBatchSize;
      } else {
        final int maxAttempts = _batcher.config.maxAttempts;
        for (final envelope in batch) {
          if (deferredIds.contains(envelope.eventId)) continue;
          // What was decided about this one holds, whatever became of the request for the others.
          if (eventResultMap[envelope.eventId]?.disposition == EventDisposition.rejected) {
            await _store.removeCompleted(<String>[envelope.outboxId]);
            _statusTracker.advance(envelope.outboxId, EventStatus.failed);
            continue;
          }
          final int newAttempts = await _store.incrementSendAttempts(envelope.outboxId);
          final int limit = maxAttempts + (kCallEndTypes.contains(envelope.type) ? kCallEndQuickRetries : 0);
          if (newAttempts >= limit && !_cancelledInFlight.contains(envelope.outboxId)) {
            _log(LogLevel.warn, 'outbound permanently failed after $newAttempts attempt(s): eventId=${envelope.eventId}');
            await _store.removeCompleted(<String>[envelope.outboxId]);
            _statusTracker.advance(envelope.outboxId, EventStatus.failed);
          } else {
            _log(LogLevel.info, 'outbound transient failure attempt=$newAttempts: eventId=${envelope.eventId}');
            // Re-queue: keep the ticket alive so the next attempt can advance
            // it through `sending` → `sent` (or `failed` once the budget is
            // exhausted). Emitting `EventStatus.failed` here would be terminal
            // (closes the stream and removes the ticket from the tracker),
            // orphaning subsequent retry attempts.
            await _backToQueue(envelope.outboxId);
          }
        }
      }

      if (onPostFlush != null) {
        try {
          await onPostFlush!(<OutboundEnvelope>[...batch, ...momentary], result);
        } catch (e) {
          // Best-effort: don't let callback failures break the flush cycle.
        }
      }
      return true;
    } finally {
      _inFlightEventIds.clear();
      _cancelledInFlight.clear();
      _sending = false;
      _sendingStopwatch = null;
      _stallClock = null;
      _sendingDone = null;
      // Never conditional: a shutdown awaiting this completer must be
      // released on the exception path too, or the bound is only a bound
      // for the happy path.
      if (!sendingDone.isCompleted) sendingDone.complete();
      // AM-5689 — a full request has got through: what did not fit goes at once, not a request at every tick. A smaller one had all there
      // was, and what came since waits for the tick, so that it goes together.
      if (isMoreWaiting && (_batchTimer?.isActive ?? false)) {
        _maybeHasWork = true;
        unawaited(_onBatchTick());
      }
    }
  }

  /// ACKs for shared IDs require the authenticated sender's exact address.
  /// A missing/foreign recipient can never settle a sibling delivery.
  Future<void> onDelivered(String eventId, {String? recipientAddr}) async {
    final EventStore store = _store;
    String storedId = eventId;
    if (store is RecipientOutboxStore && !await (store as RecipientOutboxStore).hasOrdinaryOutboundEvent(eventId)) {
      if (recipientAddr == null) return;
      final OutboundEntry? row = await (store as RecipientOutboxStore).findOutboundDelivery(eventId, recipientAddr);
      if (row == null) return;
      storedId = row.eventId;
      await restoreRecipientTicket(eventId, recipientAddr);
    }
    _statusTracker.advance(storedId, EventStatus.delivered);
    await store.removeCompleted(<String>[storedId]);
  }

  Future<bool> hasPersistedEvent(String eventId, {String? recipientAddr}) async {
    final EventStore store = _store;
    if (recipientAddr != null && store is RecipientOutboxStore) {
      final RecipientOutboxStore deliveries = store as RecipientOutboxStore;
      return await deliveries.hasOrdinaryOutboundEvent(eventId) || await deliveries.findOutboundDelivery(eventId, recipientAddr) != null;
    }
    return store.hasOutboundEvent(eventId);
  }

  /// Restore tracking from durable DATA, not a new send or encryption grant.
  Future<SendTicket?> restoreRecipientTicket(String eventId, String recipientAddr) async {
    final EventStore store = _store;
    if (store is! RecipientOutboxStore) throw UnsupportedError('Store has no recipient-scoped outbox capability');
    final OutboundEntry? row = await (store as RecipientOutboxStore).findOutboundDelivery(eventId, recipientAddr);
    if (row == null) return null;
    final SendTicket? tracked = _statusTracker.getTicket(row.eventId);
    if (tracked != null) return tracked;
    final SendTicket ticket = _statusTracker.trackRecipient(
      groupId: row.groupId,
      eventId: row.logicalEventId ?? row.eventId,
      recipientAddr: row.recipientAddr,
      trackingId: row.logicalEventId == null ? null : row.eventId,
      onCancelled: (String id) => unawaited(store.removeCompleted(<String>[id])),
    );
    if (row.status == EventStatus.sent) _statusTracker.advance(row.eventId, EventStatus.sent);
    return ticket;
  }

  Future<String> _generateId() async => const Uuid().v7(config: V7Options(await _timestamp(), null));

  Future<int> _timestamp() async => (await _clock.now()).millisecondsSinceEpoch;

  void dispose() {
    stop();
  }

  /// Reports a flush skipped because the previous batch send is still in
  /// flight past [_stallWarnAfterMs]. Silent under normal concurrency (a
  /// healthy send resolves well under the threshold).
  ///
  /// AM-2071 — the stopwatch counts wall-clock time, suspension included, so
  /// only the running time [OutboundStallClock] leaves after subtracting
  /// suspended stretches can be reported as a stall (warn). A threshold crossed
  /// only because the machine slept is logged at info, with no causal claim.
  void _logStallIfOverdue() {
    final Stopwatch? sw = _sendingStopwatch;
    final OutboundStallClock? clock = _stallClock;
    if (sw == null || clock == null) return;
    final int elapsedMs = sw.elapsedMilliseconds;
    clock.check(elapsedMs);
    final ({bool stalled, String message})? report = outboundStallReport(
      elapsedMs: elapsedMs,
      suspendedMs: clock.suspendedMs,
      thresholdMs: _stallWarnAfterMs,
    );
    if (report == null) return;
    _log(report.stalled ? LogLevel.warn : LogLevel.info, report.message);
  }

  /// AM-1724 — `_onLog` is a HOST-INJECTED sink, so it is host code running
  /// inside the pipe's control flow. A sink that throws must never change
  /// what the pipe does; before this guard a throwing sink on the shutdown
  /// timeout path aborted `_drain` before it completed the shared completer,
  /// which reintroduced the exact "shutdown hangs forever" failure this
  /// ticket removes. Logging is diagnostics — it fails silently by design.
  void _log(LogLevel level, String message) {
    try {
      _onLog?.call(level, message);
    } catch (_) {
      // Intentionally swallowed: see above. There is nowhere to report a
      // failing logger to except the logger.
    }
  }
}
