import 'dart:async';
import 'dart:math' as math;

import '../codec/codec_decrypt_failure.dart';
import '../codec/codec_registry.dart';
import '../codec/decode_rejected_exception.dart';
import 'package:comm_pipe/src/inbound/inbound_queue_settlement.dart';
import 'package:pipe_log/pipe_log.dart';
import 'package:uuid/uuid.dart';

import '../heartbeat/heartbeat_controller.dart';
import '../outbound/outbound_pipe.dart';
import '../outbound/send_options.dart';
import '../store/event_store.dart';
import '../time/clock.dart';
import '../transport/fetch_drain_result.dart';
import '../transport/fetch_inbound_transport.dart';
import '../transport/inbound_transport.dart';
import '../types/envelope.dart';
import '../types/event_ack.dart';
import '../types/event_channel.dart';
import '../types/event_type.dart';
import '../types/event_type_registry.dart';
import '../types/inbound_entry_status.dart';
import '../types/messages/ack_message.dart';
import '../types/messages/heartbeat_message.dart';
import 'dedup_tracker.dart';
import 'dispatcher.dart';
import 'parked_inbound.dart';
import 'quarantined_inbound_event.dart';

typedef InboundPipeLog = LogFn;

/// Manages the inbound event lifecycle: receive → dedup → store → decode → dispatch.
class InboundPipe {
  final InboundTransport _transport;
  final FetchInboundTransport? _fetchTransport;
  final EventStore _store;
  final CodecRegistry _codecs;
  final Dispatcher _dispatcher;
  final OutboundPipe _ackOutbound;
  final EventTypeRegistry _registry;
  final DedupTracker _dedup;
  final Clock _clock;
  final InboundPipeLog? _onLog;

  // PRD-CP-43 — self-heartbeat liveness probe. `null` when the feature is
  // disabled (the default), in which case every heartbeat hook is a
  // null-safe no-op and the pipe behaves exactly as pre-CP-43.
  HeartbeatController? _heartbeat;

  /// PRD-CP-43 — resolves this device's own address (registration id) so
  /// the heartbeat can be addressed to self. `null` ⇒ heartbeat disabled.
  final String Function()? _selfAddrProvider;

  /// PRD-CP-43 — monotonic per-session heartbeat counter (log correlation).
  int _heartbeatSeq = 0;

  /// PRD-CP-43 — dedicated sink for heartbeat/watchdog log lines. When
  /// `null`, heartbeat logs fall back to [_onLog] (the inbound channel),
  /// so behaviour is unchanged for consumers that don't wire it.
  final InboundPipeLog? _heartbeatOnLog;

  StreamSubscription<RawInboundEvent>? _realtimeSub;

  /// Frames the transport saw, including ones it does not put on [events]
  /// (presence pings, protocol traffic). Those still prove the socket is
  /// alive; the heartbeat must not tear it down for being "idle".
  StreamSubscription<void>? _livenessSub;
  StreamSubscription<RawInboundEvent>? _fetchSub;
  Timer? _processTimer;
  bool _processing = false;

  /// PRD-235 IT-2a — wall-clock (ms) of the last quarantine TTL sweep, so the
  /// sweep is throttled to [_quarantineSweepIntervalMs].
  int _lastQuarantineSweepAtMs = 0;

  /// PRD-224 — completes when the in-flight [processQueue] pass exits, so a
  /// concurrent caller can wait and then run its own pass instead of being
  /// silently dropped.
  Completer<void>? _processingDone;
  bool _stopping = false;

  /// AM-1724 — set when [shutdown]'s bounded wait RESOLVES (either path),
  /// and never cleared. It means "the wait is over, the host may now close
  /// the store", not merely "shutdown was called": a pass that finishes
  /// inside the grace period must be allowed to commit its rows normally.
  ///
  /// Distinct from [_stopping], which [stop] also sets and [start] clears —
  /// that is a reversible pause after which a manual [processQueue] is
  /// legitimate, so it is the wrong signal for "the store may be gone".
  ///
  /// A pass detached by the grace period checks this before dispatching or
  /// writing, so it cannot touch a store the host has closed.
  bool _shutdownRequested = false;

  /// Set by [haltForSuspend], cleared by [start]. While set, a pass takes no
  /// new rows and stops at the next event boundary.
  ///
  /// Distinct from [_stopping]: that one only stops the transports and the
  /// timer, and a pass already running carries on to the end of its batch —
  /// decrypting every row in it. On iOS that decryption reads and commits the
  /// Signal key store after the pause edge has declared the process quiet,
  /// which is what a `0xdead10cc` is killed for.
  bool _haltedForSuspend = false;

  // PRD-CP-38 — track the realtime transport's connection state across
  // [processQueue] ticks so we can fire a fetch-drain on the rising
  // edge (post-reconnect recovery). The first connect after [start]
  // is handled directly by [start] itself; this field covers
  // subsequent reconnects observed by the periodic timer.
  bool _wasRealtimeConnected = false;

  // AM-2711 — the edge above only sees a reconnect in which the transport
  // reported `isConnected == false` in between. A reconnect the Pusher client
  // drives ITSELF (pong timeout, peer close, the ladder's refresh) keeps
  // `isConnected == true` from start to finish — PRD-253 WS-3 deliberately does
  // not clear it — so that edge never fired, the PRD-87 catch-up drain never
  // ran, and whatever the server pushed into the dead socket stayed stranded
  // server-side. A switch from Wi-Fi to mobile data can therefore delay
  // delivery until the next retry. Track transport lifecycle events directly
  // in [_onTransportConnectionEvent].
  StreamSubscription<InboundTransportConnectionState>? _connectionEventsSub;

  /// AM-2711 — a connection has been established since [start].
  bool _realtimeEstablished = false;

  /// AM-2711 — the transport reported `connecting` / `disconnected` after
  /// [_realtimeEstablished]; the next `connected` is a reconnect.
  bool _realtimeInterrupted = false;

  /// AM-2711 — pending while a reconnect's catch-up drain waits for the channel
  /// to deliver again; see [_armReconnectDrain].
  Timer? _reconnectDrainTimer;

  /// AM-2711 — upper bound on that wait; see [_armReconnectDrain].
  final Duration _reconnectDrainFallback;

  // PRD-CP-38 — re-entrancy guard for [_maybeDrainFetchTransport].
  // The fetch transport itself coalesces concurrent calls, but this
  // belt-and-braces field prevents an in-flight drain from being
  // re-queued while it is still running (e.g. when the auto-trigger
  // fires both on first-connect and on the next [processQueue] tick).
  //
  // PRD-125 §9.2.1 — promoted from `bool` to `Future<int>?` so the
  // public [drainPending] API can coalesce a concurrent forced caller
  // onto the in-flight drain and return the same emitted count rather
  // than a no-op `0`. Existing internal callers continue to use
  // `unawaited(...)` and observe identical behaviour.
  Future<int>? _drainInFlight;

  /// PRD-235 IT-2b — when this returns true, a `needsAck` event is ACKed only
  /// AFTER its codec.decode succeeds, so a ciphertext we cannot decrypt is left
  /// un-ACKed for the server to redeliver instead of being acknowledged and
  /// lost. Re-evaluated per event so a remote flag flip takes effect live.
  /// Defaults to false (ACK-before-decode — the pre-IT-2b behaviour); this is a
  /// cross-version-visible change gated behind a remote flag (PRD §7).
  final bool Function() _ackAfterDecode;

  /// PRD-235 IT-8 — notified when an event is quarantined for an undecryptable
  /// ciphertext, so the app can surface a "couldn't decrypt" placeholder instead
  /// of a silent gap. Fired only for genuine decrypt-quarantines (not duplicates
  /// or unknown/rejected types). Best-effort; comm_pipe stays codec-agnostic.
  final void Function(QuarantinedInboundEvent)? _onQuarantined;

  /// AM-3269 — host metric sink for catch-up drain outcomes. `null` disables
  /// the metric; the log lines are emitted either way.
  final FetchDrainObserver? _onFetchDrain;

  /// AM-3269 — one warn per session when [_onFetchDrain] throws, no more:
  /// a sink broken at cold start would otherwise be broken on every drain.
  bool _fetchDrainObserverThrew = false;

  /// AM-2611 — AWAITED before an event is retired as a hole, i.e. before
  /// [EventStore.markQuarantined] and [_onQuarantined], with the same event.
  /// A host persists its placeholder here, so a crash or reload in between
  /// leaves the row un-retired (it is reported again) instead of retiring it
  /// with no placeholder. When it throws, the row is NOT retired: it is
  /// rescheduled like a processing failure ([_retryOrQuarantine]; at the retry
  /// cap, rescheduled again without counting) and reported on its next pass.
  /// `null` (native) keeps the behaviour unchanged.
  final Future<void> Function(QuarantinedInboundEvent)? _beforeQuarantine;

  /// PRD-235B Phase C — commit-ledger gate. When this returns true for an event
  /// type, that dispatched event is treated as DURABLE: its inbound row is left
  /// `processing` (NOT marked dispatched/grace-swept) until the app confirms the
  /// durable commit via [confirmCommitted], and its dedup ledger record is
  /// deferred to that confirmation. A crash before the commit therefore leaves
  /// the row for [requeueInFlight] to re-deliver, closing the dispatch→commit
  /// loss window. Defaults to false for every type (the legacy grace-sweep
  /// path); the app returns true only for content it persists (e.g. chat
  /// messages) and gates that on its remote flag, so the feature ships dark.
  final bool Function(EventType) _awaitInboundCommit;

  /// AM-2066 — set membership only: is this a content type the app persists?
  ///
  /// Deliberately independent of the commit-ledger flag, unlike
  /// [_awaitInboundCommit], so the pipe can tell "not durable content" from
  /// "durable content, ledger currently off" — the distinction that decides
  /// whether a dedup record may have been deferred at ingest.
  final bool Function(EventType) _isDurableContent;

  /// PRD-261 IT-1 — the ATOMIC committed discriminator. Returns `true` iff the
  /// content for [eventId] was durably committed to the app DB in a unit that is
  /// ATOMIC with a marker keyed by the wire eventId (so there is no window where
  /// content-committed reads `false`). This is what makes the group-`duplicate`→
  /// hole promotion safe: only a message that is PROVABLY never-committed may be
  /// promoted (→ `group_key_nack` → G1 delete of the sender's key). The prior
  /// design consulted the comm_pipe dedup ledger (`recordProcessed`), which is
  /// written by the app's post-commit `confirmCommitted` — NOT atomic with the
  /// content commit — leaving a crash window `[content-commit, recordProcessed)`
  /// in which a committed replay read `false` and got promoted → a spurious nack
  /// deleted a HEALTHY chain (the reverted-G2 net-new loss). This injected,
  /// app-provided atomic signal closes that window.
  ///
  /// `null` when the app has not wired an atomic marker: the promotion then NEVER
  /// fires (we cannot prove never-committed, so we must not risk deleting a
  /// healthy chain). Group duplicates stay the benign no-op they were pre-IT-1.
  final Future<bool> Function(String eventId)? _wasContentCommitted;

  /// AM-4509 (PRD-329) — whether a host-side handler already took this event: decrypted it (advancing the Signal ratchet),
  /// stored it and acknowledged it, as the push handler does in the notification extension and the Android push isolate.
  /// Asked before an arriving event is staged and again before a staged row is decoded, because decoding it would be a second
  /// decrypt of a ratchet step that already advanced (a duplicate, then a quarantine). `null` (the default) never asks.
  final Future<bool> Function(String eventId)? _wasHandledElsewhere;

  /// AM-4509 (PRD-329 D7) — the host's lease around a decode pass. The push handler and the app can both advance the Signal
  /// ratchet, so they must never decode at once: the host hands out one lease per account and the pipe holds it for a whole
  /// pass over the pending rows. Returns the release callback, or `null` when the lease could not be had (the other process
  /// holds it): the pass is then skipped and the rows stay pending for the next tick, never decoded without it. `null` (the
  /// default) means the host needs no lease.
  final Future<void Function()?> Function()? _acquireDecodeLease;

  /// PRD-240 A2 — wall-time budget for one adaptive drain burst. While the
  /// store keeps yielding FULL batches, [_drainUntilIdle] processes them
  /// back-to-back (instead of one batch per process tick); this ceiling bounds
  /// how long a single burst can occupy the isolate before handing back to the
  /// periodic tick, which resumes the drain via the re-set wake signal.
  final Duration _drainBudget;

  /// AM-2666 — how long [start] holds the local-store backlog for the
  /// first-connect fetch drain before processing it regardless. See
  /// [_drainStoreBacklogAfterCatchUp].
  final Duration _startCatchUpWait;

  /// AM-2666 — pending while [start] holds the backlog for the first-connect
  /// fetch drain; the periodic tick stays idle until it completes. Identity
  /// scopes it to one [start], so a stale waiter from an earlier start never
  /// releases a later one.
  Completer<void>? _startCatchUp;

  /// AM-2666 — fetch-transport ingestions not yet stored. The fetch stream is
  /// broadcast (asynchronous delivery) and [_onRawEvent] awaits dedup and the
  /// store, so `drainPending` returns BEFORE its events are in the store; the
  /// start-time hold waits on these to release only once they are.
  final Set<Future<void>> _fetchIngestInFlight = <Future<void>>{};

  InboundPipe({
    required InboundTransport transport,
    required EventStore store,
    required CodecRegistry codecs,
    required Dispatcher dispatcher,
    required OutboundPipe ackOutbound,
    required Clock clock,
    required EventTypeRegistry registry,
    FetchInboundTransport? fetchTransport,
    Duration dedupRetentionPeriod = const Duration(days: 7),
    Duration dedupEvictionInterval = const Duration(hours: 1),
    InboundPipeLog? onLog,
    HeartbeatConfig heartbeatConfig = const HeartbeatConfig(),
    String Function()? selfAddrProvider,
    InboundPipeLog? heartbeatOnLog,
    bool Function()? heartbeatIsNetworkAvailable,
    PeriodicTimerFactory? heartbeatTimerFactory,
    bool Function()? ackAfterDecode,
    void Function(QuarantinedInboundEvent)? onQuarantined,
    FetchDrainObserver? onFetchDrain,
    Future<void> Function(QuarantinedInboundEvent)? beforeQuarantine,
    bool Function(EventType)? awaitInboundCommit,
    bool Function(EventType)? isDurableContent,
    Future<bool> Function(String eventId)? wasContentCommitted,
    Future<bool> Function(String eventId)? wasHandledElsewhere,
    Future<void Function()?> Function()? acquireDecodeLease,
    Duration drainBudget = const Duration(seconds: 3),
    Duration startCatchUpWait = const Duration(milliseconds: 1500),
    Duration reconnectDrainFallback = const Duration(seconds: 5),
  }) : _transport = transport,
       _fetchTransport = fetchTransport,
       _store = store,
       _codecs = codecs,
       _dispatcher = dispatcher,
       _ackOutbound = ackOutbound,
       _registry = registry,
       _clock = clock,
       _selfAddrProvider = selfAddrProvider,
       _heartbeatOnLog = heartbeatOnLog,
       _ackAfterDecode = ackAfterDecode ?? (() => false),
       _onQuarantined = onQuarantined,
       _onFetchDrain = onFetchDrain,
       _beforeQuarantine = beforeQuarantine,
       _awaitInboundCommit = awaitInboundCommit ?? ((_) => false),
       _isDurableContent = isDurableContent ?? ((_) => false),
       _wasContentCommitted = wasContentCommitted,
       _wasHandledElsewhere = wasHandledElsewhere,
       _acquireDecodeLease = acquireDecodeLease,
       _drainBudget = drainBudget,
       _startCatchUpWait = startCatchUpWait,
       _reconnectDrainFallback = reconnectDrainFallback,
       _dedup = DedupTracker(
         store: store,
         clock: clock,
         retentionPeriod: dedupRetentionPeriod,
         evictionInterval: dedupEvictionInterval,
         onLog: onLog,
       ),
       _onLog = onLog {
    for (final entry in codecs.entries.entries) {
      _log(LogLevel.debug, 'codec registered: eventType=${entry.key.wireValue} codec=${entry.value.runtimeType}');
    }

    // PRD-CP-43 — build the heartbeat controller only when enabled and a
    // self-address provider is supplied. Otherwise the feature is fully
    // inert. The controller reaches the pipe via two private callbacks so
    // it stays transport- and pipe-agnostic.
    if (heartbeatConfig.enabled && selfAddrProvider != null) {
      _heartbeat = HeartbeatController(
        config: heartbeatConfig,
        sendHeartbeat: _sendHeartbeat,
        forceReconnect: _forceReconnect,
        forceRebuild: _forceRebuild,
        isConnected: () => _transport.isConnected,
        // PRD-253 — gate the grace-expiry force-reconnect on real connectivity.
        isNetworkAvailable: heartbeatIsNetworkAvailable ?? () => true,
        onLog: heartbeatOnLog ?? onLog,
        // AM-3191 — test seam, the controller's own: a fake timer lets a
        // pipe-level test fire the controller's ticks by hand instead of
        // sleeping through a wall clock. Production keeps [Timer.periodic].
        timerFactory: heartbeatTimerFactory ?? defaultPeriodicTimerFactory,
      );
    }
  }

  /// Connection-lifecycle transitions surfaced by the underlying
  /// realtime transport. Pass-through to [InboundTransport.connectionEvents]
  /// — see that getter for the contract. Used by [CommPipe] to drive
  /// its public connection-state machine from real transitions.
  Stream<InboundTransportConnectionState> get connectionEvents => _transport.connectionEvents;

  /// Start listening to the realtime transport and begin periodic processing.
  ///
  /// Subscribes to the transport's event stream BEFORE asking it to connect so
  /// the first frames after connection are not lost. Connection failures are
  /// logged but do not throw — the transport is expected to recover via its
  /// own reconnect logic.
  Future<void> start({Duration processInterval = const Duration(seconds: 1)}) async {
    _stopping = false;
    _haltedForSuspend = false;
    // AM-3856 — a new session hands every parked envelope over again.
    _parkedRedelivered.clear();
    _parkedAwaitingSweep.clear();

    // PRD-224 C2 — crash recovery: rows a previous session claimed
    // (`processing`) or dispatched without a confirmed durable commit
    // (`processed`/`acked` — see markDispatched) are moved back to `pending`
    // so this session re-delivers them. Handlers are idempotent by
    // event/message id, so re-delivery of an already-committed event is a
    // no-op; before this, `processing` rows were orphaned forever and
    // dispatched-but-uncommitted rows were already deleted.
    // A pass that is still under way ([stop] does not wait for it) ends after the event it is at, and the next one does this.
    _isRecovered = false;
    if (!_processing) await _recover();

    // PRD-235 IT-3 — cancel any prior subscriptions before re-listening. These
    // transports expose BROADCAST streams, so a second start() without an
    // intervening stop() would otherwise STACK a second listener and process
    // every frame twice (a requeue-storm amplifier). Idempotent/gated start()
    // (SecureMessengerImpl + AppLifecycleTracker) makes a double-start rare, but
    // guard here regardless.
    await _realtimeSub?.cancel();
    // PRD-CP-43 — record liveness on every REALTIME frame (the heartbeat
    // echo included). Fetch-transport frames (below) are HTTP, not Pusher
    // liveness, so they deliberately do NOT reset the heartbeat clock.
    _realtimeSub = _transport.events.listen((RawInboundEvent event) {
      _heartbeat?.recordActivity();
      // AM-2711 — the first frame after a reconnect: the channel delivers again.
      _fireReconnectDrain();
      _onRawEvent(event);
    });
    // PRD-CP-38 — fetch-transport stream funnels through the same
    // [_onRawEvent] handler as realtime, so dedup, storage, decode,
    // and dispatch all happen in the existing path with no per-source
    // branching. When [_fetchTransport] is null the subscription is
    // simply not created and the fetch-recovery path is a no-op.
    await _fetchSub?.cancel();
    _fetchSub = _fetchTransport?.events.listen((RawInboundEvent event) {
      final Future<void> ingest = _onRawEvent(event);
      _fetchIngestInFlight.add(ingest);
      // Not `.ignore()`: an ingestion error must still surface to the zone,
      // exactly as it did when the stream called [_onRawEvent] directly.
      unawaited(ingest.whenComplete(() => _fetchIngestInFlight.remove(ingest)));
    });
    await _livenessSub?.cancel();
    // Channel traffic the pipe does not store (presence, feature flags) still
    // proves the subscription is delivering. Protocol pings do not: a socket
    // can answer those after its channel was unsubscribed, and treating that
    // as liveness is how a call sits on the server until this warning's drain.
    _livenessSub = _transport.liveness.listen((_) => _heartbeat?.recordActivity());
    // AM-2711 — listen BEFORE connecting so the first establishment is seen
    // (and recorded as the first, not as a reconnect).
    await _connectionEventsSub?.cancel();
    _cancelReconnectDrain();
    _realtimeEstablished = false;
    _realtimeInterrupted = false;
    _connectionEventsSub = _transport.connectionEvents.listen(_onTransportConnectionEvent);
    _dedup.startEvictionTimer();

    _maybeHasWork = true;
    _ticksSinceForcedPass = 0;
    _processTimer?.cancel();
    _processTimer = Timer.periodic(processInterval, (_) => _onProcessTick());

    // PRD-223 — drain the local store immediately, before the first timer tick
    // (~1s) and independently of any network round-trip. On a cold boot the NSE
    // may have staged inbound rows into cp_inbound_events while the app was
    // dead; draining now materialises them into the app DB right away so a
    // notification-tap cold-boot shows the message without a reactive lag. This
    // is local-only work (getPendingInbound); the fetch-drain below still runs
    // for server-side catch-up.
    //
    // Seed the reconnect-edge tracker with the transport's current state first.
    // processQueue() polls isConnected and fires a 'reconnect' fetch-drain on a
    // false→true edge; without the seed this early tick would read a transport
    // that already reports connected (e.g. a stale iOS socket) as a fresh rising
    // edge and race a spurious catch-up drain against the explicit 'first-connect'
    // drain below. first-connect is the sole initial catch-up trigger — the
    // rising edge exists only for later silent reconnects.
    //
    // PRD-224 C3 — drain the WHOLE staged backlog, not just the first batch:
    // after a long-dead app the NSE may have staged hundreds of rows, and one
    // 100-row batch per 1 s tick made a 500-event backlog take ~5 s to appear.
    //
    // AM-2666 — but not before the server has had its say. The NSE stages a
    // message while the app is dead; a delete of it sent afterwards is only on
    // the server. Draining the staged row first rendered the message for the
    // whole fetch round-trip plus a tick, then flipped it to "deleted". Holding
    // the backlog until the first-connect fetch has STORED its events puts the
    // message and its delete into one pass, where the app's out-of-order delete
    // handling persists it already deleted. Bounded by [_startCatchUpWait] so
    // an offline or slow start still shows staged messages.
    _wasRealtimeConnected = _transport.isConnected;
    final Completer<void> catchUp = Completer<void>();
    _startCatchUp = catchUp;
    if (_fetchTransport == null) {
      catchUp.complete();
    }
    unawaited(_drainStoreBacklogAfterCatchUp(catchUp));

    final StreamSubscription<RawInboundEvent>? initialFetchSub = _fetchSub;
    try {
      await _transport.connect();
      // PRD-CP-38 — first connect after [start] is the cold-start
      // recovery point (PRD-87 case). Drain unconditionally; the fetch
      // transport itself coalesces concurrent calls and degrades to a
      // no-op on failure. Fire-and-forget so [start] does not block on
      // the HTTP roundtrip.
      _wasRealtimeConnected = true;
      // AM-2711 — an already-connected transport emits no `connected` event,
      // so record the establishment here too; a later interruption must arm
      // the reconnect drain either way.
      _realtimeEstablished = true;
      unawaited(
        _drainAfterInitialSubscription(initialFetchSub).whenComplete(() async {
          await _awaitFetchIngest();
          if (!catchUp.isCompleted) catchUp.complete();
        }),
      );
    } catch (error) {
      _log(LogLevel.error, 'transport.connect() failed: ${error.runtimeType}');
      if (!catchUp.isCompleted) catchUp.complete();
    }

    // PRD-CP-43 — arm the liveness probe once listening has begun.
    _heartbeat?.start();
  }

  Future<void> _drainAfterInitialSubscription(StreamSubscription<RawInboundEvent>? ingest) async {
    if (ingest == null || _stopping || !identical(_fetchSub, ingest)) return;
    // A connected socket precedes its private-channel subscription. Fetching
    // before that confirmation leaves a gap: messages sent after the GET but
    // before subscription stay on the server until the next reconnect.
    try {
      await _transport.waitForConnection(timeout: _reconnectDrainFallback).timeout(_reconnectDrainFallback);
    } catch (error) {
      // HTTP catch-up still works if realtime cannot subscribe. Bound even a
      // transport that ignores its timeout, without delaying start() itself.
      _log(LogLevel.warn, 'initial subscription not confirmed; attempting HTTP catch-up (${error.runtimeType})');
    }
    // A late confirmation from a retired session must not drain the server
    // into a new session (or into a cancelled fetch listener).
    if (_stopping || !identical(_fetchSub, ingest)) return;
    await _maybeDrainFetchTransport(reason: 'first-connect');
  }

  Future<void> waitForConnection({Duration timeout = const Duration(seconds: 10)}) {
    return _transport.waitForConnection(timeout: timeout);
  }

  bool get isConnected => _transport.isConnected;

  /// Stop automatic listening, timer-based processing, and disconnect
  /// the transport so no events are silently dropped while stopped.
  ///
  /// Returns before the socket close finishes. [disconnectRealtime] is the
  /// same stop that completes only after the transport has disconnected.
  /// The next [start] call will reconnect and resume processing.
  void stop() {
    _beginStop();
    unawaited(_transport.disconnect());
  }

  /// [stop], then waits until the realtime transport has finished disconnecting.
  ///
  /// Completes with the pipe stopped even when the disconnect throws. A later
  /// [start] reconnects.
  Future<void> disconnectRealtime() async {
    _beginStop();
    try {
      await _transport.disconnect();
    } catch (_) {}
  }

  void _beginStop() {
    _stopping = true;
    _releaseStartCatchUp(); // AM-2666 — a held start-time drain never runs after stop
    _heartbeat?.stop(); // PRD-CP-43
    _realtimeSub?.cancel();
    _realtimeSub = null;
    _livenessSub?.cancel();
    _livenessSub = null;
    _fetchSub?.cancel();
    _fetchSub = null;
    _connectionEventsSub?.cancel();
    _connectionEventsSub = null;
    _cancelReconnectDrain();
    _wasRealtimeConnected = false;
    _realtimeEstablished = false;
    _realtimeInterrupted = false;
    _dedup.stopEvictionTimer();
    _processTimer?.cancel();
    _processTimer = null;
  }

  /// Stops inbound processing at the next event boundary until [start].
  ///
  /// The event being decoded or dispatched when this is called finishes; no
  /// further row is decoded. Rows the pass had claimed and not started go back
  /// to `pending` with their attempt count unchanged, so nothing is dropped
  /// and nothing is charged a retry. A pass that starts while halted claims
  /// nothing.
  ///
  /// Pair with [drainForSuspend], which then waits for that one event rather
  /// than for the rest of the batch.
  void haltForSuspend() {
    _haltedForSuspend = true;
  }

  /// Whether [haltForSuspend] is in effect.
  bool get isHaltedForSuspend => _haltedForSuspend;

  /// Awaits the in-flight [processQueue] pass, bounded by [timeout].
  ///
  /// Unlike [shutdown] this neither disposes the fetch transport nor spins:
  /// it exists for the suspension edge, where overrunning the OS window is
  /// itself the failure mode. A timeout is not an error — the row stays
  /// `processing` and [requeueInFlight] re-delivers it.
  ///
  /// Returns `true` when no pass was running or it finished in time, `false`
  /// when [timeout] elapsed first.
  Future<bool> drainForSuspend({Duration timeout = const Duration(seconds: 2)}) async {
    if (!_processing) {
      return true;
    }
    final Completer<void>? done = _processingDone;
    if (done == null) {
      return true;
    }
    try {
      await done.future.timeout(timeout);
      return true;
    } on TimeoutException {
      return false;
    }
  }

  /// AM-1724 — default upper bound on how long [shutdown] waits for an
  /// in-flight [processQueue] pass, so a full `CommPipe.shutdown` has a
  /// predictable ceiling over both halves rather than an unbounded one.
  ///
  /// Aliased to the outbound constant rather than repeating the literal: a
  /// duplicated `Duration(seconds: 5)` with a doc comment claiming the two
  /// "mirror" each other is exactly the pair that drifts.
  static const Duration kDefaultShutdownGrace = OutboundPipe.kDefaultShutdownGrace;

  /// Shut down inbound processing.
  ///
  /// 1. Disconnect transport (stop event source).
  /// 2. Cancel processQueue timer (no new invocations).
  /// 3. Wait for the in-flight processQueue pass, bounded by [grace].
  ///
  /// AM-1724 — step 3 used to be an unbounded `while (_processing)`
  /// busy-poll. Because `CommPipe.shutdown` awaits inbound BEFORE outbound,
  /// a handler that never returned made logout / account switch hang
  /// forever without outbound teardown even being reached. A timeout is not
  /// an error: the row stays `processing` and `requeueInFlight` re-delivers
  /// it on the next start, so nothing is lost.
  ///
  /// Returns `true` when the pass finished (or none was running), `false`
  /// when [grace] elapsed first.
  Future<bool> shutdown({Duration grace = kDefaultShutdownGrace}) async {
    _stopping = true;
    _releaseStartCatchUp(); // AM-2666
    _heartbeat?.stop(); // PRD-CP-43
    try {
      await _transport.disconnect();
    } catch (_) {}
    await _realtimeSub?.cancel();
    _realtimeSub = null;
    await _livenessSub?.cancel();
    _livenessSub = null;
    await _fetchSub?.cancel();
    _fetchSub = null;
    await _connectionEventsSub?.cancel();
    _connectionEventsSub = null;
    _cancelReconnectDrain();
    _wasRealtimeConnected = false;
    _realtimeEstablished = false;
    _realtimeInterrupted = false;
    try {
      await _fetchTransport?.dispose();
    } catch (_) {}
    _dedup.stopEvictionTimer();
    _processTimer?.cancel();
    _processTimer = null;

    // `_shutdownRequested` is set when the bounded wait RESOLVES, never when
    // shutdown is merely requested. Setting it up front looked equivalent but
    // was worse: an in-flight pass that would have finished comfortably
    // inside the grace period abandoned itself immediately, skipping
    // `markDispatchedMany`, so rows already delivered to handlers stayed
    // `processing` and were re-delivered on the next start. That turned a
    // clean shutdown into guaranteed duplicate work on every logout. The flag
    // means "the wait is over, the host may now close the store" — which is
    // exactly the moment a pass must stop touching it.
    final Completer<void>? done = _processingDone;
    if (!_processing || done == null || done.isCompleted) {
      _shutdownRequested = true;
      return true;
    }
    try {
      await done.future.timeout(grace);
      // Drained cleanly: the pass already committed its rows.
      _shutdownRequested = true;
      return true;
    } on TimeoutException {
      // From here the pass is DETACHED and the host may close the store, so
      // the guards inside it must start firing.
      _shutdownRequested = true;
      _log(
        LogLevel.warn,
        'inbound shutdown timed out after ${grace.inMilliseconds}ms with a processQueue pass still running — '
        'detaching it; in-flight rows stay `processing` and are re-delivered by requeueInFlight on next start',
      );
      return false;
    }
  }

  /// Subscribe to inbound events on [channel], optionally filtered to [types].
  Stream<Envelope> subscribe(EventChannel channel, {Set<EventType>? types}) {
    // AM-3856 — a parked envelope that found no subscriber waits for one; a new
    // subscription wakes the next tick instead of every tick polling for it.
    if (_parkedAwaitingSubscriber) {
      _parkedAwaitingSubscriber = false;
      _maybeHasWork = true;
    }
    return _dispatcher.subscribe(channel, types: types);
  }

  /// PRD-224 C3 — the batch size used by [processQueue] and the backlog
  /// drain loop in [start].
  static const int _batchLimit = 100;

  /// PRD-235 IT-2a — a transient decode/decrypt failure is retried up to this
  /// many times (exponential backoff) before the ciphertext is quarantined,
  /// never hard-deleted.
  static const int _maxInboundAttempts = 8;
  static const int _inboundRetryBaseMs = 5000; // 5 s
  static const int _inboundRetryMaxMs = 300000; // 5 min

  /// PRD-235 IT-2a — quarantined (kept, un-decodable) inbound rows older than
  /// this are swept to bound growth (Risk R8).
  static const int _quarantineTtlMs = 7 * 24 * 60 * 60 * 1000; // 7 days

  /// PRD-235 IT-2a — throttle for the quarantine TTL sweep so it stays off the
  /// per-batch hot path (the sweep runs at most once per this interval).
  static const int _quarantineSweepIntervalMs = 60 * 60 * 1000; // 1 hour

  /// PRD-229 B2 — every Nth periodic tick runs a store pass even without a
  /// wake signal. This safety net preserves the PRD-224 C2 `deleteDispatched`
  /// grace sweep after the queue quiesces and recovers any missed wake edge.
  /// 30 ticks × the default 1 s [CommPipeConfig.processIntervalMs] ≈ 30 s.
  static const int _forcedPassEveryTicks = 30;

  /// PRD-229 B2 — wake signal for the periodic process tick. Set on every
  /// stored ingestion ([_onRawEvent], which both the realtime and the fetch
  /// transport funnel through); consumed before each gated pass so a frame
  /// arriving mid-pass is never lost. Starts `true` so NSE-staged rows from
  /// a previous session drain immediately.
  bool _maybeHasWork = true;

  /// Whether [start] has taken back what a previous session left in the store. Only a [start] asks for it, so a pipe that was never
  /// started works as it is.
  bool _isRecovered = true;

  /// [start]'s crash recovery. When the store cannot write just then, the next pass tries again before it does anything else.
  Future<bool> _recover() async {
    try {
      final int requeued = await _store.requeueInFlight();
      _isRecovered = true;
      if (requeued > 0) {
        _log(LogLevel.info, 'requeued $requeued in-flight inbound event(s) from a previous session');
      }
    } catch (error) {
      _log(LogLevel.error, 'requeueInFlight failed (nothing is processed until it succeeds): ${error.runtimeType}');
    }
    return _isRecovered;
  }

  int _ticksSinceForcedPass = 0;

  /// AM-3856 — how many sessions a parked envelope is handed over again before
  /// the pipe gives up on it: the requeue cap's number, for the same reason (a
  /// host that never settles it must not see it every launch forever).
  static const int kMaxParkedRedeliveries = 5;

  /// AM-3856 — parked envelopes already handed over in this session, so a pass
  /// does not hand one over twice while the host still holds it.
  final Set<String> _parkedRedelivered = <String>{};

  /// AM-3856 — parked envelopes handed over with no commit to wait for. They
  /// get the grace every such event gets (see [deleteDispatched]): deleted at
  /// the start of the next pass.
  final List<String> _parkedAwaitingSweep = <String>[];

  /// AM-3856 — a parked envelope found no subscriber on its channel. The next
  /// [subscribe] wakes the tick for it; until then only the forced pass retries
  /// it, so it does not keep every tick busy.
  bool _parkedAwaitingSubscriber = false;

  /// PRD-CP-38 — observe the realtime connection state and trigger a
  /// fetch-drain on the rising edge (false → true). Covers a transport that
  /// reports `isConnected == false` while it is down (a `disconnected`
  /// lifecycle, or a transport that surfaces no lifecycle events at all), so
  /// the periodic tick is the cheapest place to poll. Runs on EVERY tick —
  /// deliberately outside the PRD-229 B2 wake gate, because it is
  /// transport-state-only (no DB).
  ///
  /// It does NOT see a reconnect the Pusher client drives itself: that keeps
  /// `isConnected == true` throughout. [_onTransportConnectionEvent] covers
  /// that one (AM-2711).
  void _observeReconnectEdge() {
    final bool isRealtimeConnected = _transport.isConnected;
    if (isRealtimeConnected && !_wasRealtimeConnected && !_stopping) {
      unawaited(_maybeDrainFetchTransport(reason: 'reconnect'));
    }
    _wasRealtimeConnected = isRealtimeConnected;
  }

  /// AM-2711 — arm the PRD-87 catch-up drain ([_armReconnectDrain]) when the
  /// realtime transport re-establishes a connection after an interruption,
  /// whatever drove the reconnect. An interruption is a `connecting` or `disconnected` event seen
  /// after a connection was established since [start]; the first establishment
  /// is the cold-start case [start] drains itself (`first-connect`).
  ///
  /// Events that arrive while the pipe is stopping are ignored: [stop]'s own
  /// disconnect must not arm a drain for the next [start], which runs its own.
  void _onTransportConnectionEvent(InboundTransportConnectionState state) {
    if (_stopping) return;
    switch (state) {
      case InboundTransportConnectionState.connecting:
      case InboundTransportConnectionState.disconnected:
        if (_realtimeEstablished) _realtimeInterrupted = true;
      case InboundTransportConnectionState.connected:
        final bool reconnected = _realtimeInterrupted;
        _realtimeEstablished = true;
        _realtimeInterrupted = false;
        if (!reconnected) return;
        // If a tick saw the socket read `false`, its rising edge is this same
        // reconnect: consume it, or it would fire a second round trip once this
        // drain has finished.
        _wasRealtimeConnected = true;
        _armReconnectDrain();
    }
  }

  /// AM-2711 — run the reconnect drain once the channel delivers again, not at
  /// the bare socket establishment. `connected` fires before the private
  /// channel is re-subscribed. A drain issued while authentication and
  /// subscription are still pending can miss events pushed between
  /// its response and `subscription_succeeded`: Pusher drops it for want of a
  /// subscriber, and nothing fetches it until some later drain. The first
  /// realtime frame after the reconnect (for Pusher, `subscription_succeeded`
  /// itself) fires it; [_reconnectDrainFallback] bounds the wait for a channel
  /// that never confirms.
  void _armReconnectDrain() {
    _reconnectDrainTimer?.cancel();
    _reconnectDrainTimer = Timer(_reconnectDrainFallback, _fireReconnectDrain);
  }

  /// AM-2711 — fires an armed reconnect drain; a no-op when none is armed.
  void _fireReconnectDrain() {
    if (_reconnectDrainTimer == null) return;
    _cancelReconnectDrain();
    if (_stopping) return;
    unawaited(_maybeDrainFetchTransport(reason: 'reconnect'));
  }

  void _cancelReconnectDrain() {
    _reconnectDrainTimer?.cancel();
    _reconnectDrainTimer = null;
  }

  /// PRD-229 B2 — gated periodic tick. Skips the store pass (and its
  /// `deleteDispatched` + `getPendingInbound` queries) while no ingestion has
  /// signalled work, except for the [_forcedPassEveryTicks] safety pass.
  void _onProcessTick() {
    _observeReconnectEdge();
    // AM-2666 — the start-time backlog drain owns the first pass.
    if (_startCatchUp != null) return;
    _ticksSinceForcedPass++;
    if (!_maybeHasWork && _ticksSinceForcedPass < _forcedPassEveryTicks) return;
    _ticksSinceForcedPass = 0;
    unawaited(_runGatedPass());
  }

  /// Consume the wake signal, drain until idle (or the budget elapses), and
  /// stay hot only while a backlog remains. The flag is consumed BEFORE the
  /// pass and only ever re-set to `true` afterwards, so an ingestion racing
  /// the in-flight pass keeps its signal.
  ///
  /// PRD-240 A2 — previously this ran a single [processQueue] batch per tick,
  /// capping catch-up throughput at [_batchLimit] events per process interval;
  /// it now loops via [_drainUntilIdle] so a backlog drains continuously.
  Future<void> _runGatedPass() async {
    _maybeHasWork = false;
    try {
      await _drainUntilIdle(reason: 'tick');
    } catch (error) {
      // The signal was consumed before the pass — restore it so a store
      // error can never strand pending rows until the 30-tick forced pass.
      _maybeHasWork = true;
      _log(LogLevel.warn, 'gated process tick failed (will retry next tick): ${error.runtimeType}');
    }
  }

  /// PRD-224 C3 — drain the local store backlog staged while the app was dead
  /// (e.g. NSE rows) at [start] time. Local-only work: no fetch-transport
  /// calls beyond what [processQueue] itself triggers on a genuine reconnect
  /// edge.
  ///
  /// PRD-240 A2 — the previous fixed 50-batch cap is replaced by the shared
  /// wall-time budget in [_drainUntilIdle]; a budget-exhausted drain re-sets
  /// the wake signal so the periodic tick resumes it instead of stranding the
  /// remainder.
  /// AM-2666 — drops a held start-time drain and completes its completer, so
  /// the waiter's bounded `timeout` timer is cancelled instead of outliving
  /// the pipe (the waiter then sees it was superseded and returns).
  void _releaseStartCatchUp() {
    final Completer<void>? held = _startCatchUp;
    _startCatchUp = null;
    if (held != null && !held.isCompleted) held.complete();
  }

  /// AM-2666 — lets the fetch stream deliver what `drainPending` just added
  /// (a broadcast controller schedules delivery on a microtask), then waits until every one
  /// of those ingestions has been stored. Never throws: a failed store is
  /// already logged by its own path, and the hold must still release.
  Future<void> _awaitFetchIngest() async {
    if (_stopping) return;
    // A microtask, not a zero timer: the broadcast delivery is itself a
    // microtask queued before this one, and a timer created here at shutdown
    // would outlive the pipe.
    await Future<void>.microtask(() {});
    while (_fetchIngestInFlight.isNotEmpty) {
      try {
        await Future.wait(_fetchIngestInFlight.toList());
      } catch (_) {
        // Surfaced by the ingestion itself; only the ordering matters here.
      }
    }
  }

  Future<void> _drainStoreBacklogAfterCatchUp(Completer<void> catchUp) async {
    if (!catchUp.isCompleted) {
      try {
        await catchUp.future.timeout(_startCatchUpWait);
      } on TimeoutException {
        _log(
          LogLevel.info,
          'start-time backlog: first-connect fetch still pending after ${_startCatchUpWait.inMilliseconds}ms, draining without it',
        );
      }
    }
    if (!identical(_startCatchUp, catchUp)) return; // superseded by a later start()
    _startCatchUp = null;
    await _drainStoreBacklog();
  }

  Future<void> _drainStoreBacklog() async {
    try {
      await _drainUntilIdle(reason: 'start-backlog');
    } catch (error) {
      _maybeHasWork = true;
      _log(LogLevel.warn, 'start-time backlog drain failed (will retry on tick): ${error.runtimeType}');
    }
  }

  /// PRD-240 A2 — adaptive drain loop: keep processing batches while the store
  /// yields FULL batches (a partial batch means the queue is momentarily
  /// empty), the pipe is not stopping, and [_drainBudget] of wall time has not
  /// elapsed. Yields to the event loop between batches so a long catch-up
  /// burst cannot starve timers or other work on this isolate. On budget
  /// exhaustion the wake signal is re-set so the next periodic tick resumes
  /// the drain.
  ///
  /// Returns the total number of entries processed across all passes.
  Future<int> _drainUntilIdle({required String reason}) async {
    final int startedAtMs = (await _clock.now()).millisecondsSinceEpoch;
    int total = 0;
    while (!_stopping) {
      final int processed = await processQueue();
      total += processed;
      if (processed < _batchLimit) break;
      final int elapsedMs = (await _clock.now()).millisecondsSinceEpoch - startedAtMs;
      if (elapsedMs >= _drainBudget.inMilliseconds) {
        _maybeHasWork = true;
        _log(
          LogLevel.info,
          'adaptive drain budget exhausted: reason=$reason processed=$total elapsedMs=$elapsedMs '
          '(backlog remains; resuming on the next tick)',
        );
        break;
      }
      // Hand the event loop a turn before the next batch.
      await Future<void>.delayed(Duration.zero);
    }
    return total;
  }

  /// Process a batch of pending inbound entries: decode and dispatch.
  ///
  /// Returns the number of entries picked up by THIS caller's pass.
  ///
  /// PRD-224 — concurrent invocations coalesce instead of no-oping: a caller
  /// that arrives while another pass is running waits for it to finish and
  /// then runs its own pass. The previous `if (_processing) return 0` guard
  /// silently dropped manual [CommPipe.processInbound] calls that raced an
  /// internal tick or the start()-time backlog drain — the caller believed
  /// the store was drained when nothing had run. Passes stay strictly
  /// serialized (each entry is still claimed exactly once via
  /// markProcessing), so this changes waiting behaviour, not delivery.
  Future<int> processQueue() async {
    _observeReconnectEdge();

    // Wait for any in-flight pass, then take the lock ourselves. The loop is
    // needed because several waiters can be released together and only one
    // may proceed at a time.
    while (_processing) {
      await _processingDone?.future;
    }
    _processing = true;
    final Completer<void> done = Completer<void>();
    _processingDone = done;
    void Function()? releaseDecodeLease;

    try {
      // A halted pass touches nothing, not even the sweep: the point of the
      // halt is that no store or key-store work runs until [start].
      if (_haltedForSuspend) {
        _log(LogLevel.debug, 'inbound pass skipped: halted for suspend (rows stay as they are until start)');
        return 0;
      }

      // Until then the rows a previous session dispatched look like this one's, and the sweep below would delete them unconfirmed.
      if (!_isRecovered && !await _recover()) {
        _maybeHasWork = true;
        return 0;
      }

      // PRD-224 C2 — sweep rows the PREVIOUS pass dispatched. Running the
      // sweep at pass start (serialized against the loop below by the
      // processing lock) guarantees every dispatched row survives at least
      // one full pass interval — the grace period for the handler's async
      // app-DB commit. A crash inside that window leaves the row in the
      // store for [requeueInFlight] to re-deliver on next start.
      try {
        await _store.deleteDispatched();
      } catch (error) {
        _log(LogLevel.error, 'deleteDispatched sweep failed (continuing): ${error.runtimeType}');
      }

      // PRD-235 IT-2a — one clock read drives both the retry-eligibility filter
      // below and the (throttled) quarantine TTL sweep.
      final int nowMs = (await _clock.now()).millisecondsSinceEpoch;

      // PRD-235 IT-2a — bound quarantine growth (Risk R8): drop kept-but-
      // un-decodable rows past their TTL. Throttled to at most once per
      // [_quarantineSweepIntervalMs] so it never runs on the per-batch hot path.
      if (nowMs - _lastQuarantineSweepAtMs >= _quarantineSweepIntervalMs) {
        _lastQuarantineSweepAtMs = nowMs;
        try {
          await _store.deleteQuarantinedBefore(nowMs - _quarantineTtlMs);
        } catch (error) {
          _log(LogLevel.error, 'quarantine TTL sweep failed (continuing): ${error.runtimeType}');
        }
      }

      // AM-3856 — envelopes parked by an earlier session were received before
      // anything pending now, so they go first.
      await _redeliverParked();

      // Rows scheduled for a future retry are held back until their backoff elapses.
      final entries = await _store.getPendingInbound(limit: _batchLimit, nowMs: nowMs);

      // Again here: the sweeps above await, and a halt that lands meanwhile
      // must still stop this pass before it claims anything.
      if (_haltedForSuspend) {
        return 0;
      }

      // AM-4509 (PRD-329 D7) — take the host's decode lease before claiming anything, so a pass the other process is
      // blocking leaves its rows exactly as they were. Only when there is work: this runs every tick.
      if (entries.isNotEmpty && _acquireDecodeLease != null) {
        releaseDecodeLease = await _takeDecodeLease();
        if (releaseDecodeLease == null) {
          _log(LogLevel.info, 'inbound pass skipped: the host holds the decode lease (${entries.length} row(s) stay pending)');
          return 0;
        }
        if (_haltedForSuspend) {
          return 0;
        }
      }

      // PRD-240 A4 — dispatched rows are advanced processing → processed in
      // one batched UPDATE after the loop instead of one UPDATE per event.
      // A crash mid-pass leaves the dispatched rows `processing`, which
      // [requeueInFlight] re-delivers (handlers are idempotent by
      // event/message id).
      final List<String> dispatchedEventIds = <String>[];
      int reached = entries.length;

      for (final entry in entries) {
        // AM-4509 — taken by the host's push handler between this row being staged and now (a pull staged it, then the
        // handler decrypted, stored and acknowledged it). Asked before the claim, which counts as a start of the event.
        final bool isHandledElsewhere = await _handledElsewhere(entry.eventId);

        // [start] was called again meanwhile: what it takes back must not be under way here.
        if (!_isRecovered) {
          reached = entries.indexOf(entry);
          _maybeHasWork = true;
          break;
        }

        // AM-1724 — bail out of the batch once shutdown has been requested.
        // Bounding `shutdown` means a slow pass can be DETACHED and resume
        // after the host has closed the store, so without this a detached
        // pass would keep dispatching envelopes and writing to a closed
        // store. Stopping here is safe by construction: the remaining rows
        // were never claimed and are still `pending`.
        if (_shutdownRequested) {
          _log(LogLevel.info, 'inbound pass abandoned mid-batch: shutdown wait resolved, store may be closing (the rest stays `pending`)');
          break;
        }

        // Halted for suspend: the previous event finished, this one is not
        // started — in particular not decoded, which is a Signal key store
        // read and commit. The rest was never claimed and is still `pending`.
        if (_haltedForSuspend) {
          _log(LogLevel.info, 'inbound pass halted mid-batch for suspend: ${entries.length - entries.indexOf(entry)} row(s) stay pending');
          break;
        }

        // Claimed when its turn comes, not with the whole batch ahead: only an
        // event that was started counts as delivered ([requeueInFlight]).
        final bool isClaimed;
        try {
          isClaimed = await _store.markProcessing(entry.eventId);
        } catch (error) {
          // A store that cannot write now: stop here, and settle below what was handed over before it. The next tick goes on, so
          // the pass counts only what it reached: a full batch would be followed by another at once.
          reached = entries.indexOf(entry);
          _maybeHasWork = true;
          _log(
            LogLevel.warn,
            'inbound event cannot be claimed (it and the rest stay `pending`): eventId=${entry.eventId} error=${error.runtimeType}',
          );
          break;
        }
        if (!isClaimed) {
          _log(LogLevel.debug, 'skipping inbound event already processing: eventId=${entry.eventId} eventName=${entry.eventName}');
          continue;
        }

        // Asked again: a store may take its time over a claim. After a shutdown it may be closed, so the row stays `processing` for the
        // next start; before a suspend the row goes back as it was, not started.
        if (_shutdownRequested) {
          _log(LogLevel.info, 'inbound pass abandoned after a claim: shutdown wait resolved (eventId=${entry.eventId} stays `processing`)');
          break;
        }
        if (_haltedForSuspend) {
          _log(LogLevel.info, 'inbound pass halted after a claim for suspend: eventId=${entry.eventId} back to pending');
          try {
            await _store.markRetryable(entry.eventId, attempts: entry.attempts, nextAttemptAt: nowMs, lastError: 'halted-for-suspend');
          } catch (error) {
            _log(LogLevel.warn, 'could not release a halted claim (stays processing): eventId=${entry.eventId} error=${error.runtimeType}');
          }
          break;
        }

        try {
          final EventType? eventType = _registry.fromWireValue(entry.eventName);
          if (eventType == null) {
            // PRD-235 IT-2a — keep a genuinely-unknown APP event type quarantined
            // (TTL-swept) rather than hard-delete something a future app version
            // might process. BUT transport control frames (Pusher's `pusher:` /
            // `pusher_internal:` namespace, e.g. `pusher:subscription_succeeded`)
            // are protocol chatter, never app events — quarantining them leaks a
            // row into `cp_inbound_events` that never drains (accumulating
            // on-device until the TTL sweep, and stalling the live-integration
            // harness' COUNT(*)==0 drain gate). Drop those like an unused channel.
            if (entry.eventName.startsWith('pusher:') || entry.eventName.startsWith('pusher_internal:')) {
              _log(LogLevel.debug, 'skipping transport control frame: eventId=${entry.eventId} eventName=${entry.eventName}');
              await _store.markProcessed(entry.eventId);
              continue;
            }
            _log(LogLevel.warn, 'unknown inbound event (quarantined): eventId=${entry.eventId} eventName=${entry.eventName}');
            await _store.markQuarantined(entry.eventId, lastError: 'unknown-event-type: ${entry.eventName}');
            continue;
          }

          if (eventType.channel == EventChannel.unused) {
            _log(LogLevel.debug, 'skipping unused inbound event: eventId=${entry.eventId} eventName=${entry.eventName}');
            await _store.markProcessed(entry.eventId);
            continue;
          }

          // Dropped undecoded, before any seqno or ack bookkeeping.
          if (isHandledElsewhere) {
            await _retireHandledElsewhere(eventId: entry.eventId, eventName: entry.eventName, senderAddr: entry.senderAddr);
            await _store.markProcessed(entry.eventId);
            continue;
          }

          if (eventType.encrypt && entry.seqno != null) {
            final int lastSeqno = await _store.getLastInboundSeqno(entry.senderAddr);
            final int expectedSeqno = lastSeqno + 1;
            if (entry.seqno != expectedSeqno) {
              // PRD-235B — a seqno mismatch is a benign reorder/redelivery
              // diagnostic (a live push racing the PRD-87 fetch-drain backfill on
              // reconnect), NOT a loss: this branch only logs — decode and
              // delivery proceed unconditionally below. Kept at WARN so a genuine
              // terminal loss ('failed to process inbound event', a decode
              // failure) stays the only ERROR the fleet escalates on.
              _log(
                LogLevel.warn,
                'inbound seqno out of sequence (reorder/redelivery, expected on reconnect): '
                'eventId=${entry.eventId} '
                'expected=$expectedSeqno actual=${entry.seqno}',
              );
            }
            await _store.updateLastInboundSeqno(entry.senderAddr, entry.seqno!);
          }

          // ACK is a transport-level receipt signal; acknowledge only events
          // that explicitly require ACK. PRD-235 IT-2b — when the ackAfterDecode
          // flag is on, defer the ACK until decode succeeds (below) so a
          // ciphertext we cannot decrypt is left un-ACKed for the server to
          // redeliver, instead of being acknowledged and then lost.
          final bool ackAfterDecode = _ackAfterDecode();
          final bool needsAck = eventType.ack == EventAck.needsAck;
          if (needsAck && !ackAfterDecode) {
            unawaited(sendAck(entry.eventId, entry.senderAddr));
          }

          // Its key would be used, and nobody would get it.
          if (_shutdownRequested) break;

          final codec = _codecs.resolve(eventType);
          final decoded = await codec.decode(
            entry.rawData,
            senderId: entry.senderAddr,
            type: eventType,
            encryptionType: entry.encryptionType,
          );

          // Decode succeeded → it is now safe to ACK. A decode failure throws
          // before reaching here, so no ACK is sent and the server redelivers.
          if (needsAck && ackAfterDecode) {
            unawaited(sendAck(entry.eventId, entry.senderAddr));
          }

          // AM-2066 — read the retain gate ONCE per event and carry the
          // answer, instead of letting the pipe and the subscriber each
          // re-derive it from a live flag that can flip between them.
          final bool awaitsDurableCommit = _awaitInboundCommit(eventType);
          final envelope = Envelope(
            id: entry.eventId,
            type: eventType,
            payload: decoded,
            sender: entry.senderAddr,
            timestamp: entry.timestamp,
            awaitsDurableCommit: awaitsDurableCommit,
          );

          // PRD-CP-43 — the heartbeat echo is purely internal: record RTT
          // and drop it. It is never dispatched to app subscribers and
          // (being noAck) is never ACKed. Liveness was already reset when
          // the frame arrived at the realtime subscription.
          if (eventType == EventType.commPipeHeartbeat) {
            try {
              final HeartbeatMessage hb = HeartbeatMessage.fromMap(decoded);
              final int rttMs = (await _clock.now()).millisecondsSinceEpoch - hb.sentAtMs;
              // Normal-flow probe echo (every T seconds while idle) —
              // debug keeps it out of the default info-level stream.
              _logHeartbeat(LogLevel.debug, 'heartbeat echo: seq=${hb.seq} rttMs=$rttMs');
            } on FormatException catch (error) {
              _logHeartbeat(LogLevel.warn, 'heartbeat echo with malformed payload: ${error.runtimeType}');
            }
            await _store.markProcessed(entry.eventId);
            continue;
          }

          final String clientUuid = const Uuid().v4();
          if (eventType == EventType.commPipeAck) {
            await _markDeliveredFromAckPayload(decoded, senderAddr: entry.senderAddr);
            _log(LogLevel.debug, 'inbound ack: clientUuid=$clientUuid eventId=${entry.eventId}');
          } else {
            // Do NOT log the decoded payload — it is decrypted plaintext (PII /
            // message content) and logging it on every inbound event is both a
            // privacy leak and a per-event main-isolate cost (full-map string
            // interpolation). Metadata only.
            //
            // Log-size reduction (2026-07-03): steady-state keepalive
            // markers (the 5 s `renegotiate_call {kind: keepalive}` tick)
            // log at debug so a connected call does not flood the default
            // info-level stream.
            final bool isKeepalive = decoded['kind'] == 'keepalive';
            _log(
              isKeepalive ? LogLevel.debug : LogLevel.info,
              // AM-2066 — `clientUuid` is minted right here (`Uuid().v4()`
              // above) and correlates with nothing; `eventId` is the store's
              // own key and the same value the Envelope carries, so it joins
              // this line to the handler-side enqueue line and to every store
              // transition for the row. Both are kept: clientUuid stays for
              // continuity with older exports.
              'inbound: clientUuid=$clientUuid eventId=${entry.eventId} eventName=${entry.eventName}',
            );
          }

          // AM-1724 — the loop-head guard runs once per ENTRY, but the grace
          // period can expire part-way through one: decode, store reads and
          // handler work all await. Re-check at the last moment before the
          // externally visible side effect. Dispatching here would hand an
          // envelope to a host that has already torn its handlers down, and
          // the row would then be queued for `markDispatched` against a store
          // the host may have closed. Leaving it `processing` re-delivers it
          // on next start instead — the same safe outcome as a crash.
          if (_shutdownRequested) {
            _log(
              LogLevel.info,
              'inbound dispatch skipped: shutdown wait resolved mid-entry (eventId=${entry.eventId}, row stays `processing`)',
            );
            break;
          }

          // AM-2066 — a zero here means the envelope was decoded, taken off the
          // store and handed to a channel NOBODY is listening on: it is gone,
          // and (below) the row is still marked dispatched or kept awaiting a
          // commit that can never arrive. Silent until now; WARN so it is
          // greppable in a user log export.
          //
          // `commPipeAck` is the one type exempt from it: the ack was consumed
          // above by `_markDeliveredFromAckPayload` and no app subscriber is
          // meant to exist, so `deliveredTo` is always 0. An ack follows
          // essentially every inbound event, so warning here would outnumber
          // the genuine drops this line exists to surface.
          final int deliveredTo = _dispatcher.dispatch(envelope);
          if (deliveredTo == 0 && eventType != EventType.commPipeAck) {
            _log(
              LogLevel.warn,
              'inbound dispatched to NO subscriber (event dropped): eventId=${entry.eventId} '
              'eventName=${entry.eventName} channel=${eventType.channel.name}',
            );
          }
          // PRD-235B Phase C — a DURABLE event's row is left `processing`: the
          // app deletes it via confirmCommitted only after its own DB commit, so
          // a crash in the dispatch→commit window leaves the row for
          // requeueInFlight to re-deliver (no timer ever removes an uncommitted
          // event). Everything else keeps the PRD-224 C2 grace path: retain as
          // `processed`, swept one tick later by deleteDispatched.
          if (awaitsDurableCommit) {
            // AM-2066 — INFO, not debug. This line is the only externally
            // visible evidence that the commit ledger is actually engaged for
            // an event. Log level is applied at EMIT (`dynamicLogFn`), not at
            // export, so a debug line is unrecoverable after the fact: a
            // 24 500-line field export carried zero comm_pipe debug lines and
            // the gate's state could not be established from it at all.
            _log(LogLevel.info, 'awaiting durable commit (row kept processing): eventId=${entry.eventId} eventName=${entry.eventName}');
          } else {
            // AM-2066 — close the ingest→dispatch flip. Ingest chose between
            // `storeInbound` (dedup deferred to the commit confirmation) and
            // `storeInboundRecordingProcessed` (dedup written immediately). If
            // the gate was ON then and OFF now, ingest deferred the record and
            // this branch is about to sweep the row — leaving the id in no
            // ledger at all, permanently re-ingestible. Recording it here is
            // idempotent and costs a write only for content types, which are
            // rare next to receipts and presence.
            if (_isDurableContent(eventType)) {
              await _dedup.record(entry.eventId);
            }
            dispatchedEventIds.add(entry.eventId);
          }
        } on DecodeRejectedException catch (rejection) {
          _log(
            LogLevel.warn,
            'rejected inbound event (quarantined): eventId=${entry.eventId} eventName=${entry.eventName} '
            'error=${rejection.runtimeType}',
          );
          // PRD-235 IT-2a — a genuine protocol rejection will never decode; keep
          // it quarantined (TTL-swept) for forensics instead of hard-deleting.
          await _store.markQuarantined(entry.eventId, lastError: 'decode-rejected: ${rejection.reason}');
        } on CodecDecryptFailure catch (failure) {
          await _handleDecryptFailure(entry, failure);
        } catch (error) {
          _log(
            LogLevel.error,
            'failed to process inbound event: eventId=${entry.eventId} eventName=${entry.eventName} error=${error.runtimeType}',
          );
          // PRD-235 IT-2a — an unexpected (non-decrypt) error: retry a bounded
          // number of times, then quarantine. Never hard-delete a live message.
          await _retryOrQuarantine(entry, reason: 'error: $error');
        }
      }

      // PRD-240 A4 — one batched UPDATE advancing every dispatched row of this
      // pass. The store-level `status = processing` guard keeps rows a racing
      // ACK completion moved to `acked` untouched, same as per-row
      // markDispatched.
      if (dispatchedEventIds.isNotEmpty && _shutdownRequested) {
        // AM-1724 — same reasoning as the loop guard above: the host may
        // already have closed the store behind a timed-out shutdown. These
        // rows stay `processing` and are re-delivered on next start rather
        // than being advanced against a store that may no longer be open.
        _log(
          LogLevel.info,
          'inbound pass skipped markDispatched for ${dispatchedEventIds.length} row(s): shutdown wait resolved, '
          'store may be closing (rows stay `processing`)',
        );
      } else if (dispatchedEventIds.isNotEmpty) {
        try {
          await _store.markDispatchedMany(dispatchedEventIds);
        } catch (error) {
          // Fall back to per-row updates so a transient batch failure cannot
          // strand the whole pass in `processing` for the rest of the session
          // (such rows are invisible to getPendingInbound until the next
          // start()'s requeueInFlight).
          _log(LogLevel.warn, 'batched markDispatched failed (falling back to per-row): ${error.runtimeType}');
          for (final String eventId in dispatchedEventIds) {
            try {
              await _store.markDispatched(eventId);
            } catch (rowError) {
              // This row stays `processing`; requeueInFlight re-delivers it on
              // next start and handlers are idempotent, so nothing is lost.
              _log(LogLevel.error, 'markDispatched fallback failed (row stays processing): eventId=$eventId error=${rowError.runtimeType}');
            }
          }
        }
      }

      return reached;
    } finally {
      _releaseDecodeLease(releaseDecodeLease);
      _processing = false;
      done.complete();
    }
  }

  /// AM-4509 — asks the host for the decode lease. A host that throws counts as "not available": the pass is skipped and
  /// retried, which is safe, where decoding without the lease would not be.
  Future<void Function()?> _takeDecodeLease() async {
    try {
      return await _acquireDecodeLease!();
    } catch (error) {
      _log(LogLevel.warn, 'decode lease request failed (pass skipped): ${error.runtimeType}');
      return null;
    }
  }

  void _releaseDecodeLease(void Function()? release) {
    if (release == null) return;
    try {
      release();
    } catch (error) {
      _log(LogLevel.error, 'decode lease release failed: ${error.runtimeType}');
    }
  }

  /// AM-3856 — parks envelopes this pipe dispatched and the host could not
  /// handle before it stopped, with their decoded payloads, so a later session
  /// hands them over again without decoding (see [DecodedInboundParkingStore]).
  /// Must run while the store is open. Returns how many were parked; never
  /// throws.
  Future<int> parkDecoded(List<Envelope> envelopes) async {
    if (envelopes.isEmpty) return 0;
    final EventStore store = _store;
    if (store is! DecodedInboundParkingStore) {
      _log(LogLevel.error, 'parkDecoded: the store cannot park; ${envelopes.length} decoded envelope(s) not parked');
      return 0;
    }
    try {
      final int parked = await (store as DecodedInboundParkingStore).parkDecodedInbound(
        envelopes
            .map(
              (Envelope envelope) => ParkedInboundEntry(
                eventId: envelope.id,
                eventName: envelope.type.wireValue,
                senderAddr: envelope.sender,
                timestamp: envelope.timestamp,
                payload: envelope.payload,
                awaitsDurableCommit: envelope.awaitsDurableCommit,
              ),
            )
            .toList(growable: false),
      );
      _log(LogLevel.info, 'parked $parked of ${envelopes.length} decoded inbound envelope(s) for redelivery without decode');
      return parked;
    } catch (error) {
      _log(LogLevel.error, 'parkDecoded failed: ${envelopes.length} decoded envelope(s) not parked: ${error.runtimeType}');
      return 0;
    }
  }

  /// AM-3856 — hands parked envelopes over again from their stored payloads.
  /// The codec is never involved: their ciphertext was consumed when they were
  /// first decoded. An envelope with no subscriber yet stays parked for a later
  /// pass; one handed over is counted, then settled by the host's commit
  /// confirmation (or by the next pass's sweep when nothing waits on it).
  Future<void> _redeliverParked() async {
    final EventStore store = _store;
    if (store is! DecodedInboundParkingStore) return;
    final DecodedInboundParkingStore parking = store as DecodedInboundParkingStore;
    try {
      for (final String eventId in _parkedAwaitingSweep) {
        await parking.deleteParked(eventId);
      }
      _parkedAwaitingSweep.clear();
      // Pages through every parked entry, so ones already handed over and not
      // yet settled never hide the ones behind them; at most [_batchLimit] are
      // handed over per pass.
      int handedOver = 0;
      int afterParkSeq = 0;
      pages:
      while (handedOver < _batchLimit) {
        final List<ParkedInboundEntry> page = await parking.getParkedInbound(limit: _batchLimit, afterParkSeq: afterParkSeq);
        if (page.isEmpty) break;
        afterParkSeq = page.last.parkSeq;
        for (final ParkedInboundEntry entry in page) {
          if (_shutdownRequested || _haltedForSuspend || handedOver >= _batchLimit) break pages;
          if (_parkedRedelivered.contains(entry.eventId)) continue;
          if (entry.redeliveries >= kMaxParkedRedeliveries) {
            _log(
              LogLevel.error,
              'parked inbound event never settled after ${entry.redeliveries} redeliveries → dropped: '
              'eventId=${entry.eventId} eventName=${entry.eventName}',
            );
            await parking.deleteParked(entry.eventId);
            continue;
          }
          final EventType? eventType = _registry.fromWireValue(entry.eventName);
          if (eventType == null) {
            _log(LogLevel.warn, 'parked inbound event of an unknown type kept: eventId=${entry.eventId} eventName=${entry.eventName}');
            continue;
          }
          final int deliveredTo = _dispatcher.dispatch(
            Envelope(
              id: entry.eventId,
              type: eventType,
              payload: entry.payload,
              sender: entry.senderAddr,
              timestamp: entry.timestamp,
              awaitsDurableCommit: entry.awaitsDurableCommit,
            ),
          );
          if (deliveredTo == 0) {
            // Nobody listens on its channel yet: keep it for the next subscriber.
            _parkedAwaitingSubscriber = true;
            _log(LogLevel.debug, 'parked inbound event has no subscriber yet, kept: eventId=${entry.eventId}');
            continue;
          }
          handedOver++;
          _parkedRedelivered.add(entry.eventId);
          await parking.markParkedRedelivered(entry.eventId);
          if (!entry.awaitsDurableCommit) {
            _parkedAwaitingSweep.add(entry.eventId);
          }
          _log(
            LogLevel.info,
            'redelivered parked inbound event (no decode): eventId=${entry.eventId} eventName=${entry.eventName} '
            'redelivery=${entry.redeliveries + 1}',
          );
        }
      }
      if (handedOver >= _batchLimit) {
        // More may be waiting: keep draining on the next tick.
        _maybeHasWork = true;
      }
    } catch (error) {
      _log(LogLevel.error, 'parked redelivery failed (entries stay parked): ${error.runtimeType}');
    }
  }

  /// PRD-235 IT-2a — route a classified decrypt failure. A retryable class is
  /// retried with backoff (then quarantined on exhaustion); everything else is
  /// quarantined (kept, never hard-deleted) for content re-request (IT-8).
  Future<void> _handleDecryptFailure(InboundEntry entry, CodecDecryptFailure failure) async {
    switch (failure.retryClass) {
      case InboundRetryClass.deferred:
        await _deferOrGiveUp(entry, failure);
      case InboundRetryClass.retryable:
        await _retryOrQuarantine(entry, reason: 'decrypt-retryable: ${failure.reason}', groupId: failure.groupId);
      case InboundRetryClass.quarantine:
      case InboundRetryClass.duplicate:
        _log(
          LogLevel.warn,
          'quarantine inbound event: eventId=${entry.eventId} eventName=${entry.eventName} '
          'class=${failure.retryClass.name}',
        );
        // PRD-235 IT-8 — surface a genuine decrypt-quarantine (missingPreKey /
        // noSession / malformed) so the app can show a "couldn't decrypt"
        // placeholder.
        //
        // PRD-261 IT-1 — a `duplicate` is normally benign already-received
        // content (no hole), BUT libsignal throws DuplicateMessageException for
        // ANY message below the stored chain iteration — including a
        // never-committed behind-chain group hole and a requeue re-decode of a
        // decrypt-succeeded-but-commit-failed row (D4). Promote such a duplicate
        // onto the hole path IFF the eventId-keyed committed discriminator (IT-0)
        // says it was never committed. A genuinely committed replay reads
        // committed and stays the benign no-op it is today, so G1's
        // delete-before-nack never fires for a routine redelivery — the exact
        // failure mode that got the naive G2 reverted.
        final bool isHole = failure.retryClass == InboundRetryClass.quarantine || await _isNeverCommittedDuplicate(entry, failure);
        final QuarantinedInboundEvent? hole = isHole
            ? QuarantinedInboundEvent(
                eventId: entry.eventId,
                senderAddr: entry.senderAddr,
                eventName: entry.eventName,
                reason: failure.reason,
                timestamp: entry.timestamp,
                // PRD-241 §4.0 IT-0 — non-null for a GROUP (Sender-Key) hole, so the
                // app can place the placeholder in the group and nack the sender.
                groupId: failure.groupId,
                // PRD-261 IT-3 — the cleartext `into` id, so a PAIRWISE-group hole
                // (groupId null, payload opaque) can still be routed to the group.
                cleartextChatId: entry.cleartextChatId,
              )
            : null;
        // AM-2611 — the host's placeholder first; a failure keeps the row.
        if (hole != null && !await _persistBeforeQuarantine(hole)) {
          await _retryOrQuarantine(
            entry,
            reason: 'before-quarantine failed: decrypt-${failure.retryClass.name}: ${failure.reason}',
            groupId: failure.groupId,
          );
          return;
        }
        await _store.markQuarantined(entry.eventId, lastError: 'decrypt-${failure.retryClass.name}: ${failure.reason}');
        if (hole != null) {
          _onQuarantined?.call(hole);
          // PRD-235D IT-3 — a genuine hole we now hand to Layer B: ACK it (under
          // ackAfterDecode) so the server stops redelivering a ciphertext that will
          // never decode. Safe for an IT-1-promoted duplicate too: it is provably
          // never-committed (IT-0), so the content is being recovered by the
          // resend path (PRD-241B / 235D) rather than by another redelivery —
          // the "could seal a loss" caveat only held before that recovery existed.
          _ackTerminalHole(entry);
        }
    }
  }

  /// AM-2611 — runs [_beforeQuarantine] for [hole]; false when it threw, in
  /// which case the caller must NOT retire the row.
  Future<bool> _persistBeforeQuarantine(QuarantinedInboundEvent hole) async {
    final Future<void> Function(QuarantinedInboundEvent)? persist = _beforeQuarantine;
    if (persist == null) {
      return true;
    }
    try {
      await persist(hole);
      return true;
    } catch (error) {
      _log(LogLevel.warn, 'beforeQuarantine failed → row kept for retry: eventId=${hole.eventId} error=${error.runtimeType}');
      return false;
    }
  }

  /// PRD-261 IT-1 — true when a `duplicate` decrypt failure is actually a
  /// never-committed behind-chain hole rather than a benign already-committed
  /// replay. Three guards make the G2 reclassification safe:
  ///   1. [_awaitInboundCommit] must be true for the event type — it is true
  ///      ONLY for the durable content types the app tracks AND only while the
  ///      commit-ledger flag is on, so a duplicate is never promoted while the
  ///      ledger is off, and control / idempotent-replay events never promote;
  ///   2. an ATOMIC committed marker ([_wasContentCommitted]) must be wired —
  ///      when it is `null` we CANNOT prove the message was never committed, so
  ///      we do NOT promote (a false "never-committed" would fire a spurious
  ///      `group_key_nack` → G1 delete of a HEALTHY chain: the reverted-G2 loss);
  ///   3. that atomic marker must say the wire eventId was NEVER committed. It is
  ///      keyed by the wire eventId and written ATOMICALLY with the content
  ///      commit (no `[content-commit, marker-write)` window), so a committed
  ///      replay reads `true` and stays the benign no-op it is today.
  Future<bool> _isNeverCommittedDuplicate(InboundEntry entry, CodecDecryptFailure failure) async {
    if (failure.retryClass != InboundRetryClass.duplicate) return false;
    final EventType? eventType = _registry.fromWireValue(entry.eventName);
    if (eventType == null || !_awaitInboundCommit(eventType)) return false;
    final Future<bool> Function(String eventId)? wasContentCommitted = _wasContentCommitted;
    if (wasContentCommitted == null) return false;
    return !(await wasContentCommitted(entry.eventId));
  }

  /// PRD-235 IT-2a — schedule a bounded, backed-off retry; once
  /// [_maxInboundAttempts] is reached the row is quarantined (kept) rather than
  /// retried forever or deleted.
  /// Keeps a deferred event pending, one attempt short of the cap at most. Past
  /// the quarantine TTL it gives up through the ordinary exhausted-retry path.
  Future<void> _deferOrGiveUp(InboundEntry entry, CodecDecryptFailure failure) async {
    final int nowMs = (await _clock.now()).millisecondsSinceEpoch;
    final String reason = 'decrypt-deferred: ${failure.reason}';
    if (nowMs - entry.timestamp > _quarantineTtlMs) {
      await _retryOrQuarantine(entry, reason: reason, groupId: failure.groupId, priorAttempts: _maxInboundAttempts - 1);
      return;
    }
    await _reschedule(entry, attempts: math.min(entry.attempts + 1, _maxInboundAttempts - 1), reason: reason);
  }

  Future<void> _retryOrQuarantine(InboundEntry entry, {required String reason, String? groupId, int? priorAttempts}) async {
    final int nextAttempts = (priorAttempts ?? entry.attempts) + 1;
    if (nextAttempts >= _maxInboundAttempts) {
      _log(LogLevel.warn, 'inbound retries exhausted → quarantine: eventId=${entry.eventId} attempts=$nextAttempts');
      // PRD-235D IT-1 — a retryable failure that exhausts its budget is a terminal
      // hole too, so surface it as a placeholder + nack (Layer B) instead of a
      // silent drop — the same visibility the direct `case quarantine` gives. The
      // retryable class is pairwise-only today (the codec forces any group failure
      // straight to quarantine), so [groupId] is normally null; it is threaded
      // through so a future group-retryable still places a GROUP placeholder.
      final QuarantinedInboundEvent hole = QuarantinedInboundEvent(
        eventId: entry.eventId,
        senderAddr: entry.senderAddr,
        eventName: entry.eventName,
        reason: 'retries-exhausted($nextAttempts): $reason',
        timestamp: entry.timestamp,
        groupId: groupId,
        // PRD-261 IT-3 — route a terminal-give-up hole to the group when the
        // wire carried a cleartext chat id (else null — a genuine 1:1 hole).
        cleartextChatId: entry.cleartextChatId,
      );
      // AM-2611 — the host's placeholder first. A failure keeps the row,
      // rescheduled at the cap (not counted again), so it is reported anew.
      if (!await _persistBeforeQuarantine(hole)) {
        await _reschedule(entry, attempts: entry.attempts, reason: 'before-quarantine failed: $reason');
        return;
      }
      await _store.markQuarantined(entry.eventId, lastError: 'retries-exhausted($nextAttempts): $reason');
      _onQuarantined?.call(hole);
      // PRD-235D IT-3 — terminal give-up: ACK (under ackAfterDecode) so the server
      // stops redelivering a ciphertext that has failed its whole retry budget.
      _ackTerminalHole(entry);
      return;
    }
    await _reschedule(entry, attempts: nextAttempts, reason: reason);
  }

  Future<void> _reschedule(InboundEntry entry, {required int attempts, required String reason}) async {
    final int nowMs = (await _clock.now()).millisecondsSinceEpoch;
    final int nextAttemptAt = nowMs + _inboundBackoffMs(attempts);
    _log(LogLevel.info, 'inbound retryable → rescheduled: eventId=${entry.eventId} attempt=$attempts nextAttemptAt=$nextAttemptAt');
    await _store.markRetryable(entry.eventId, attempts: attempts, nextAttemptAt: nextAttemptAt, lastError: reason);
  }

  /// PRD-235D IT-3 — ACK an event whose decrypt has TERMINALLY failed (a genuine
  /// quarantine hole or an exhausted retry), so the server stops redelivering a
  /// ciphertext that will never decode; recovery is Layer B's job from here.
  ///
  /// Only meaningful under [_ackAfterDecode]: with the flag off the ACK was
  /// already sent before decode (so the server was never going to redeliver), and
  /// this is a no-op. Deliberately never called for a `duplicate` — that is not a
  /// hole handed to Layer B and is not provably benign, so ACKing it could seal a
  /// decrypt-succeeded-but-commit-failed loss.
  void _ackTerminalHole(InboundEntry entry) {
    // Re-resolve the type from the entry (the failure paths do not thread it, and
    // a try-body local is not in scope in their catch); the event reached decode,
    // so it was a known type. A needsAck event is the only one the server tracks
    // for redelivery.
    final EventType? eventType = _registry.fromWireValue(entry.eventName);
    if (_ackAfterDecode() && eventType?.ack == EventAck.needsAck) {
      unawaited(sendAck(entry.eventId, entry.senderAddr));
    }
  }

  /// Exponential backoff (ms) for the [attempts]-th inbound retry, capped at
  /// [_inboundRetryMaxMs].
  int _inboundBackoffMs(int attempts) {
    final int exponent = (attempts - 1).clamp(0, 30);
    final int ms = _inboundRetryBaseMs * (1 << exponent);
    return ms >= _inboundRetryMaxMs ? _inboundRetryMaxMs : ms;
  }

  Future<void> _onRawEvent(RawInboundEvent raw) async {
    if (_stopping) return;
    if (await _dedup.isDuplicate(raw.id)) {
      _log(LogLevel.debug, 'skipping duplicate inbound event: eventId=${raw.id} eventName=${raw.name}');
      await _confirmTransportAccepted(raw);
      return;
    }
    // AM-4509 — the host's push handler already took this event: never stage it, so it is never decoded a second time.
    if (await _handledElsewhere(raw.id)) {
      await _retireHandledElsewhere(eventId: raw.id, eventName: raw.name, senderAddr: raw.senderAddr);
      await _confirmTransportAccepted(raw);
      return;
    }

    final InboundEntry entry = InboundEntry(
      eventId: raw.id,
      eventName: raw.name,
      rawData: raw.data,
      senderAddr: raw.senderAddr,
      timestamp: raw.timestamp,
      isBusy: raw.isBusy,
      seqno: raw.seqno,
      // AM-1310 — carry the opaque encryption-type hint through persistence so
      // the codec can route on it at decode time (survives a cross-restart row).
      encryptionType: raw.encryptionType,
      // PRD-261 IT-3 — carry the cleartext destination chat id so a decrypt
      // failure can be routed to the right chat even across a restart requeue.
      cleartextChatId: raw.cleartextChatId,
    );
    // PRD-235B Phase C — for a DURABLE event, defer the dedup ledger record to
    // the post-commit confirmCommitted call. Recording it here (at receive)
    // would let a redelivery be deduped away after the row was dispatched but
    // before it durably committed — the exact loss this phase closes. Until the
    // row leaves the store, isDuplicate still returns true from the row's own
    // presence, so within-session dedup is unaffected. Non-durable events keep
    // recording at receive (unchanged).
    //
    // PRD-240 A4 — the non-durable path folds the store insert and the dedup
    // ledger record into one storage operation (a single transaction on the
    // SQLite backend), halving the commits paid per ingested event.
    final EventType? rawType = _registry.fromWireValue(raw.name);
    if (rawType != null && _awaitInboundCommit(rawType)) {
      await _store.storeInbound(entry);
    } else {
      await _store.storeInboundRecordingProcessed(entry);
    }
    await _confirmTransportAccepted(raw);
    _maybeHasWork = true; // PRD-229 B2 — wake the gated process tick.
    // AM-2066 — INFO, not debug. Together with the `inbound:` line at dispatch
    // this bounds the receive→dispatch window for a single eventId, which is
    // what tells a row that never left the store apart from one the handler
    // swallowed. Debug is filtered at emit, so it never survives to an export.
    // Cost is ~1 line per ingested event (~2.8k/day in a field sample) against
    // a 50k-entry ring (AM-3014 cut it from 200k). The justification is
    // unchanged, because both numbers scale with the same traffic: the ring
    // now fills in ~1.9 days at the ~1.1k entries/hour measured from a real
    // session, over which this line contributes ~5.2k of the 50k — the same
    // ~10% share it held of 200k over 7.5 days.
    _log(LogLevel.info, 'stored inbound raw: eventId=${raw.id} eventName=${raw.name} ts=${raw.timestamp}');
  }

  /// AM-4509 (PRD-329) — asks the host whether it already took [eventId]. A host that cannot answer is treated as "no": the
  /// pipe then behaves exactly as it did before the host handler existed, never worse.
  Future<bool> _handledElsewhere(String eventId) async {
    final Future<bool> Function(String eventId)? probe = _wasHandledElsewhere;
    if (probe == null) {
      return false;
    }
    try {
      return await probe(eventId);
    } catch (error) {
      _log(LogLevel.warn, 'host handled-event probe failed (treated as not handled): eventId=$eventId error=${error.runtimeType}');
      return false;
    }
  }

  /// AM-4509 (PRD-329) — retires an event the host already took, without decoding it: records it in the dedup ledger so a
  /// redelivery is recognised without asking the host again, and re-sends the transport ACK for a type that needs one. The
  /// host acknowledged it too, but an ACK that failed there would otherwise leave the server redelivering it for seven days;
  /// the ACK is idempotent on the server.
  Future<void> _retireHandledElsewhere({required String eventId, required String eventName, required String senderAddr}) async {
    _log(LogLevel.info, 'inbound event already taken by the host handler (not decoded): eventId=$eventId eventName=$eventName');
    await _dedup.record(eventId);
    final EventType? type = _registry.fromWireValue(eventName);
    if (type != null && type.ack == EventAck.needsAck) {
      unawaited(sendAck(eventId, senderAddr));
    }
  }

  Future<void> _confirmTransportAccepted(RawInboundEvent raw) async {
    try {
      await _transport.confirmAccepted(raw);
    } catch (error) {
      // The comm_pipe row is already durable at this point. A journal-backed
      // transport keeps its copy and retries it; dedup will recognize that
      // replay and confirm it later. Never let a platform-channel failure stop
      // this newly stored row from waking the processing loop.
      _log(LogLevel.warn, 'transport receipt confirmation failed (retaining transport copy): eventId=${raw.id} error=${error.runtimeType}');
    }
  }

  /// PRD-235B Phase C — the app's durable-commit confirmation for a dispatched
  /// inbound event. Called by the app-layer handler AFTER it has committed the
  /// event to its own DB (e.g. `MessageRepository.insert`), it:
  ///   1. records [eventId] in the dedup ledger (`recordProcessed`) — the
  ///      terminal-outcome record that outlives the inbound row, so a post-commit
  ///      redelivery is deduped;
  ///   2. deletes the inbound row (`markCommitted`), which for a durable event
  ///      was deliberately left `processing` by [processQueue].
  ///
  /// The ledger write precedes the delete so a crash between the two leaves the
  /// row `processing` (re-delivered, re-committed idempotently by the handler) —
  /// never a deleted-but-unrecorded event. Only ever called by the app for the
  /// event types its [_awaitInboundCommit] gate marks durable; a stray call for
  /// any other event is safe (an already-`processed` row is simply deleted a
  /// tick early, and the ledger insert is idempotent).
  Future<void> confirmCommitted(String eventId) async {
    try {
      await _dedup.record(eventId);
      await _store.markCommitted(eventId);
    } catch (error) {
      _log(LogLevel.error, 'confirmCommitted failed: eventId=$eventId error=${error.runtimeType}');
    }
  }

  /// AM-3234: checked queue settlement only, without legacy error suppression.
  /// No ACK is sent. The host's application commit must precede this call.
  Future<InboundQueueSettlementResult> confirmCommittedChecked(String eventId) {
    final EventStore store = _store;
    if (store is! DurableInboundQueueSettlementStore) {
      return Future<InboundQueueSettlementResult>.error(UnsupportedError('Durable inbound queue settlement is unavailable.'));
    }
    return (store as DurableInboundQueueSettlementStore).settleInboundQueueDurably(eventId);
  }

  /// AM-1925 — the failure counterpart to [confirmCommitted]: the app dispatched
  /// this event, decrypted it successfully, and then FAILED to commit it (parse
  /// error, FK violation, disk full, …).
  ///
  /// Without this signal the row simply stayed re-deliverable, and the only
  /// retry the pipe owns is a re-DECRYPT — structurally impossible once the
  /// first decode advanced the ratchet. The next pass therefore raised
  /// DuplicateMessageException, which [_handleDecryptFailure] filed as
  /// `class=duplicate`: benign-looking, silent, and terminal. The content was
  /// gone and nothing said so.
  ///
  /// So retire the row here, with the real reason, and surface it as a hole:
  ///   1. [EventStore.markQuarantined] with the caller's downstream error, so
  ///      the row is terminal (never re-fed to the decrypt stage) and the
  ///      breadcrumb names the actual failure instead of `decrypt-duplicate`;
  ///   2. `_onQuarantined` so the IT-8 placeholder + Layer-B recovery request
  ///      run — the visible lost-message signal.
  ///
  /// The never-committed claim here does NOT come from the dedup ledger. It is
  /// reported by the committing party itself, which is the only component that
  /// can know: that is why firing the nack from here is safe where inferring it
  /// from the ledger (the reverted G2) was not. The caller must therefore only
  /// invoke this for a failure that provably precedes its content commit.
  ///
  /// Best-effort and idempotent-safe, like [confirmCommitted]: a stray call for
  /// an already-deleted row updates nothing.
  Future<void> confirmFailed(String eventId, String reason) async {
    try {
      final InboundEntry? entry = await _store.getInboundById(eventId);
      _log(
        LogLevel.warn,
        'downstream commit failed → quarantine (kept): eventId=$eventId '
        'eventName=${entry?.eventName ?? 'unknown'}',
      );
      // AM-2611 — a hole this report will surface (see the two guards below)
      // goes to the host's [_beforeQuarantine] FIRST. A failure keeps the row:
      // a `processing` one is rescheduled, so its next pass re-decodes into a
      // never-committed duplicate and reports the hole again.
      if (entry != null && (entry.status == InboundEntryStatus.processing || entry.status == InboundEntryStatus.processed)) {
        if (!await _persistBeforeQuarantine(_downstreamHole(entry, reason))) {
          await _retryOrQuarantine(entry, reason: 'before-quarantine failed: downstream: $reason');
          return;
        }
      }
      if (entry == null && await _surfaceParkedHole(eventId, reason)) {
        return;
      }
      await _store.markQuarantined(eventId, lastError: 'downstream: $reason');
      if (entry == null) {
        // The row is already gone (non-durable grace-swept, or the ledger flag
        // was off). Nothing to place a routed placeholder against — the caller's
        // own metric is the remaining signal.
        return;
      }
      if (entry.status != InboundEntryStatus.processing && entry.status != InboundEntryStatus.processed) {
        // `markQuarantined` is guarded on PROCESSING, so a repeated or late
        // report writes nothing — but re-firing the hole signal is NOT free:
        // `QuarantinePlaceholderService` sends its `group_key_nack` BEFORE the
        // by-eventId placeholder idempotency check, so a duplicate costs a real
        // Sender-Key re-exchange and double-counts the `quarantine_hole` canary.
        // Suppressed here: `failed` (the hole already surfaced), and `pending` /
        // `acked` (not claimed by this dispatch — `requeueInFlight` will
        // re-deliver, so a hole now would be a lie about a message that may yet
        // commit).
        //
        // `processed` MUST stay on the firing side, which is why this is an
        // allowlist rather than `!= processing`. `awaitInboundCommit` is read
        // live (`CommitLedgerFeatureGate.instance.isEnabled`, wired in
        // secure_messenger_module.dart) at DISPATCH, while the failure report
        // re-reads it in message_channel_handler.dart. Flip the flag on
        // mid-session and a row dispatched down the non-durable branch sits at
        // `processed` awaiting its grace sweep: `markQuarantined` cannot retire
        // it and the content is genuinely lost, so that hole has to surface —
        // it is the exact silence AM-1925 exists to end.
        return;
      }
      // No ACK here: this event DECODED, so `processQueue` already sent its ack
      // on the decode-success path. `_ackTerminalHole` exists for events that
      // never decoded at all.
      _onQuarantined?.call(_downstreamHole(entry, reason));
    } catch (error) {
      _log(LogLevel.error, 'confirmFailed failed: eventId=$eventId error=${error.runtimeType}');
    }
  }

  /// AM-3856 — [confirmFailed] for a parked envelope: parking removed its
  /// inbound row, so the parked entry is what surfaces the hole, the same one
  /// the row would have (the placeholder and the recovery request), and is
  /// then retired. Returns false when [eventId] is not parked. A hole the host
  /// could not persist first keeps the entry, for the next session.
  Future<bool> _surfaceParkedHole(String eventId, String reason) async {
    final EventStore store = _store;
    if (store is! DecodedInboundParkingStore) return false;
    final DecodedInboundParkingStore parking = store as DecodedInboundParkingStore;
    final ParkedInboundEntry? parked = await parking.getParkedInboundById(eventId);
    if (parked == null) return false;
    final QuarantinedInboundEvent hole = QuarantinedInboundEvent(
      eventId: parked.eventId,
      senderAddr: parked.senderAddr ?? '',
      eventName: parked.eventName,
      reason: 'downstream: $reason',
      timestamp: parked.timestamp,
      groupId: null,
      cleartextChatId: parked.cleartextChatId,
    );
    if (!await _persistBeforeQuarantine(hole)) {
      _log(LogLevel.warn, 'parked event failed downstream; hole not persisted, entry kept: eventId=$eventId');
      return true;
    }
    await parking.deleteParked(eventId);
    _log(LogLevel.warn, 'parked event failed downstream → hole surfaced, entry retired: eventId=$eventId eventName=${parked.eventName}');
    _onQuarantined?.call(hole);
    return true;
  }

  static QuarantinedInboundEvent _downstreamHole(InboundEntry entry, String reason) => QuarantinedInboundEvent(
    eventId: entry.eventId,
    senderAddr: entry.senderAddr,
    eventName: entry.eventName,
    reason: 'downstream: $reason',
    timestamp: entry.timestamp,
    // A post-decode failure carries no decrypt-time groupId; the cleartext
    // `into` id is what routes a group hole to its chat (PRD-261 IT-3).
    groupId: null,
    cleartextChatId: entry.cleartextChatId,
  );

  /// Sends the transport ACK for an inbound event.
  ///
  /// PRD-235 IT-2a — this deliberately does NOT mutate the inbound row's status.
  /// The ACK is fired (fire-and-forget) BEFORE decode, so if it also marked the
  /// row `ACKED` its async completion could land during a LATER processing pass
  /// (when the row is legitimately `PROCESSING` again) and clobber the terminal
  /// state decode chose — turning a deliberately-kept retryable/quarantined row
  /// into an `ACKED` row that `deleteDispatched` then silently deletes. The
  /// transport receipt and the local durability status are separate concerns:
  /// the row's lifecycle is owned solely by the `processQueue` pass. (Crash
  /// recovery is unaffected — an un-dispatched row stays `PROCESSING`, which
  /// `requeueInFlight` already re-queues.)
  Future<void> sendAck(String eventId, String senderAddr) async {
    // AM-1724 — guarded at the method, so every caller is covered wherever
    // the grace period happens to expire. An ack enqueued now would write to
    // a store the host may have closed, and it would claim receipt of an
    // event this pass is abandoning rather than delivering. Skipping is safe:
    // the row stays `processing`, the peer re-sends, and the ack is emitted
    // when the event is genuinely processed next session.
    if (_shutdownRequested) {
      _log(LogLevel.debug, 'inbound ack skipped: shutdown wait resolved (eventId=$eventId)');
      return;
    }
    try {
      final ack = AckMessage(acknowledgedEventUuids: <String>[eventId]);
      await _ackOutbound.enqueue(
        type: EventType.commPipeAck,
        payload: ack.toMap(),
        recipients: <String>[senderAddr],
        options: const SendOptions(priority: Priority.high),
      );
      await _ackOutbound.flush();
    } catch (error) {
      _log(LogLevel.error, 'failed to ack inbound event: eventId=$eventId error=${error.runtimeType}');
    }
  }

  /// PRD-CP-43 — enqueue a minimal, plaintext heartbeat addressed to this
  /// device. Mirrors [sendAck] (high priority, best-effort). The echo
  /// round-trips over the realtime transport (server fan-out, §3 D1/D2),
  /// proving the socket is alive and yielding an RTT sample.
  ///
  /// PRD-229 A1 — no dedicated flush: the enqueue wakes the outbound batch
  /// tick, so the probe rides the next scheduled batch (≤ one batch
  /// interval later) instead of paying its own HTTP POST. The watchdog
  /// thresholds are tens of seconds, so sub-second send jitter is noise.
  Future<void> _sendHeartbeat() async {
    if (_stopping) return;
    final String? selfAddr = _selfAddrProvider?.call();
    if (selfAddr == null || selfAddr.isEmpty) {
      _logHeartbeat(LogLevel.debug, 'heartbeat send skipped: no self address');
      return;
    }
    try {
      final int sentAtMs = (await _clock.now()).millisecondsSinceEpoch;
      final HeartbeatMessage hb = HeartbeatMessage(sentAtMs: sentAtMs, seq: ++_heartbeatSeq);
      await _ackOutbound.enqueue(
        type: EventType.commPipeHeartbeat,
        payload: hb.toMap(),
        recipients: <String>[selfAddr],
        options: const SendOptions(priority: Priority.high),
      );
      // Normal-flow probe send — debug keeps the periodic tick out of
      // the default info-level stream; the watchdog lines below stay
      // at info/error because they signal an anomaly.
      _logHeartbeat(LogLevel.debug, 'heartbeat probe enqueued: seq=${hb.seq} sentAtMs=$sentAtMs (awaiting echo over realtime transport)');
    } catch (error) {
      _logHeartbeat(LogLevel.warn, 'heartbeat send failed: ${error.runtimeType}');
    }
  }

  /// PRD-245 — force a full inbound-transport reconnect on demand, for callers
  /// outside the heartbeat that already KNOW the socket is presumed stale.
  ///
  /// The motivating case is desktop resume-from-suspend: while the host is
  /// suspended every Dart timer is frozen, so the heartbeat's tick-counted idle
  /// clock measures no elapsed time across the sleep. If the peer silently
  /// dropped the TCP connection (a NAT expiring its state, the common case) the
  /// transport still reports `isConnected == true`, the `processQueue`
  /// rising-edge detector sees no edge, and the watchdog needs a full
  /// `interval × reconnectMultiplier` of POST-WAKE wall time before it heals —
  /// 45 s with the app's 30 s interval. The host observes the real wake event,
  /// so it can collapse that window to zero.
  ///
  /// Same semantics as the watchdog path (that is literally what it calls): the
  /// reconnect ignores `isConnected`, and a catch-up drain follows it, so events
  /// that landed server-side while the socket was dead are recovered rather than
  /// left as a stranded tail.
  ///
  /// [reason] tags the log line and the drain, and since AM-3269 it is also a
  /// DIMENSION on the host's drain metric. Pass a fixed, low-cardinality
  /// label — never a call uuid, event id or any other per-occurrence value.
  Future<void> forceRealtimeReconnect({String reason = 'host-request'}) => _forceReconnect(reason: reason);

  /// PRD-CP-43 — watchdog hard reset. Forces a full inbound-transport
  /// reconnect regardless of a possibly-stale `isConnected == true`.
  Future<void> _forceReconnect({String reason = 'heartbeat-reconnect'}) async {
    if (_stopping) return;
    final int startMs = (await _clock.now()).millisecondsSinceEpoch;
    if (_stopping) return;
    // The probe goes out through the outbound path and has to come back on
    // this socket. If it does not, inbound is dead — a socket that still
    // reports connected and subscribed can be exactly that. Leaving it up
    // only delivers the missed events on the later HTTP drain. Replace it,
    // then drain whatever the server still holds.
    _logHeartbeat(
      LogLevel.info,
      'forced reconnect ($reason): probe did not return inbound — '
      'replacing the client regardless of isConnected=${_transport.isConnected}',
    );
    try {
      // reconnect() reuses the client. On Windows that left the original
      // socket open and the channel unsubscribed, so the warning repeated
      // every minute and the call arrived only on the drain below.
      await _transport.rebuild();
      final int elapsedMs = (await _clock.now()).millisecondsSinceEpoch - startMs;
      _logHeartbeat(LogLevel.info, 'forced reconnect ($reason): completed in ${elapsedMs}ms (isConnected=${_transport.isConnected})');
      // A watchdog reconnect is a connection edge just like a cold-start
      // (`first-connect`) or a Pusher-driven reconnect, so it must trigger
      // the PRD-87/PRD-125 HTTP catch-up drain to recover events buffered
      // while the socket was stale.
      //
      // The [processQueue] rising-edge detector (false → true of
      // `_transport.isConnected`) cannot cover this case: the watchdog
      // fires precisely when the realtime socket is stale-`connected`
      // (`isConnected` stays `true` across the reconnect), so there is no
      // transition for it to observe. Without an explicit drain here,
      // events that arrived while the socket was dead — e.g. the caller's
      // trickled `call_candidate_add` ICE candidates during a backgrounded
      // call — sit on the server until some unrelated later drain, by which
      // point WebRTC has already failed to form a candidate pair.
      //
      // Fire-and-forget; the fetch transport coalesces concurrent calls and
      // [_maybeDrainFetchTransport] collapses onto any in-flight drain via
      // [_drainInFlight], so this never doubles up with the cold-start or
      // forced drains.
      if (!_stopping) {
        unawaited(_maybeDrainFetchTransport(reason: reason));
      }
    } catch (error) {
      _logHeartbeat(LogLevel.error, 'forced reconnect ($reason) failed: ${error.runtimeType}');
    }
  }

  /// PRD-253 — absolute-silence recovery: discard the transport's underlying
  /// client and rebuild it, then catch up over HTTP.
  ///
  /// The last healer in the chain. `reconnect()` reuses the same client, so it
  /// cannot clear a wedge inside the client itself; this is the in-process
  /// equivalent of the app restart the bug report describes as the only fix.
  Future<void> _forceRebuild() async {
    if (_stopping) return;
    _logHeartbeat(
      LogLevel.warn,
      'heartbeat floor: no realtime frame for the absolute-silence window — '
      'rebuilding the inbound transport (isConnected=${_transport.isConnected})',
    );
    try {
      await _transport.rebuild();
      _logHeartbeat(LogLevel.info, 'heartbeat floor: transport rebuilt (isConnected=${_transport.isConnected})');
    } catch (error) {
      _logHeartbeat(LogLevel.error, 'heartbeat floor: transport rebuild failed: ${error.runtimeType}');
    }
    if (!_stopping) {
      // A rebuilt transport is a connection edge like any other, so the PRD-87
      // catch-up must run — anything that arrived while the client was wedged is
      // still server-side.
      unawaited(_maybeDrainFetchTransport(reason: 'heartbeat-rebuild'));
    }
  }

  Future<void> _markDeliveredFromAckPayload(Map<String, dynamic> payload, {required String senderAddr}) async {
    final AckMessage ackMessage;
    try {
      ackMessage = AckMessage.fromMap(payload);
    } on FormatException {
      _log(LogLevel.error, 'message_ack payload did not contain acknowledgedEventUuids list');
      return;
    }

    // AM-3011 — stale ids are counted, not narrated. This used to log a warn
    // per id with the WHOLE ACK payload interpolated into it, so a peer
    // returning from a long offline period — or any ACK for a row the outbound
    // TTL sweep has since purged — flooded the Talker ring with N copies of the
    // same payload. One short line per ACK, at info, with no payload.
    int stale = 0;
    for (final eventId in ackMessage.acknowledgedEventUuids) {
      final bool existsInStore = await _ackOutbound.hasPersistedEvent(eventId, recipientAddr: senderAddr);
      if (!existsInStore) {
        stale++;
        continue;
      }
      await _ackOutbound.onDelivered(eventId, recipientAddr: senderAddr);
    }
    if (stale > 0) {
      _log(
        LogLevel.info,
        'message_ack: $stale of ${ackMessage.acknowledgedEventUuids.length} id(s) '
        'no longer persisted (already delivered or TTL-swept)',
      );
    }
  }

  void dispose() {
    stop();
    _dispatcher.dispose();
  }

  /// PRD-125 §9.2.1 — public, app-callable forced catch-up fetch.
  ///
  /// Bypasses the realtime-state gating used by the auto-triggers in
  /// [start] (`reason: 'first-connect'`) and [processQueue]
  /// (`reason: 'reconnect'`) so callers can demand a fresh drain
  /// regardless of whether the realtime transport reports a stale
  /// `connected` state. On iOS (PRD-125 §1.4), the OS can suspend the WebSocket while
  /// `_transport.isConnected` keeps returning `true`.
  ///
  /// Returns the number of envelopes emitted to the inbound stream
  /// during this drain. Returns 0 when no fetch transport is
  /// configured, the pipe is shutting down, the pipe is not listening
  /// to the fetch stream yet (not started, or [start] still running:
  /// AM-4279), or the underlying `GET /api/v3/events` request failed /
  /// timed out.
  ///
  /// Idempotent: a concurrent forced or auto-trigger drain is
  /// coalesced onto the in-flight Future via [_drainInFlight], so
  /// two near-simultaneous callers (e.g. CallKit ring + lifecycle
  /// resume in the same wake) issue a single HTTP roundtrip.
  Future<int> drainPending({Duration timeout = const Duration(seconds: 5)}) {
    return _maybeDrainFetchTransport(reason: 'forced', timeout: timeout);
  }

  /// PRD-CP-38 — fire a fetch-transport drain unless one is already
  /// in flight or the pipe is shutting down. The fetch transport
  /// itself coalesces concurrent calls; this guard is belt-and-braces
  /// to keep log noise predictable and to avoid scheduling redundant
  /// async work.
  ///
  /// Returns the number of envelopes emitted to the inbound stream
  /// during this drain. Existing internal call sites use
  /// `unawaited(...)` and discard the value; PRD-125 §9 made the
  /// return type non-`void` so the new public [drainPending] API
  /// can surface the count.
  ///
  /// AM-3269 — [reason] now also reaches the host metric sink as a
  /// dimension. Keep it a LOW-CARDINALITY label: never interpolate a call
  /// uuid, event id, chat id or any other per-occurrence value into it.
  Future<int> _maybeDrainFetchTransport({required String reason, Duration timeout = const Duration(seconds: 10)}) {
    final FetchInboundTransport? fetch = _fetchTransport;
    if (fetch == null) return Future<int>.value(0);
    if (_stopping) return Future<int>.value(0);
    // AM-4279 — the GET is destructive on read and `fetch.events` is a
    // broadcast stream: with no ingest subscription every fetched event is
    // dropped, and the server will not offer it again. [start] clears
    // `_stopping` before it awaits `requeueInFlight` and subscribes only
    // after it, and a pipe never started has `_stopping` false too, so the
    // stop check alone let a drain through in both. What the server holds
    // stays there for [start]'s first-connect drain or the next one asked.
    if (_fetchSub == null) {
      _log(LogLevel.info, 'fetch drain skipped (fetch stream not listened to yet): reason=$reason');
      return Future<int>.value(0);
    }
    final Future<int>? pending = _drainInFlight;
    if (pending != null) {
      _log(LogLevel.debug, 'fetch drain coalesced (in-flight): reason=$reason');
      return pending;
    }
    final Future<int> started = _runDrain(fetch: fetch, reason: reason, timeout: timeout);
    _drainInFlight = started;
    started.whenComplete(() {
      if (identical(_drainInFlight, started)) _drainInFlight = null;
    });
    return started;
  }

  Future<int> _runDrain({required FetchInboundTransport fetch, required String reason, required Duration timeout}) async {
    try {
      _log(LogLevel.debug, 'fetch drain start: reason=$reason');
      // AM-3269 — remember WHICH subscription was draining into the pipe. A
      // `stop()` mid-GET cancels it without disposing the transport, so the
      // emit loop runs to the end and the answer reads `drained` while every
      // event is dropped: `fetch.events` is a BROADCAST stream, and an `add`
      // with nobody listening is silently discarded. The GET is destructive
      // on read, so the server will not offer them again.
      // See [_withIngestOutcome] for which host paths call `stop()`.
      final StreamSubscription<RawInboundEvent>? ingestAtStart = _fetchSub;
      final FetchDrainResult result = _withIngestOutcome(await fetch.drainPending(timeout: timeout), ingestAtStart: ingestAtStart);
      if (result.isComplete) {
        _log(LogLevel.info, 'fetch drain done: reason=$reason outcome=${result.outcome.name} emitted=${result.emitted}');
      } else {
        // AM-3269 — a DISTINCT prefix at warn. A dashboard counting
        // `fetch drain done` will stop counting failures as successes, which
        // is the whole point of this ticket.
        _log(LogLevel.warn, 'fetch drain INCOMPLETE: reason=$reason $result');
      }
      _reportDrain(result, reason);
      return result.emitted;
    } catch (error) {
      _log(LogLevel.error, 'fetch drain failed: reason=$reason error=${error.runtimeType}');
      _reportDrain(FetchDrainResult(outcome: FetchDrainOutcome.transportError, errorKind: error.runtimeType.toString()), reason);
      return 0;
    }
  }

  /// AM-3269 — a drain whose events had nowhere to go did NOT complete.
  ///
  /// [InboundPipe.stop] cancels `_fetchSub` and leaves `_fetchTransport`
  /// alive (only `shutdown` disposes it). In the ARX host, four paths reach
  /// it, and every one of them is a moment a catch-up drain may be mid-GET:
  ///
  ///  * backgrounding, via `CommPipe.quiesceForSuspend(stopTransports: true)`
  ///    (`app_lifecycle_tracker.dart`, the `paused` branch) — taken whenever
  ///    there is no active call, the host is not a desktop resident and it
  ///    runs no background messaging service, i.e. on iOS and standard
  ///    Android every single time the app leaves the foreground;
  ///  * a connectivity drop (`device_connectivity_service.dart`);
  ///  * logout and account switch (`app_bloc.dart`).
  ///
  /// The transport cannot see any of this: its own controller is a broadcast
  /// stream the host also subscribes to (`InboundOriginTracker`), so
  /// `hasListener` stays true. Only the pipe knows whether ITS ingest was
  /// live, so only the pipe can tell.
  ///
  /// The subscription is compared by IDENTITY, not for null: a stop followed
  /// by a start re-subscribes, and the events emitted in between were still
  /// dropped.
  FetchDrainResult _withIngestOutcome(FetchDrainResult result, {required StreamSubscription<RawInboundEvent>? ingestAtStart}) {
    final bool ingestLive = ingestAtStart != null && identical(_fetchSub, ingestAtStart) && !_stopping;
    if (ingestLive || !result.isComplete || result.emitted == 0) return result;
    return FetchDrainResult(
      // Nothing reached the inbound stream, which is what this pipe's
      // `emitted` has always meant; the count the transport handed to its own
      // stream is kept as `available`, i.e. what was taken from the server.
      outcome: FetchDrainOutcome.truncated,
      available: result.emitted,
      skipped: result.skipped,
      elapsedMs: result.elapsedMs,
    );
  }

  /// AM-3269 — hand the outcome to the host metric sink. The sink is HOST code
  /// running inside the pipe's control flow; a throwing sink must never change
  /// what the pipe does (the same rule [_log] states for AM-1724).
  void _reportDrain(FetchDrainResult result, String reason) {
    try {
      _onFetchDrain?.call(result, reason);
    } catch (_) {
      // Intentionally swallowed — observability must never break a drain.
      // But a sink that throws means the metric silently never arrives, and
      // the host's own internal-error log only writes in debug: say it once,
      // through the pipe's sink, so a release log is not simply blank.
      if (!_fetchDrainObserverThrew) {
        _fetchDrainObserverThrew = true;
        _log(LogLevel.warn, 'fetch drain observer threw — drain outcomes are not being reported for this session');
      }
    }
  }

  /// AM-1724 — `_onLog` is a HOST-INJECTED sink, i.e. host code running
  /// inside the pipe's control flow. A throwing sink must never change what
  /// the pipe does: on the `shutdown` timeout path it would otherwise make
  /// `shutdown` THROW instead of returning `false`, breaking the bounded,
  /// non-throwing contract teardown callers rely on.
  void _log(LogLevel level, String message) {
    try {
      _onLog?.call(level, message);
    } catch (_) {
      // Intentionally swallowed — there is nowhere to report a failing
      // logger to except the logger.
    }
  }

  /// PRD-CP-43 — emit on the dedicated heartbeat channel when wired,
  /// otherwise fall back to the inbound channel.
  void _logHeartbeat(LogLevel level, String message) {
    (_heartbeatOnLog ?? _onLog)?.call(level, message);
  }
}
