import 'dart:async';
import 'dart:math' as math;

import '../codec/codec_decrypt_failure.dart';
import '../codec/codec_registry.dart';
import '../codec/decode_rejected_exception.dart';
import '../codec/event_codec.dart';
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

  /// Raised by every [start].
  int _starts = 0;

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

  /// AM-5301 — raised when the store is cleared. What was read or decoded before that is not written, acknowledged or handed over any
  /// more: the next one to listen may be another account.
  int _generation = 0;

  /// Asked by whoever began something with the store, at any time later: whether that belongs to nobody any more. Taken when it begins,
  /// not when it writes: a clearing in between is what it is for.
  bool Function() _whetherOver() {
    final int generation = _generation;
    return () => _shutdownRequested || generation != _generation;
  }

  /// AM-5301 — the [_generation] each envelope was handed out in: what the host gives back after a clearing belongs to nobody.
  final Expando<int> _handedOutIn = Expando<int>();

  /// Received events with [EventType.momentary] that wait for the next pass. They are never stored.
  final Set<InboundEntry> _momentary = Set<InboundEntry>.identity();

  /// The ids of those that came last: the same event may come twice.
  final Set<String> _momentarySeen = <String>{};

  /// How many of them are kept, and how many ids. The oldest go first.
  static const int _momentaryMost = 1000;

  /// Moves on with every [_clearMomentary]: one that was being read then is not handed over.
  int _momentaryClearings = 0;

  void _clearMomentary() {
    _momentaryClearings++;
    _momentary.clear();
  }

  /// Lets go of everything that is under way or in the host's hands: the store is being cleared.
  void discardRunning() {
    _generation++;
    _clearMomentary();
    _momentarySeen.clear();
    _parkedInHand.clear();
    _knownTaken.clear();
    _refusedNotKept.clear();
    _unansweredParked.clear();
    _clearParkedWork();
    _parkedAwaitingSweep.clear();
    _handedOverAt.clear();
    _hasArrived = false;
    _countedParked = null;
    _failedReads.clear();
    _owedAnswers.clear();
  }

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

  /// AM-5699 — from a connection until its channel delivers, also when [_reconnectDrainFallback] is over: what the fetch then brings can be without
  /// something that was sent after it and before the channel delivered. So the first frame asks once more.
  bool _awaitsChannel = false;

  /// AM-5699 — the same for the channel's confirmation: a frame of the connection before can still be on its way and look like the first one.
  bool _awaitsConfirmation = false;
  static const String _kConfirmation = 'pusher:subscription_succeeded';

  /// AM-5699 — one more fetch is due after the one under way; see [_fetchAnew].
  ({Completer<FetchDrainResult> completion, String reason})? _owesFetch;

  /// AM-5699 — the waits before a fetch that failed is repeated, each up to half shorter or longer: when the server fails, it fails for all
  /// at once, and they must not all be back in the same second.
  static const List<Duration> _kRepeatWaits = <Duration>[Duration(seconds: 2), Duration(seconds: 10)];
  static final math.Random _random = math.Random();
  Timer? _repeatTimer;

  /// Repeats since the last fetch that was asked for.
  int _repeats = 0;

  /// AM-5699 — [start] found no connection: the first one that comes later is caught up on like a reconnect.
  bool _startedWithoutConnection = false;

  Future<FetchDrainResult>? _drainInFlight;
  Future<FetchDrainResult>? _lastDrain;
  bool _drainSent = false;
  static const FetchDrainResult _notAttempted = FetchDrainResult(outcome: FetchDrainOutcome.notAttempted);

  /// AM-5356 — the time for a fetch the pipe asks for itself: a long queue on a slow line.
  static const Duration kOwnFetchLimit = Duration(minutes: 2);

  /// AM-5356 — how long [drainPending] waits when a fetch is already running.
  static const Duration _kJoinedWait = Duration(seconds: 10);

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
  /// Decoding it would be a second decrypt of a ratchet step that already advanced (a duplicate, then a quarantine). AM-5356 —
  /// asked when a pass takes events up, never while they are stored ([_takenByHost]). `null` (the default) never asks.
  final Future<bool> Function(String eventId)? _wasHandledElsewhere;

  /// AM-5356 — the same question for a whole batch; [_wasHandledElsewhere] is not asked then.
  final Future<Set<String>> Function(List<String> eventIds)? _whichHandledElsewhere;

  /// AM-5356 — awaited before each event is taken up: `true` when the host took it since it was asked. `null` (the default) waits for nothing.
  /// Not for parked ones: those the host was handed stay out of the walk, also when the pipe is started again ([_parkedInHand]).
  final Future<bool> Function(String eventId)? _beforeDecode;

  /// AM-5301 — whether the decoded [payload] of an event may be kept in the store until the host has committed it. Asked for
  /// durable content only, before the key that decoded it is settled: every other use of the key store waits for the answer.
  /// `null` (the default), `false`, an error or no answer within [kMayKeepWait] keeps nothing.
  final FutureOr<bool> Function(EventType type, Map<String, dynamic> payload, String? sender)? _mayKeepDecoded;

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

  /// From [start] until the fetch after the subscription is stored or given up: until then the server may hold something older
  /// than what arrives.
  bool _awaitsFirstFetches = false;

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
    Future<Set<String>> Function(List<String> eventIds)? whichHandledElsewhere,
    Future<bool> Function(String eventId)? beforeDecode,
    FutureOr<bool> Function(EventType type, Map<String, dynamic> payload, String? sender)? mayKeepDecoded,
    bool Function(EventType)? signalParkedInboundWork,
    Future<void Function()?> Function()? acquireDecodeLease,
    Duration drainBudget = const Duration(seconds: 3),
    Duration startCatchUpWait = const Duration(milliseconds: 1500),
    Duration reconnectDrainFallback = const Duration(seconds: 5),
    Duration arrivalGap = const Duration(milliseconds: 250),
    Duration handOverGrace = const Duration(seconds: 1),
    Stopwatch? uptime,
  }) : _transport = transport,
       _fetchTransport = fetchTransport,
       _store = store,
       _codecs = codecs,
       _dispatcher = dispatcher,
       _ackOutbound = ackOutbound,
       _registry = registry,
       _clock = clock,
       _uptime = uptime ?? (Stopwatch()..start()),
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
       _whichHandledElsewhere = whichHandledElsewhere,
       _beforeDecode = beforeDecode,
       _mayKeepDecoded = mayKeepDecoded,
       _signalParkedInboundWork = signalParkedInboundWork,
       _acquireDecodeLease = acquireDecodeLease,
       _drainBudget = drainBudget,
       _startCatchUpWait = startCatchUpWait,
       _reconnectDrainFallback = reconnectDrainFallback,
       _arrivalGap = arrivalGap,
       _handOverGrace = handOverGrace,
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
        forceReconnect: () => _forceReconnect(keepBackoff: true),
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
  ///
  /// A stop or another start while this one waits ends it, without an error:
  /// whatever listens, ticks or connects from then on is not its own.
  Future<void> start({Duration processInterval = const Duration(seconds: 1)}) async {
    _stopping = false;
    final int own = ++_starts;
    bool isOver() => _stopping || own != _starts;
    _haltedForSuspend = false;
    // AM-3856 — a new session hands every parked envelope over again. A pipe
    // that is only started again keeps [_parkedInHand]: the host has those.
    _mayFindParked = true;
    _startedAtMs = null;
    _oweAnswers();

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
    // No other wait from here to the connect.
    if (isOver()) return;

    // PRD-235 IT-3 — cancel any prior subscriptions before re-listening. These
    // transports expose BROADCAST streams, so a second start() without an
    // intervening stop() would otherwise STACK a second listener and process
    // every frame twice (a requeue-storm amplifier). Idempotent/gated start()
    // (SecureMessengerImpl + AppLifecycleTracker) makes a double-start rare, but
    // guard here regardless.
    unawaited(_realtimeSub?.cancel());
    // PRD-CP-43 — record liveness on every REALTIME frame (the heartbeat
    // echo included). Fetch-transport frames (below) are HTTP, not Pusher
    // liveness, so they deliberately do NOT reset the heartbeat clock.
    _realtimeSub = _transport.events.listen((RawInboundEvent event) {
      _heartbeat?.recordActivity();
      // AM-2711 — the first frame after a reconnect: the channel delivers again.
      _channelDelivers(isConfirmation: event.name == _kConfirmation);
      _onRawEvent(event);
    });
    // PRD-CP-38 — fetch-transport stream funnels through the same
    // [_onRawEvent] handler as realtime, so dedup, storage, decode,
    // and dispatch all happen in the existing path with no per-source
    // branching. When [_fetchTransport] is null the subscription is
    // simply not created and the fetch-recovery path is a no-op.
    if (!_drainSent) _drainInFlight = null;
    unawaited(_fetchSub?.cancel());
    _fetchSub = _fetchTransport?.events.listen((RawInboundEvent event) {
      final Future<void> ingest = _onRawEvent(event);
      _fetchIngestInFlight.add(ingest);
      // Not `.ignore()`: an ingestion error must still surface to the zone,
      // exactly as it did when the stream called [_onRawEvent] directly.
      unawaited(ingest.whenComplete(() => _fetchIngestInFlight.remove(ingest)));
    });
    unawaited(_livenessSub?.cancel());
    // Channel traffic the pipe does not store (presence, feature flags) still
    // proves the subscription is delivering. Protocol pings do not: a socket
    // can answer those after its channel was unsubscribed, and treating that
    // as liveness is how a call sits on the server until this warning's drain.
    _livenessSub = _transport.liveness.listen((_) => _heartbeat?.recordActivity());
    // AM-2711 — listen BEFORE connecting so the first establishment is seen
    // (and recorded as the first, not as a reconnect).
    unawaited(_connectionEventsSub?.cancel());
    _cancelReconnectDrain();
    _cancelOwedFetch();
    _realtimeEstablished = false;
    _realtimeInterrupted = false;
    _startedWithoutConnection = false;
    _connectionEventsSub = _transport.connectionEvents.listen(_onTransportConnectionEvent);
    _dedup.startEvictionTimer();

    _maybeHasWork = true;
    _waitsForTick = false;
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
    _awaitsFirstFetches = _fetchTransport != null;
    if (_fetchTransport == null) {
      catchUp.complete();
    }
    final Future<void> backlog = _drainStoreBacklogAfterCatchUp(catchUp);
    unawaited(backlog);

    final StreamSubscription<RawInboundEvent>? initialFetchSub = _fetchSub;
    // What waits on the server needs no connection to be read.
    final Future<void> early = _drainBesideConnect(initialFetchSub, catchUp, backlog);
    try {
      await _transport.connect();
      if (isOver()) return;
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
        _drainAfterInitialSubscription(initialFetchSub, early: early).then((int brought) async {
          await _awaitFetchIngest();
          _endFirstFetches(initialFetchSub);
          if (!catchUp.isCompleted) {
            catchUp.complete();
          } else if (brought > 0) {
            // The start-time pass went out with the first answer: what this one brought must not wait for a tick.
            await _drainStoreBacklog();
          }
        }),
      );
    } catch (error) {
      _log(LogLevel.error, 'transport.connect() failed: ${error.runtimeType}');
      if (!isOver()) _startedWithoutConnection = true;
      unawaited(
        early.whenComplete(() {
          _endFirstFetches(initialFetchSub);
          if (!catchUp.isCompleted) catchUp.complete();
        }),
      );
    }

    // PRD-CP-43 — arm the liveness probe once listening has begun.
    if (!isOver()) _heartbeat?.start();
  }

  /// Asks for what waits on the server at once, beside the connection, and hands it on. [start]'s hold on the staged [backlog] ends
  /// when the answer is stored; a failed fetch leaves that to [_drainAfterInitialSubscription], which asks again in any case.
  Future<void> _drainBesideConnect(StreamSubscription<RawInboundEvent>? ingest, Completer<void> catchUp, Future<void> backlog) async {
    if (ingest == null) return;
    final FetchDrainResult result = await _fetchAnew(reason: 'start');
    await _awaitFetchIngest();
    if (_stopping || !identical(_fetchSub, ingest)) return;
    // On a slow line the hold runs out before the answer is there, and the staged pass is over: this answer gets one of its own.
    final bool isHeld = identical(_startCatchUp, catchUp);
    if (result.isComplete && !catchUp.isCompleted) catchUp.complete();
    if (result.emitted > 0) await (isHeld ? backlog : _drainStoreBacklog());
  }

  /// Ends [_awaitsFirstFetches] for the start that listens with [ingest], and lets what arrived meanwhile through.
  void _endFirstFetches(StreamSubscription<RawInboundEvent>? ingest) {
    if (!identical(_fetchSub, ingest)) return;
    _awaitsFirstFetches = false;
    _passSoon();
  }

  /// Returns how many events the fetch after the subscription brought.
  Future<int> _drainAfterInitialSubscription(StreamSubscription<RawInboundEvent>? ingest, {required Future<void> early}) async {
    if (ingest == null || _stopping || !identical(_fetchSub, ingest)) return 0;
    // A connected socket precedes its private-channel subscription. Fetching
    // before that confirmation leaves a gap: messages sent after the GET but
    // before subscription stay on the server until the next reconnect.
    bool isDelivering = true;
    try {
      await _transport.waitForConnection(timeout: _reconnectDrainFallback).timeout(_reconnectDrainFallback);
    } catch (error) {
      isDelivering = false;
      // HTTP catch-up still works if realtime cannot subscribe. Bound even a
      // transport that ignores its timeout, without delaying start() itself.
      _log(LogLevel.warn, 'initial subscription not confirmed; attempting HTTP catch-up (${error.runtimeType})');
    }
    // A late confirmation from a retired session must not drain the server
    // into a new session (or into a cancelled fetch listener).
    if (_stopping || !identical(_fetchSub, ingest)) return 0;
    if (!isDelivering) _awaitsChannel = _awaitsConfirmation = true;
    Future<FetchDrainResult>? examined = _lastDrain;
    // What the first answer brought is still on the server until its acks are there: asking now would bring it all once more.
    await early.timeout(_reconnectDrainFallback, onTimeout: () {});
    while (!_stopping && identical(_fetchSub, ingest)) {
      final Future<FetchDrainResult>? latest = _lastDrain;
      if (latest != null && !identical(latest, examined)) {
        examined = latest;
        final FetchDrainResult result = await latest;
        if (result.isComplete && !_stopping && identical(_fetchSub, ingest)) return result.emitted;
      } else if (_drainInFlight != null) {
        await _drainInFlight;
      } else {
        return (await _maybeDrainFetchTransport(reason: 'first-connect')).emitted;
      }
    }
    return 0;
  }

  /// Fails at once while the pipe is stopped. A connection made then would have
  /// no listeners, and the host's next start would find it and do nothing.
  Future<void> waitForConnection({Duration timeout = const Duration(seconds: 10)}) async {
    if (_stopping) throw StateError('The pipe is stopped');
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
    _cancelOwedFetch();
    _clearMomentary();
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
    _cancelRepeat();
    _wasRealtimeConnected = false;
    _realtimeEstablished = false;
    _realtimeInterrupted = false;
    _startedWithoutConnection = false;
    _dedup.stopEvictionTimer();
    _processTimer?.cancel();
    _processTimer = null;
    _soonTimer?.cancel();
    _soonTimer = null;
    _owedAnswersTimer?.cancel();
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
    _cancelOwedFetch();
    _clearMomentary();
  }

  /// Whether [haltForSuspend] is in effect.
  bool get isHaltedForSuspend => _haltedForSuspend;

  /// Awaits the in-flight pass and begun parked work, bounded by [timeout].
  ///
  /// Unlike [shutdown] this neither disposes the fetch transport nor spins:
  /// it exists for the suspension edge, where overrunning the OS window is
  /// itself the failure mode. A timeout is not an error — the row stays
  /// `processing` and [requeueInFlight] re-delivers it.
  ///
  /// Returns `true` when pending work finishes in time, `false` when [timeout] elapsed first.
  Future<bool> drainForSuspend({Duration timeout = const Duration(seconds: 2)}) async {
    _clearMomentary();
    final Completer<void>? pass = _processingDone;
    final List<Future<void>> pending = <Future<void>>[
      if (pass != null) pass.future,
      for (final Completer<void> done in _parkedWorkDone.values) done.future,
    ];
    if (pending.isEmpty) return true;
    try {
      await Future.wait(pending).timeout(timeout);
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
    _cancelOwedFetch();
    _clearMomentary();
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
    _cancelRepeat();
    _wasRealtimeConnected = false;
    _realtimeEstablished = false;
    _realtimeInterrupted = false;
    _startedWithoutConnection = false;
    try {
      await _fetchTransport?.dispose();
    } catch (_) {}
    _dedup.stopEvictionTimer();
    _processTimer?.cancel();
    _processTimer = null;
    _soonTimer?.cancel();
    _soonTimer = null;
    _owedAnswersTimer?.cancel();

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
    _mayFindParked = true;
    _maybeHasWork = true;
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
      // AM-5664 — before its row is pending again, or nothing would say that it was refused.
      if (_refusedNotKept.isNotEmpty && !await _keepAllRefused()) return false;
      final int requeued = await _store.requeueInFlight();
      _isRecovered = true;
      // AM-5355 — pending again. A parked one is still in the host's hand, so its time goes on.
      _handedOverAt.removeWhere((String eventId, Duration? _) => !_parkedAwaitingSweep.contains(eventId));
      if (requeued > 0) {
        _log(LogLevel.info, 'requeued $requeued in-flight inbound event(s) from a previous session');
      }
    } catch (error) {
      _log(LogLevel.error, 'requeueInFlight failed (nothing is processed until it succeeds): ${error.runtimeType}');
    }
    return _isRecovered;
  }

  int _ticksSinceForcedPass = 0;

  /// AM-5355 — something was stored since the last pass began, and that pass starts as soon as it may ([_passSoon]). Unlike
  /// [_maybeHasWork] it is never set for what has to wait for the tick: a retry, or a pass the other process holds up.
  bool _hasArrived = false;

  /// AM-5355 — the pass an arrival started, until it begins.
  Timer? _soonTimer;

  /// AM-5355 — the time between the end of a pass and the next one that arrivals start. The first arrival after a quiet moment
  /// waits for nothing; in a busy group what comes in meanwhile goes together.
  final Duration _arrivalGap;

  /// AM-5355 — a pass could not do its work: the host's decode lease was refused, its time was used up, or the store failed. The next
  /// tick tries again, and until then arrivals start nothing.
  bool _waitsForTick = false;

  /// AM-5355 — events received and not stored yet. They are stored side by side, so a later one can be done first.
  int _storing = 0;

  /// AM-5355 — how long a row stays at least after its event was handed over with nothing to confirm it: the handler's time to save it.
  final Duration _handOverGrace;

  /// AM-5355 — events handed over with nothing to confirm them, and since when their [_handOverGrace] runs, by [_uptime]. Their rows
  /// stay `processing` until then. For what an arrival's pass handed over it runs from the next other pass, so the tick that the same
  /// arrival woke never ends it. Where nothing ticks (one [processQueue] in the background, then the process ends) the row stays, and
  /// the next [start] hands the event over again.
  final Map<String, Duration?> _handedOverAt = <String, Duration?>{};
  bool _isArrivalPass = false;

  void _noteHandedOver(String eventId) => _handedOverAt[eventId] = _isArrivalPass ? null : _uptime.elapsed;

  /// The ones whose time is over; for the others it runs from now on at the latest. One whose time was running already would be taken
  /// out now but for that time, so the next tick looks again.
  List<String> _takeSettled() {
    final Duration now = _uptime.elapsed;
    final List<String> settled = <String>[];
    _handedOverAt.updateAll((String eventId, Duration? since) {
      if (since == null) return now;
      if (now - since >= _handOverGrace) {
        settled.add(eventId);
      } else {
        _maybeHasWork = true;
      }
      return since;
    });
    settled.forEach(_handedOverAt.remove);
    return settled;
  }

  /// Only runs forward, whatever happens to the device's clock.
  final Stopwatch _uptime;
  Duration? _passEndedAt;

  /// AM-3856 — how many sessions a parked envelope is handed over again before
  /// the pipe gives up on it: the requeue cap's number, for the same reason (a
  /// host that never settles it must not see it every launch forever).
  /// AM-5301 — content comes once more after that, its hole shown before.
  static const int kMaxParkedRedeliveries = 5;

  /// AM-3856 — parked envelopes the host was handed in this process, so a pass
  /// does not hand one over twice while the host still holds it.
  /// AM-5301 — a host that gives them back ([parkDecoded]) or settles them
  /// takes them out; starting the pipe again does not.
  final Set<String> _parkedInHand = <String>{};

  /// AM-5301 — whether a parked envelope the host does not have can be there. While content is kept, everything the host has not
  /// saved yet is parked: looking through all of it in every pass would cost more with each one that waits.
  bool _mayFindParked = true;

  /// AM-5301 — when the first pass since the last [start] began, and how long somebody has from then on to listen for what is a week old.
  int? _startedAtMs;
  static const int _listenGraceMs = 30 * 1000;

  /// AM-5301 — those of [_parkedInHand] that were handed over again and have no answer yet, in their order.
  final Set<String> _unansweredParked = <String>{};

  final bool Function(EventType)? _signalParkedInboundWork;
  final Map<String, Object> _parkedWork = <String, Object>{};
  final Map<Object, Completer<void>> _parkedWorkDone = <Object, Completer<void>>{};

  /// AM-5301 — the one whose try this process has counted; see [_countOldestParked].
  String? _countedParked;

  bool get _mustLookForParked => _mayFindParked && _parking != null;

  DecodedInboundParkingStore? get _parking {
    final EventStore store = _store;
    return store is DecodedInboundParkingStore ? store as DecodedInboundParkingStore : null;
  }

  /// AM-5301 — a process counts one try: of the oldest one without an answer, which the host is at. One that it cannot save
  /// yet has its answer, and must not take the count away from one behind it that ends the process each time.
  Future<void> _countOldestParked(DecodedInboundParkingStore parking) async {
    if (_countedParked != null || _unansweredParked.isEmpty) return;
    final String oldest = _unansweredParked.first;
    if (_parkedWork.containsKey(oldest)) return;
    await parking.markParkedRedelivered(_countedParked = oldest);
  }

  /// AM-5301 — answers of the host the store could not take ([DecodedInboundParkingStore.markParkedAnswered]). Without them the tries that
  /// ended in one count as if they had not.
  final Set<String> _owedAnswers = <String>{};
  Timer? _owedAnswersTimer;

  /// Writes the [_owedAnswers] after [pause], which doubles up to a minute as long as the store takes none. A stop ends it, and the next
  /// [start] begins it again.
  void _oweAnswers([Duration pause = const Duration(seconds: 1)]) {
    _owedAnswersTimer?.cancel();
    if (_owedAnswers.isEmpty || _stopping) return;
    _owedAnswersTimer = Timer(pause, () async {
      final bool Function() isOver = _whetherOver();
      for (final String eventId in _owedAnswers.toList()) {
        if (isOver() || _haltedForSuspend) return;
        try {
          await _parking?.markParkedAnswered(eventId);
          _owedAnswers.remove(eventId);
        } catch (_) {
          if (isOver() || _haltedForSuspend) return;
          return _oweAnswers(pause * 2 > const Duration(minutes: 1) ? const Duration(minutes: 1) : pause * 2);
        }
      }
    });
  }

  void _clearParkedWork() {
    for (final Completer<void> done in _parkedWorkDone.values) {
      done.complete();
    }
    _parkedWorkDone.clear();
    _parkedWork.clear();
  }

  /// AM-5301 — the host has [eventIds] no longer: saved, given up or given back.
  void _leftTheHost(Iterable<String> eventIds) {
    _parkedInHand.removeAll(eventIds);
    _unansweredParked.removeAll(eventIds);
    for (final String eventId in eventIds) {
      _parkedWorkDone.remove(_parkedWork.remove(eventId))?.complete();
    }
    _owedAnswers.removeAll(eventIds);
  }

  /// AM-3856 — parked envelopes handed over with no commit to wait for. They
  /// get the grace every such event gets (see [deleteDispatched]): deleted at
  /// the start of the next pass.
  final Set<String> _parkedAwaitingSweep = <String>{};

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
      unawaited(_fetchAnew(reason: 'reconnect'));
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
        // Its return asks.
        _cancelRepeat();
      case InboundTransportConnectionState.connected:
        final bool reconnected = _realtimeInterrupted || _startedWithoutConnection;
        _realtimeEstablished = true;
        _realtimeInterrupted = false;
        _startedWithoutConnection = false;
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
  /// itself) fires it. [_reconnectDrainFallback] bounds the wait for a channel
  /// that never confirms; one that confirms later is drained once more then.
  void _armReconnectDrain() {
    _awaitsChannel = _awaitsConfirmation = true;
    _reconnectDrainTimer?.cancel();
    _reconnectDrainTimer = Timer(_reconnectDrainFallback, () {
      _reconnectDrainTimer = null;
      if (!_stopping) unawaited(_fetchAnew(reason: 'reconnect'));
    });
  }

  /// AM-2711 — the channel delivers: runs the drain that waited for it; a no-op when none did.
  void _channelDelivers({required bool isConfirmation}) {
    if (!_awaitsChannel && !(isConfirmation && _awaitsConfirmation)) return;
    final bool isUnconfirmed = _awaitsConfirmation && !isConfirmation;
    _cancelReconnectDrain();
    _awaitsConfirmation = isUnconfirmed;
    if (!_stopping) unawaited(_fetchAnew(reason: 'reconnect'));
  }

  void _cancelReconnectDrain() {
    _reconnectDrainTimer?.cancel();
    _reconnectDrainTimer = null;
    _awaitsChannel = _awaitsConfirmation = false;
  }

  void _cancelOwedFetch() {
    _owesFetch?.completion.complete(_notAttempted);
    _owesFetch = null;
  }

  /// AM-5699 — [result] was a failure: asks again by itself, unless another fetch comes before that or the pipe stops.
  void _repeatLater(FetchDrainResult result) {
    if (!result.canBeRepeated || _repeats == _kRepeatWaits.length || _stopping) return;
    _repeatTimer = Timer(_kRepeatWaits[_repeats++] * (0.5 + _random.nextDouble()), () {
      _repeatTimer = null;
      // A connection that is gone asks when it is back.
      if (_haltedForSuspend || _realtimeInterrupted || !_transport.isConnected) return;
      unawaited(_maybeDrainFetchTransport(reason: 'again', isRepeat: true));
    });
  }

  void _cancelRepeat() {
    _repeatTimer?.cancel();
    _repeatTimer = null;
    _repeats = 0;
  }

  /// [_maybeDrainFetchTransport] for what may be newer than the answer to a fetch under way: it does not join that one but follows it, once
  /// however often it is asked for meanwhile.
  Future<FetchDrainResult> _fetchAnew({required String reason, Duration timeout = kOwnFetchLimit}) {
    if (_drainInFlight != null && _drainSent && _fetchSub != null && !_stopping) {
      return (_owesFetch ??= (completion: Completer<FetchDrainResult>(), reason: reason)).completion.future;
    }
    return _maybeDrainFetchTransport(reason: reason, timeout: timeout);
  }

  /// PRD-229 B2 — gated periodic tick. Skips the store pass (and its
  /// `deleteDispatched` + `getPendingInbound` queries) while no ingestion has
  /// signalled work, except for the [_forcedPassEveryTicks] safety pass.
  void _onProcessTick() {
    _observeReconnectEdge();
    // AM-2666 — the start-time backlog drain owns the first pass.
    if (_startCatchUp != null) return;
    _ticksSinceForcedPass++;
    final bool isForced = _ticksSinceForcedPass >= _forcedPassEveryTicks;
    // AM-5355 — a pass is under way. The next tick asks again, so none line up behind one that hangs.
    if (_processing) return;
    if (!_maybeHasWork && !isForced) return;
    if (isForced) {
      _ticksSinceForcedPass = 0;
      // AM-5301 — another process may have parked something, or somebody listens to the dispatcher itself since. In a busy
      // connection too, so only this pass starts the count again.
      _mayFindParked = true;
    }
    unawaited(_runGatedPass());
  }

  /// AM-5355 — starts a pass for what has just been stored, instead of leaving it to the next tick: at once, or [_arrivalGap] after
  /// the last pass. The tick stays, for everything this leaves alone.
  void _passSoon() {
    if (!_hasArrived || _soonTimer != null || !_mayPassSoon) return;
    // The end of that pass asks again.
    if (_processing) return;
    final Duration? endedAt = _passEndedAt;
    final Duration wait = endedAt == null ? Duration.zero : _arrivalGap - (_uptime.elapsed - endedAt);
    _soonTimer = Timer(wait.isNegative ? Duration.zero : wait, () {
      _soonTimer = null;
      if (_hasArrived && _mayPassSoon && !_processing) unawaited(_runGatedPass(isArrival: true));
    });
  }

  /// Nothing newer may overtake what is still on its way: [start]'s backlog (AM-2666), what the server kept while the connection was
  /// gone, and what was received before and is not stored yet. The tick bounds each of these waits.
  bool get _mayPassSoon =>
      _processTimer != null &&
      !_stopping &&
      !_haltedForSuspend &&
      !_waitsForTick &&
      _storing == 0 &&
      _startCatchUp == null &&
      !_isCatchingUp;

  /// From [start], or a lost connection, until the fetch after it is done.
  bool get _isCatchingUp =>
      _awaitsFirstFetches ||
      _realtimeInterrupted ||
      _reconnectDrainTimer != null ||
      _drainInFlight != null ||
      (_transport.isConnected && !_wasRealtimeConnected);

  /// Consume the wake signal, drain until idle (or the budget elapses), and
  /// stay hot only while a backlog remains. The flag is consumed BEFORE the
  /// pass and only ever re-set to `true` afterwards, so an ingestion racing
  /// the in-flight pass keeps its signal.
  ///
  /// PRD-240 A2 — previously this ran a single [processQueue] batch per tick,
  /// capping catch-up throughput at [_batchLimit] events per process interval;
  /// it now loops via [_drainUntilIdle] so a backlog drains continuously.
  /// AM-5355 — a pass an arrival started leaves the signal: the next tick still looks after what it handed over.
  Future<void> _runGatedPass({bool isArrival = false}) async {
    if (!isArrival) _maybeHasWork = _waitsForTick = false;
    try {
      await _drainUntilIdle(reason: isArrival ? 'arrival' : 'tick', isArrival: isArrival);
    } catch (error) {
      // The signal was consumed before the pass — restore it so a store
      // error can never strand pending rows until the 30-tick forced pass.
      _maybeHasWork = _waitsForTick = true;
      _log(LogLevel.warn, 'gated process tick failed (will retry next tick): ${error.runtimeType}');
    }
    if (_momentary.isNotEmpty) _maybeHasWork = true;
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
  Future<int> _drainUntilIdle({required String reason, bool isArrival = false}) async {
    final int startedAtMs = (await _clock.now()).millisecondsSinceEpoch;
    int total = 0;
    while (!_stopping) {
      final int processed = await _pass(isArrival: isArrival);
      total += processed;
      if (processed < _batchLimit) break;
      final int elapsedMs = (await _clock.now()).millisecondsSinceEpoch - startedAtMs;
      if (elapsedMs >= _drainBudget.inMilliseconds) {
        _maybeHasWork = _waitsForTick = true;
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
  Future<int> processQueue() => _pass();

  Future<int> _pass({bool isArrival = false}) async {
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
    final bool Function() isOver = _whetherOver();
    _hasArrived = false;
    _isArrivalPass = isArrival;

    try {
      // A halted pass touches nothing, not even the sweep: the point of the
      // halt is that no store or key-store work runs until [start].
      if (_haltedForSuspend) {
        _log(LogLevel.debug, 'inbound pass skipped: halted for suspend (rows stay as they are until start)');
        return 0;
      }

      // Until then the rows a previous session dispatched look like this one's, and the sweep below would delete them unconfirmed.
      if (!_isRecovered && !await _recover()) {
        _maybeHasWork = _waitsForTick = true;
        return 0;
      }

      // AM-5664 — first the refused events the store took no word about. When it still takes none, the next tick tries again.
      if (_refusedNotKept.isNotEmpty && !await _keepAllRefused()) {
        _maybeHasWork = _waitsForTick = true;
        return 0;
      }

      // PRD-224 C2 — sweep dispatched rows. Running the sweep at pass start
      // serializes it against the loop below by the processing lock. A crash
      // before it leaves the row in the store for [requeueInFlight] to
      // re-deliver on next start.
      // AM-5355 — only those whose [_handOverGrace], the grace period for the
      // handler's async app-DB commit, is over. A pass an arrival started
      // never sweeps.
      if (!isArrival) await _sweepSettled();

      // PRD-235 IT-2a — one clock read drives both the retry-eligibility filter
      // below and the (throttled) quarantine TTL sweep.
      final int nowMs = (await _clock.now()).millisecondsSinceEpoch;
      _startedAtMs ??= nowMs;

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

      final bool hasParked = await _hasParkedToHandOver(isSweeping: !isArrival);
      // AM-5355 — something received earlier is just being stored. When it is, this pass starts again; if that takes long, the tick comes.
      if (isArrival && _storing > 0) {
        _maybeHasWork = _hasArrived = true;
        return 0;
      }
      // Rows scheduled for a future retry are held back until their backoff elapses.
      // What came before one of these is among them, or was handed over; else it waits for the next pass.
      final Set<InboundEntry> settled = Set<InboundEntry>.identity()..addAll(_storing == 0 ? _momentary : const <InboundEntry>{});
      final List<InboundEntry> pending = await _store.getPendingInbound(limit: _batchLimit, nowMs: nowMs);

      // Again here: the sweeps above await, and a halt that lands meanwhile
      // must still stop this pass before it claims anything.
      if (_haltedForSuspend) {
        return 0;
      }

      // AM-4509 (PRD-329 D7) — take the host's decode lease before claiming anything, so a pass the other process is
      // blocking leaves its rows exactly as they were. Only when there is work: this runs every tick.
      // AM-5301 — for parked ones too: the other process may be saving a server copy of one right now.
      // AM-5518 — not for what is in memory only: the other process never has it.
      if (pending.isEmpty && !hasParked) return await _handOverMomentaryAlone(settled, isOver);
      if (_acquireDecodeLease != null) {
        releaseDecodeLease = await _takeDecodeLease();
        if (releaseDecodeLease == null) {
          _maybeHasWork = _waitsForTick = true;
          // The other process may be parking what is pending here.
          _mayFindParked = true;
          _log(LogLevel.info, 'inbound pass skipped: the host holds the decode lease (${pending.length} row(s) stay pending)');
          return 0;
        }
        if (_haltedForSuspend) {
          return 0;
        }
      }

      // AM-3856 — envelopes parked by an earlier session were received before
      // anything pending now, so they go first: while some are left, nothing
      // newer comes in between. AM-5356 — looked for as it is now, not as before the wait for the lease.
      final int handedOver = _mustLookForParked ? await _handOverParkedAgain(nowMs, isOver) : 0;
      final List<InboundEntry> stored = _mustLookForParked ? const <InboundEntry>[] : pending.take(_batchLimit - handedOver).toList();

      // AM-4509 — taken by the host's push handler (a pull staged one, then the handler decrypted, stored and acknowledged it). Asked
      // before a claim, which counts as a start of the event, and under the lease: the handler takes none while this pass runs.
      final Set<String>? taken = await _takenByHost(<String>[for (final InboundEntry entry in stored) entry.eventId], isOver);
      if (taken == null) {
        _maybeHasWork = _waitsForTick = true;
        return 0;
      }
      if (_mustLookForParked) {
        // Some are left, or somebody began to listen or gave one back since, also during the question.
        _maybeHasWork = true;
        return handedOver;
      }

      // PRD-240 A4 — dispatched rows are advanced processing → processed in
      // one batched UPDATE after the loop instead of one UPDATE per event.
      // A crash mid-pass leaves the dispatched rows `processing`, which
      // [requeueInFlight] re-delivers (handlers are idempotent by
      // event/message id).
      final bool hasMore = pending.length >= _batchLimit || stored.length < pending.length;
      final Set<InboundEntry> momentary = _momentaryBeside(stored, settled, hasMore: hasMore);
      final List<InboundEntry> entries = _inOrder(stored, momentary);
      int reached = entries.length;

      for (final entry in entries) {
        if (momentary.contains(entry)) {
          if (_haltedForSuspend || isOver()) break;
          if (_momentary.remove(entry)) await _handOverMomentary(entry);
          continue;
        }

        // The last wait before the event is opened, and before its claim, which counts as a start of it.
        if (_beforeDecode != null && await _tookMeanwhile(_beforeDecode, entry.eventId)) taken.add(entry.eventId);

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
        if (isOver()) {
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
          _maybeHasWork = _waitsForTick = true;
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
        if (isOver()) {
          _log(LogLevel.info, 'inbound pass abandoned after a claim: shutdown wait resolved (eventId=${entry.eventId} stays `processing`)');
          break;
        }
        if (_haltedForSuspend) {
          _log(LogLevel.info, 'inbound pass halted after a claim for suspend: eventId=${entry.eventId} back to pending');
          try {
            await _store.markRetryable(
              entry.eventId,
              attempts: entry.attempts,
              nextAttemptAt: nowMs,
              lastError: entry.lastError == _refusedTooLarge ? _refusedTooLarge : 'halted-for-suspend',
            );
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
          if (taken.contains(entry.eventId)) {
            await _retireHandledElsewhere(isOver, eventId: entry.eventId, eventName: entry.eventName, senderAddr: entry.senderAddr);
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
          if (isOver()) break;

          // AM-5664 — refused before, and only the host has not written it down. Never decoded again: that may fail in another way by now.
          if (entry.lastError == _refusedTooLarge) {
            if (await _refuseForGood(entry, isOver)) continue;
            reached = entries.indexOf(entry);
            _maybeHasWork = _waitsForTick = true;
            break;
          }

          // AM-2066 — read the retain gate ONCE per event and carry the
          // answer, instead of letting the pipe and the subscriber each
          // re-derive it from a live flag that can flip between them.
          final bool awaitsDurableCommit = _awaitInboundCommit(eventType);
          final (payload: Map<String, dynamic> decoded, :ParkedInboundEntry? kept) = await _decode(
            entry,
            eventType,
            awaitsDurableCommit: awaitsDurableCommit,
            isOver: isOver,
          );
          if (isOver()) {
            _log(LogLevel.info, 'inbound pass abandoned after a decode: eventId=${entry.eventId} isKept=${kept != null}');
            break;
          }

          if (kept != null && await _isStillParked(entry.eventId) != true) break;
          if (isOver()) break;

          // Decode succeeded → it is now safe to ACK. A decode failure throws
          // before reaching here, so no ACK is sent and the server redelivers.
          if (needsAck && ackAfterDecode) {
            unawaited(sendAck(entry.eventId, entry.senderAddr));
          }

          if (kept != null) {
            _handOverParked(kept, eventType, isRetry: false);
            continue;
          }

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
          if (isOver()) {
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
          final int deliveredTo = _dispatch(envelope);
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
            _noteHandedOver(entry.eventId);
          }
        } on _PassAbandoned {
          // The shutdown did not wait, or the store was cleared, perhaps by another process. What is still there comes with the next pass.
          _maybeHasWork = true;
          _log(LogLevel.info, 'inbound decode abandoned, its key not used: eventId=${entry.eventId}');
          break;
        } on DecodeRejectedException catch (rejection) {
          _log(
            LogLevel.warn,
            'rejected inbound event (quarantined): eventId=${entry.eventId} eventName=${entry.eventName} '
            'error=${rejection.runtimeType}',
          );
          if (rejection.reason == DecodeRejectionReason.tooLarge) {
            if (isOver()) break;
            if (await _refuseForGood(entry, isOver)) continue;
            // A store that cannot write now: stop here, as for one that cannot claim.
            reached = entries.indexOf(entry);
            _maybeHasWork = _waitsForTick = true;
            break;
          }
          // PRD-235 IT-2a — a genuine protocol rejection will never decode; keep
          // it quarantined (TTL-swept) for forensics instead of hard-deleting.
          await _store.markQuarantined(entry.eventId, lastError: 'decode-rejected: ${rejection.reason}');
        } on CodecDecryptFailure catch (failure) {
          if (isOver()) break;
          await _handleDecryptFailure(entry, failure, isOver);
        } catch (error) {
          _log(
            LogLevel.error,
            'failed to process inbound event: eventId=${entry.eventId} eventName=${entry.eventName} error=${error.runtimeType}',
          );
          // PRD-235 IT-2a — an unexpected (non-decrypt) error: retry a bounded
          // number of times, then quarantine. Never hard-delete a live message.
          if (isOver()) break;
          if (entry.lastError == _refusedTooLarge) {
            // AM-5664 — a store that failed on the way changes nothing about it.
            if (await _keepRefused(entry, isOver, attempts: entry.attempts)) continue;
            reached = entries.indexOf(entry);
            _maybeHasWork = _waitsForTick = true;
            break;
          }
          await _retryOrQuarantine(entry, isOver, reason: 'error: $error');
        }
      }

      return handedOver + reached;
    } finally {
      _releaseDecodeLease(releaseDecodeLease);
      _processing = false;
      _passEndedAt = _uptime.elapsed;
      done.complete();
      _passSoon();
    }
  }

  /// PRD-240 A4 — one batched UPDATE advances the rows whose time is over to `processed`, and one DELETE takes them out.
  Future<void> _sweepSettled() async {
    final List<String> settled = _takeSettled();
    for (int from = 0; from < settled.length; from += _batchLimit) {
      final List<String> batch = settled.skip(from).take(_batchLimit).toList();
      try {
        await _store.markDispatchedMany(batch);
      } catch (error) {
        // Fall back to per-row updates so a transient batch failure cannot
        // strand them in `processing` for the rest of the session (such rows
        // are invisible to getPendingInbound until the next start()'s
        // requeueInFlight).
        _log(LogLevel.warn, 'batched markDispatched failed (falling back to per-row): ${error.runtimeType}');
        for (final String eventId in batch) {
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
    try {
      await _store.deleteDispatched();
    } catch (error) {
      _log(LogLevel.error, 'deleteDispatched sweep failed (continuing): ${error.runtimeType}');
    }
  }

  /// AM-5301 — decodes [entry]. Durable content the host lets be kept is parked
  /// while the key it used is not settled yet, so an end of the process at any
  /// moment leaves either the row, which decodes again, or the parked payload,
  /// which is handed over without a decode. Parking takes the row out, so there
  /// is never both.
  ///
  /// Keeping is never a condition: when it cannot be written, the event is
  /// decoded and handed over as without it.
  Future<({Map<String, dynamic> payload, ParkedInboundEntry? kept})> _decode(
    InboundEntry entry,
    EventType eventType, {
    required bool awaitsDurableCommit,
    required bool Function() isOver,
  }) async {
    final EventCodec codec = _codecs.resolve(eventType);
    final DecodedInboundParkingStore? parking = _parking;
    if (!awaitsDurableCommit || _mayKeepDecoded == null || codec is! StoringEventCodec || parking == null) {
      final Map<String, dynamic> payload = await codec.decode(
        entry.rawData,
        senderId: entry.senderAddr,
        type: eventType,
        encryptionType: entry.encryptionType,
      );
      return (payload: payload, kept: null);
    }
    // The codec calls back inside the key store's transaction. The host is asked outside of it: whatever it starts there and lets
    // run on would carry that transaction along.
    final Zone host = Zone.current;
    bool isAbandoned = false;
    ParkedInboundEntry? kept;
    try {
      final Map<String, dynamic> payload = await codec.decodeStoring(
        entry.rawData,
        senderId: entry.senderAddr,
        type: eventType,
        encryptionType: entry.encryptionType,
        store: (Map<String, dynamic> payload) async {
          kept = await _keep(parking, entry, eventType, payload, host: host, isOver: isOver);
          if (kept == null && (isOver() || await _store.getInboundById(entry.eventId) == null)) {
            // The host may have closed the store, or somebody emptied it, and nobody takes the event any more: leave the key unused.
            isAbandoned = true;
            throw const _PassAbandoned();
          }
        },
      );
      return (payload: payload, kept: kept);
    } catch (error) {
      if (isAbandoned) throw const _PassAbandoned();
      final ParkedInboundEntry? parked = kept;
      if (parked == null) rethrow;
      // Kept, and then its key could not be settled. The content is there and its row is gone: hand it over. The key left
      // behind decodes nothing any more, because the event's id is recorded.
      _log(LogLevel.warn, 'inbound event kept, its key not settled: eventId=${entry.eventId} error=${error.runtimeType}');
      return (payload: parked.payload, kept: parked);
    }
  }

  /// AM-5301 — how long the host may think about [_mayKeepDecoded]. Every other use of the key store waits for it.
  static const Duration kMayKeepWait = Duration(milliseconds: 500);

  /// AM-5301 — parks [payload] if the host, asked in its own zone, allows it. Returns what is in the store now, or `null`. Never throws.
  Future<ParkedInboundEntry?> _keep(
    DecodedInboundParkingStore parking,
    InboundEntry entry,
    EventType eventType,
    Map<String, dynamic> payload, {
    required Zone host,
    required bool Function() isOver,
  }) async {
    // What was decoded for a store that is gone is told to nobody.
    if (isOver()) return null;
    try {
      final FutureOr<bool> answer = host.run(() => _mayKeepDecoded!(eventType, payload, entry.senderAddr));
      final bool mayKeep = answer is Future<bool>
          ? await answer.timeout(
              kMayKeepWait,
              onTimeout: () {
                _log(LogLevel.warn, 'inbound event not kept: the host took too long to answer (eventId=${entry.eventId})');
                return false;
              },
            )
          : answer;
      if (!mayKeep || isOver()) return null;
      final ParkedInboundEntry parked = ParkedInboundEntry(
        eventId: entry.eventId,
        eventName: entry.eventName,
        senderAddr: entry.senderAddr,
        timestamp: entry.timestamp,
        payload: payload,
        awaitsDurableCommit: true,
        origin: ParkedInboundOrigin.row,
      );
      // Before the write, whose outcome can be unclear: the host is about to be handed this one.
      _parkedInHand.add(entry.eventId);
      if (await parking.parkDecodedInbound(<ParkedInboundEntry>[parked]) == 1) return parked;
      _parkedInHand.remove(entry.eventId);
    } catch (error) {
      _log(LogLevel.warn, 'inbound event not kept (handed over as it is): eventId=${entry.eventId} error=${error.runtimeType}');
    }
    return null;
  }

  /// AM-5301 — whether a parked envelope is still there: another process may have cleared the store. `null` when that cannot be read
  /// now: a later pass hands it over from there.
  Future<bool?> _isStillParked(String eventId, {bool Function()? isOver, int? expectedRedeliveries}) async {
    try {
      final ParkedInboundEntry? parked = await _parking!.getParkedInboundById(eventId);
      if (parked != null) {
        if (!parked.isReadable) throw const FormatException('unreadable');
        return expectedRedeliveries == null || parked.redeliveries == expectedRedeliveries;
      }
      _log(LogLevel.info, 'kept inbound event is gone: eventId=$eventId');
      return false;
    } catch (error) {
      if (isOver?.call() == true) return null;
      _parkedInHand.remove(eventId);
      _mayFindParked = true;
      _maybeHasWork = _waitsForTick = true;
      _log(LogLevel.warn, 'kept inbound event cannot be looked up, left for later: eventId=$eventId error=${error.runtimeType}');
      return null;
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
  Future<int> parkDecoded(List<Envelope> given) async {
    final List<Envelope> envelopes = <Envelope>[
      for (final Envelope envelope in given)
        if (!envelope.type.momentary && (_handedOutIn[envelope] ?? _generation) == _generation) envelope,
    ];
    if (envelopes.isEmpty) return 0;
    final Set<String> ids = envelopes.map((Envelope envelope) => envelope.id).toSet();
    _parkedAwaitingSweep.removeAll(ids);
    final DecodedInboundParkingStore? parking = _parking;
    if (parking == null) {
      _log(LogLevel.error, 'parkDecoded: the store cannot park; ${envelopes.length} decoded envelope(s) not parked');
      return 0;
    }
    try {
      final int parked = await parking.parkDecodedInbound(
        envelopes
            .map(
              (Envelope envelope) => ParkedInboundEntry(
                eventId: envelope.id,
                eventName: envelope.type.wireValue,
                senderAddr: envelope.sender,
                timestamp: envelope.timestamp,
                payload: envelope.payload,
                awaitsDurableCommit: envelope.awaitsDurableCommit,
                origin: envelope.isKept ? ParkedInboundOrigin.parked : ParkedInboundOrigin.host,
              ),
            )
            .toList(growable: false),
      );
      _log(LogLevel.info, 'parked $parked of ${envelopes.length} decoded inbound envelope(s) for redelivery without decode');
      return parked;
    } catch (error) {
      _log(LogLevel.error, 'parkDecoded failed: ${envelopes.length} decoded envelope(s) not parked: ${error.runtimeType}');
      return 0;
    } finally {
      // Only now: a pass during the write must not hand them over as well.
      _leftTheHost(ids);
      if (ids.contains(_countedParked)) _countedParked = null;
      _mayFindParked = true;
    }
  }

  int _dispatch(Envelope envelope) {
    _handedOutIn[envelope] = _generation;
    return _dispatcher.dispatch(envelope);
  }

  /// AM-5301 — the one way of a parked envelope to the host, for one that was just parked and for one that comes again. Returns whether
  /// anybody took it; else it waits for the next one to listen.
  bool _handOverParked(ParkedInboundEntry entry, EventType type, {required bool isRetry, Future<void> Function()? beginWork}) {
    final int deliveredTo = _dispatch(
      Envelope(
        id: entry.eventId,
        type: type,
        payload: entry.payload,
        sender: entry.senderAddr,
        timestamp: entry.timestamp,
        awaitsDurableCommit: entry.awaitsDurableCommit,
        isKept: entry.awaitsDurableCommit,
        isRetry: isRetry,
        onBeginParkedWork: beginWork,
      ),
    );
    if (deliveredTo == 0) {
      _parkedInHand.remove(entry.eventId);
      _log(LogLevel.debug, 'parked inbound event has no subscriber yet, kept: eventId=${entry.eventId}');
      return false;
    }
    _parkedInHand.add(entry.eventId);
    if (!entry.awaitsDurableCommit) {
      _parkedAwaitingSweep.add(entry.eventId);
      _noteHandedOver(entry.eventId);
    }
    _log(
      LogLevel.info,
      'inbound, parked until the host has it: eventId=${entry.eventId} eventName=${entry.eventName} isRetry=$isRetry '
      'counted=${entry.redeliveries}',
    );
    return true;
  }

  /// Takes out what nothing confirms, handed over a pass ago. Returns whether a parked envelope the host does not have can be there.
  Future<bool> _hasParkedToHandOver({required bool isSweeping}) async {
    final DecodedInboundParkingStore? parking = _parking;
    if (parking == null) return false;
    try {
      for (final String eventId in isSweeping ? _parkedAwaitingSweep.toList() : const <String>[]) {
        // Given back meanwhile.
        if (!_parkedAwaitingSweep.contains(eventId)) continue;
        // AM-5355 — the time every such event gets.
        if (_handedOverAt.containsKey(eventId)) continue;
        await parking.deleteParked(eventId);
        _parkedAwaitingSweep.remove(eventId);
      }
      return _mayFindParked && (_mayFindParked = (await parking.getParkedInbound(limit: 1)).isNotEmpty);
    } catch (error) {
      _log(LogLevel.error, 'parked envelopes cannot be read: ${error.runtimeType}');
      return true;
    }
  }

  /// AM-3856 — hands parked envelopes over again from their stored payloads.
  /// The codec is never involved: their ciphertext was consumed when they were
  /// first decoded. An envelope with no subscriber yet stays parked for a later
  /// pass; one handed over is settled by the host's commit confirmation (or by
  /// the next pass's sweep when nothing waits on it).
  ///
  /// AM-5301 — without a begin signal, only the oldest one is counted, once per process. The host takes
  /// them in order, so when the process ended it was the oldest it was at; the
  /// others only waited behind it. So a few ends in a row give up on that one at
  /// most, never on those that waited.
  ///
  /// Returns how many it handed over, a batch at most, or 0 when it has to wait.
  /// Newer events may follow only when [_mayFindParked] is false then: else some
  /// are left, or somebody began to listen or gave one back meanwhile.
  Future<int> _handOverParkedAgain(int nowMs, bool Function() isOver) async {
    final DecodedInboundParkingStore parking = _parking!;
    _mayFindParked = false;
    // Pages through every parked entry, so ones already handed over and not
    // yet settled never hide the ones behind them.
    int handedOver = 0;
    int afterParkSeq = 0;
    try {
      while (handedOver < _batchLimit) {
        // As of before the read: what the host settles during it is in the page and no longer in its hand.
        final Set<String> inHand = Set<String>.of(_parkedInHand);
        final List<ParkedInboundEntry> page = await parking.getParkedInbound(limit: _batchLimit, afterParkSeq: afterParkSeq);
        if (page.isEmpty) {
          // Only now: the pages before one that cannot be read can be read each time.
          _failedReads.remove('');
          return handedOver;
        }
        afterParkSeq = page.last.parkSeq;
        final List<ParkedInboundEntry> waiting = page.where((ParkedInboundEntry entry) => !inHand.contains(entry.eventId)).toList();
        // The host's push handler can have taken a server copy of one since.
        final Set<String>? taken = await _takenByHost(<String>[for (final ParkedInboundEntry entry in waiting) entry.eventId], isOver);
        if (taken == null) {
          // Nothing after them goes before them.
          _mayFindParked = true;
          _maybeHasWork = _waitsForTick = true;
          return 0;
        }
        for (final ParkedInboundEntry entry in waiting) {
          // AM-5356 — also when somebody began to listen or gave one back since: what is in front of this one goes first.
          if (isOver() || _haltedForSuspend || _mayFindParked || handedOver == _batchLimit) {
            _mayFindParked = true;
            _maybeHasWork = true;
            return handedOver;
          }
          try {
            final bool? isHandedOver = await _handOverAgain(parking, entry, nowMs, isOver, isTaken: taken.contains(entry.eventId));
            if (isHandedOver == null) {
              // Nothing after it goes before it.
              _mayFindParked = true;
              _maybeHasWork = _waitsForTick = true;
              return 0;
            }
            if (isHandedOver) handedOver++;
          } catch (error) {
            _log(LogLevel.error, 'parked inbound event left for later: eventId=${entry.eventId} error=${error.runtimeType}');
            // Only a write failed, or the host has it.
            if (_parkedInHand.contains(entry.eventId)) continue;
            if (!await _isReadTooOften(parking, entry, isOver)) {
              // Nothing after it goes before it.
              _mayFindParked = true;
              _maybeHasWork = _waitsForTick = true;
              return 0;
            }
          }
        }
      }
      // More can be left. They come with the next pass.
      _mayFindParked = true;
      return handedOver;
    } catch (error) {
      final bool isTooOften = _countFailedRead('') >= _maxFailedReads;
      _log(LogLevel.error, 'parked envelopes cannot be read (what is newer ${isTooOften ? 'goes on' : 'waits'}): ${error.runtimeType}');
      // Then it is tried with the pass every now and then only.
      if (isTooOften) return handedOver;
      _mayFindParked = true;
      _maybeHasWork = _waitsForTick = true;
      return 0;
    }
  }

  /// AM-5301 — how often in a row a parked envelope, or a page of them (''), could not be read in this process.
  final Map<String, int> _failedReads = <String, int>{};
  static const int _maxFailedReads = 3;

  int _countFailedRead(String eventId) => _failedReads[eventId] = (_failedReads[eventId] ?? 0) + 1;

  /// Whether [entry] is not to hold up the others any longer in this process. That counts as a try, so after some starts it is given up
  /// with its hole.
  Future<bool> _isReadTooOften(DecodedInboundParkingStore parking, ParkedInboundEntry entry, bool Function() isOver) async {
    if (_countFailedRead(entry.eventId) < _maxFailedReads) return false;
    _parkedInHand.add(entry.eventId);
    try {
      if (entry.redeliveries < kMaxParkedRedeliveries) {
        await parking.markParkedRedelivered(entry.eventId);
      } else if (entry.awaitsDurableCommit) {
        await _giveUpParked(parking, entry, 'cannot be read', isOver, atLimit: true);
      } else {
        await _deleteParkedAtCount(parking, entry);
      }
    } catch (error) {
      _log(LogLevel.error, 'unreadable parked event not settled: eventId=${entry.eventId} error=${error.runtimeType}');
    }
    return true;
  }

  /// Hands [entry] over again, unless its time has come. Returns whether the host was handed it, `null` when a later pass is to do it.
  Future<bool?> _handOverAgain(
    DecodedInboundParkingStore parking,
    ParkedInboundEntry entry,
    int nowMs,
    bool Function() isOver, {
    required bool isTaken,
  }) async {
    if (!entry.isReadable) throw const FormatException('unreadable');
    // Gone meanwhile: with its chat, for example.
    final bool isGone = await parking.getParkedInboundById(entry.eventId) == null;
    if (isOver() || _haltedForSuspend) return null;
    if (isGone) return false;
    _failedReads.remove(entry.eventId);
    if (isTaken) {
      await _retireHandledElsewhere(isOver, eventId: entry.eventId, eventName: entry.eventName, senderAddr: entry.senderAddr);
      await parking.deleteParked(entry.eventId);
      return false;
    }
    final EventType? type = _registry.fromWireValue(entry.eventName);
    // The host's answers can be missing: a full disk takes none. So content comes once more, as soon as its hole can be written down.
    final bool isLastTry = entry.awaitsDurableCommit && entry.redeliveries == kMaxParkedRedeliveries;
    final bool isAtLimit = !isLastTry && entry.redeliveries >= kMaxParkedRedeliveries;
    bool signalsWork = false;
    Type? selectorError;
    if (!isAtLimit && entry.awaitsDurableCommit && type != null) {
      try {
        signalsWork = _signalParkedInboundWork?.call(type) ?? false;
      } catch (error) {
        selectorError = error.runtimeType;
      }
    }
    final String? ackTo = type?.ack == EventAck.needsAck ? entry.senderAddr : null;
    final Object? work = signalsWork ? Object() : null;
    bool isInactive() => isOver() || !identical(_parkedWork[entry.eventId], work);
    Future<void>? began;
    Never requestNewDelivery() {
      if (!isInactive()) {
        _leftTheHost(<String>[entry.eventId]);
        _mayFindParked = _maybeHasWork = _waitsForTick = true;
      }
      throw StateError('The parked inbound delivery needs to be read again.');
    }

    Future<void> countTry() async {
      Future<bool?> readTry() => _isStillParked(entry.eventId, isOver: isInactive, expectedRedeliveries: entry.redeliveries);
      bool? stillParked = await readTry();
      if (isLastTry && stillParked == true && !isInactive()) {
        if (!await _showParkedHole(parking, entry, 'never settled', isInactive) || isInactive()) {
          throw StateError('Could not prepare the parked inbound try.');
        }
        stillParked = await readTry();
      }
      if (isInactive()) throw StateError('The parked inbound delivery is no longer active.');
      if (stillParked != true) requestNewDelivery();
      bool counted = true;
      if (_haltedForSuspend) throw StateError('The inbound pipe is halted for suspend.');
      try {
        if (parking is ConditionalParkedRedeliveryStore) {
          counted = await parking.countParkedRedelivery(entry.eventId, expectedRedeliveries: entry.redeliveries);
        } else {
          await parking.markParkedRedelivered(entry.eventId);
        }
      } catch (error) {
        if (isLastTry) rethrow;
        _log(LogLevel.warn, 'parked inbound try could not be recorded: ${error.runtimeType}');
      }
      if (isInactive()) throw StateError('The parked inbound delivery is no longer active.');
      if (!counted) requestNewDelivery();
      if (isLastTry && ackTo != null) unawaited(sendAck(entry.eventId, ackTo));
    }

    Future<void> beginWork() async {
      if (isInactive()) throw StateError('The parked inbound delivery is no longer active.');
      if (began case final Future<void> current) return current;
      _parkedWorkDone[work!] = Completer<void>();
      return began = countTry().onError((Object error, StackTrace stack) {
        began = null;
        _parkedWorkDone.remove(work)?.complete();
        Error.throwWithStackTrace(error, stack);
      });
    }

    if (isLastTry && type != null && !signalsWork) {
      // Once in a process, also when it fails: the host would write the hole down again and again.
      _parkedInHand.add(entry.eventId);
      if (!await _showParkedHole(parking, entry, 'never settled', isOver) || isOver()) return false;
      _parkedInHand.remove(entry.eventId);
      // The host may have taken its time, and another process may have cleared the store meanwhile.
      final bool? isThere = await _isStillParked(entry.eventId);
      if (isOver() || _haltedForSuspend) return null;
      if (isThere != true) return isThere;
    }
    if (isAtLimit || type == null || !_handOverParked(entry, type, isRetry: true, beginWork: signalsWork ? beginWork : null)) {
      // One that ends the process each time, or that is a week old and nobody listens for. The app may have been closed all that time, so
      // not before there was a chance to listen.
      if (isAtLimit || (nowMs - (_startedAtMs ?? nowMs) >= _listenGraceMs && nowMs - entry.parkedAt > _quarantineTtlMs)) {
        _log(LogLevel.error, 'parked inbound event never settled, given up: eventId=${entry.eventId} eventName=${entry.eventName}');
        // Once in a process, also when it fails: the host would write the hole down again and again.
        _parkedInHand.add(entry.eventId);
        // The host shows the hole of content given up, as for one it failed to commit.
        if (entry.awaitsDurableCommit) {
          await _giveUpParked(parking, entry, 'never settled', isOver, atLimit: isAtLimit);
        } else if (isAtLimit) {
          await _deleteParkedAtCount(parking, entry);
        } else {
          await parking.deleteParked(entry.eventId);
        }
      }
      return false;
    }
    if (selectorError != null) _log(LogLevel.warn, 'parked inbound work selector failed: $selectorError');
    _unansweredParked.add(entry.eventId);
    if (work != null) _parkedWork[entry.eventId] = work;
    // AM-5301 — the process may have ended before the ACK of its decode went out, and a copy the server sends again is
    // dropped by its id without one. The server takes a second ACK as the first.
    if (ackTo != null && (!signalsWork || !isLastTry)) {
      unawaited(sendAck(entry.eventId, ackTo));
    }
    if (!signalsWork) await _countOldestParked(parking);
    return true;
  }

  /// PRD-235 IT-2a — route a classified decrypt failure. A retryable class is
  /// retried with backoff (then quarantined on exhaustion); everything else is
  /// quarantined (kept, never hard-deleted) for content re-request (IT-8).
  Future<void> _handleDecryptFailure(InboundEntry entry, CodecDecryptFailure failure, bool Function() isOver) async {
    switch (failure.retryClass) {
      case InboundRetryClass.deferred:
        await _deferOrGiveUp(entry, failure, isOver);
      case InboundRetryClass.retryable:
        await _retryOrQuarantine(entry, isOver, reason: 'decrypt-retryable: ${failure.reason}', groupId: failure.groupId);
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
        if (hole != null && !await _persistBeforeQuarantine(hole, isOver)) {
          await _retryOrQuarantine(
            entry,
            isOver,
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

  static const String _tooLarge = 'decode-rejected: too large';

  /// What a row says from the moment it is refused until the host has written it down.
  static const String _refusedTooLarge = 'refused: $_tooLarge';

  /// AM-5664 — refused events the store took no word about, with the tries so far. Their rows are still `processing`, which no pass reads,
  /// so without this they would wait for the next [start], and one without its mark would be decoded again then.
  final Map<String, (InboundEntry, int)> _refusedNotKept = <String, (InboundEntry, int)>{};

  /// AM-5664 — [entry] was read and is over the size limit: the host is told once that it is lost for good, it is set aside, and the server
  /// need not send it again. That it is final is written on its row before the host is asked, so no later decode decides about it. While the
  /// host cannot write it down, the row stays; after [_maxInboundAttempts] tries and [_quarantineTtlMs] it is set aside all the same.
  /// False when the store takes no word about it now ([_refusedNotKept]).
  Future<bool> _refuseForGood(InboundEntry entry, bool Function() isOver) async {
    final bool isMarked = entry.lastError == _refusedTooLarge;
    // The tries before were of another kind.
    int attempts = isMarked ? entry.attempts : 0;
    final QuarantinedInboundEvent hole = QuarantinedInboundEvent(
      eventId: entry.eventId,
      senderAddr: entry.senderAddr,
      eventName: entry.eventName,
      reason: _tooLarge,
      timestamp: entry.timestamp,
      cleartextChatId: entry.cleartextChatId,
      isFinal: true,
    );
    try {
      if (!isMarked) {
        final int nowMs = (await _clock.now()).millisecondsSinceEpoch;
        await _store.markRetryable(entry.eventId, attempts: attempts, nextAttemptAt: nowMs, lastError: _refusedTooLarge);
        if (isOver() || !await _store.markProcessing(entry.eventId)) return true;
      }
      // Only this counts as a try: a store that fails before it uses up none.
      attempts++;
      final bool isWrittenDown = await _persistBeforeQuarantine(hole, isOver);
      if (isOver()) return true;
      if (!isWrittenDown) {
        final int age = (await _clock.now()).millisecondsSinceEpoch - entry.timestamp;
        if (isOver()) return true;
        if (attempts < _maxInboundAttempts || age <= _quarantineTtlMs) {
          return await _keepRefused(entry, isOver, attempts: attempts);
        }
      }
      await _store.markQuarantined(entry.eventId, lastError: _tooLarge);
    } catch (error) {
      _log(LogLevel.warn, 'a refused event cannot be written down: eventId=${entry.eventId} error=${error.runtimeType}');
      return await _keepRefused(entry, isOver, attempts: attempts);
    }
    // The store was cleared meanwhile, or the host clears it now: nobody is told or answered for the account before.
    if (isOver()) return true;
    _onQuarantined?.call(hole);
    if (!isOver()) _ackTerminalHole(entry);
    return true;
  }

  /// AM-5664 — puts [entry], which was refused, back for a later try. When the store doesn't take that either, it is remembered in
  /// [_refusedNotKept], and the next pass begins with it.
  Future<bool> _keepRefused(InboundEntry entry, bool Function() isOver, {required int attempts}) async {
    try {
      await _reschedule(entry, attempts: math.min(attempts, _maxInboundAttempts - 1), reason: _refusedTooLarge);
      return true;
    } catch (error) {
      if (!isOver()) _refusedNotKept[entry.eventId] = (entry, attempts);
      _log(
        LogLevel.warn,
        'a refused event stays `processing` until the store can write: eventId=${entry.eventId} error=${error.runtimeType}',
      );
      return false;
    }
  }

  /// False as soon as the store doesn't take one of them.
  Future<bool> _keepAllRefused() async {
    for (final (InboundEntry entry, int attempts) in _refusedNotKept.values.toList()) {
      // The store was cleared meanwhile: it belongs to nobody any more.
      bool isForgotten() => !_refusedNotKept.containsKey(entry.eventId);
      if (isForgotten()) continue;
      if (!await _keepRefused(entry, isForgotten, attempts: attempts)) return false;
      _refusedNotKept.remove(entry.eventId);
    }
    return true;
  }

  /// AM-2611 — runs [_beforeQuarantine] for [hole]; false when it threw, in
  /// which case the caller must NOT retire the row.
  /// AM-5301 — or when what [hole] belongs to [isOver], asked before the host and after it: nobody is told then.
  Future<bool> _persistBeforeQuarantine(QuarantinedInboundEvent hole, bool Function() isOver) async {
    if (isOver()) return false;
    final Future<void> Function(QuarantinedInboundEvent)? persist = _beforeQuarantine;
    if (persist == null) {
      return true;
    }
    try {
      await persist(hole);
      return !isOver();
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
  Future<void> _deferOrGiveUp(InboundEntry entry, CodecDecryptFailure failure, bool Function() isOver) async {
    final int nowMs = (await _clock.now()).millisecondsSinceEpoch;
    final String reason = 'decrypt-deferred: ${failure.reason}';
    if (nowMs - entry.timestamp > _quarantineTtlMs) {
      await _retryOrQuarantine(entry, isOver, reason: reason, groupId: failure.groupId, priorAttempts: _maxInboundAttempts - 1);
      return;
    }
    await _reschedule(entry, attempts: math.min(entry.attempts + 1, _maxInboundAttempts - 1), reason: reason);
  }

  Future<void> _retryOrQuarantine(
    InboundEntry entry,
    bool Function() isOver, {
    required String reason,
    String? groupId,
    int? priorAttempts,
  }) async {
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
      if (!await _persistBeforeQuarantine(hole, isOver)) {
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
    final bool? isStored;
    _storing++;
    try {
      isStored = await _storeRawEvent(raw);
    } finally {
      _storing--;
      _passSoon();
    }
    if (isStored == null) return;
    await _confirmTransportAccepted(raw);
    if (!isStored) return;
    _maybeHasWork = true; // PRD-229 B2 — wake the gated process tick.
    if (_isMomentary(raw.name)) return;
    // AM-5355 — who is online or typing alone waits for the tick, or goes along with something else.
    if (_registry.fromWireValue(raw.name)?.channel != EventChannel.presence) _hasArrived = true;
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
    _passSoon();
  }

  bool _isMomentary(String eventName) => _registry.fromWireValue(eventName)?.momentary ?? false;

  /// Keeps [raw] in memory for the next pass. Returns whether it is new.
  bool _receiveMomentary(RawInboundEvent raw) {
    if (_stopping || _haltedForSuspend) return false;
    // One that came before too: that acknowledgement may have got lost.
    if (_registry.fromWireValue(raw.name)!.ack == EventAck.needsAck) unawaited(sendAck(raw.id, raw.senderAddr, momentary: true));
    if (!_momentarySeen.add(raw.id)) return false;
    if (_momentarySeen.length > _momentaryMost) _momentarySeen.remove(_momentarySeen.first);
    _momentary.add(
      InboundEntry(
        eventId: raw.id,
        eventName: raw.name,
        rawData: raw.data,
        senderAddr: raw.senderAddr,
        timestamp: raw.timestamp,
        encryptionType: raw.encryptionType,
      ),
    );
    if (_momentary.length > _momentaryMost) _momentary.remove(_momentary.first);
    return true;
  }

  /// Those whose turn it is in a pass over [stored]. A full batch leaves rows behind, and what is newer waits with them. One that is
  /// older than a row of the same sender goes in any case.
  Set<InboundEntry> _momentaryBeside(List<InboundEntry> stored, Set<InboundEntry> settled, {required bool hasMore}) {
    if (_momentary.isEmpty) return const <InboundEntry>{};
    final int? until = hasMore ? stored.last.timestamp : null;
    final Map<String, int> newest = <String, int>{for (final InboundEntry row in stored) row.senderAddr: row.timestamp};
    return Set<InboundEntry>.identity()..addAll(
      _momentary.where(
        (InboundEntry it) =>
            it.timestamp < (newest[it.senderAddr] ?? it.timestamp) || settled.contains(it) && (until == null || it.timestamp < until),
      ),
    );
  }

  /// [stored] as the store gave it, each of [momentary] where it would be, were it stored: behind the last one that is not newer.
  List<InboundEntry> _inOrder(List<InboundEntry> stored, Set<InboundEntry> momentary) {
    if (momentary.isEmpty) return stored;
    final List<InboundEntry> all = stored.toList();
    for (final InboundEntry entry in momentary) {
      int at = all.length;
      while (at > 0 && all[at - 1].timestamp > entry.timestamp) {
        at--;
      }
      all.insert(at, entry);
    }
    return all;
  }

  /// Hands [settled] over when nothing is stored that could come before one of them.
  Future<int> _handOverMomentaryAlone(Set<InboundEntry> settled, bool Function() isOver) async {
    int handedOver = 0;
    for (final InboundEntry entry in _inOrder(const <InboundEntry>[], settled)) {
      if (_haltedForSuspend || isOver()) break;
      if (!_momentary.remove(entry)) continue;
      await _handOverMomentary(entry);
      handedOver++;
    }
    return handedOver;
  }

  Future<void> _handOverMomentary(InboundEntry entry) async {
    final int clearings = _momentaryClearings;
    try {
      final EventType type = _registry.fromWireValue(entry.eventName)!;
      final Map<String, dynamic> payload = await _codecs
          .resolve(type)
          .decode(entry.rawData, senderId: entry.senderAddr, type: type, encryptionType: entry.encryptionType);
      if (clearings != _momentaryClearings) return;
      _dispatch(Envelope(id: entry.eventId, type: type, payload: payload, sender: entry.senderAddr, timestamp: entry.timestamp));
      _log(LogLevel.debug, 'inbound, in memory only: eventId=${entry.eventId} eventName=${entry.eventName}');
    } catch (error) {
      _log(
        LogLevel.warn,
        'inbound momentary event dropped: eventId=${entry.eventId} eventName=${entry.eventName} error=${error.runtimeType}',
      );
    }
  }

  /// Whether [raw], an acknowledgement, is only for momentary events. Nothing here waits for that.
  Future<bool> _acknowledgesMomentary(RawInboundEvent raw) async {
    try {
      final Map<String, dynamic> payload = await _codecs
          .resolve(EventType.commPipeAck)
          .decode(raw.data, senderId: raw.senderAddr, type: EventType.commPipeAck, encryptionType: raw.encryptionType);
      final List<String> ids = AckMessage.fromMap(payload).acknowledgedEventUuids;
      return ids.isNotEmpty && ids.every(_ackOutbound.hasSentMomentary);
    } catch (_) {
      // The pass reads it again and says what is wrong.
      return false;
    }
  }

  /// Returns whether [raw] is new and waits for a pass now; `null` when it was received for a store that has been cleared since.
  Future<bool?> _storeRawEvent(RawInboundEvent raw) async {
    if (_isMomentary(raw.name)) return _receiveMomentary(raw);
    final bool Function() isOver = _whetherOver();
    if (raw.name == EventType.commPipeAck.wireValue && await _acknowledgesMomentary(raw)) return isOver() ? null : false;
    if (await _dedup.isDuplicate(raw.id)) {
      _log(LogLevel.debug, 'skipping duplicate inbound event: eventId=${raw.id} eventName=${raw.name}');
      return false;
    }
    // AM-5301 — received for a store that has been cleared since.
    if (isOver()) return null;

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
    return true;
  }

  /// AM-5356 — how long a pass waits for the host each time, holding the lease, and how many times in a row without an answer. After
  /// that what it cannot tell counts as not taken: one decoded twice is only a duplicate, and one that waits for ever is lost.
  static const Duration kHostAnswerWait = Duration(seconds: 5);
  static const int kHostQuestions = 3;

  /// Since the host's last answer.
  int _unanswered = 0;

  /// What it said it took, until each is retired: the pass can end before that.
  final Set<String> _knownTaken = <String>{};

  /// AM-4509 (PRD-329) — which of [eventIds] the host already took. `null` when it cannot say, or not in time: then none of them may
  /// be decoded, dropped or acknowledged, and a later pass asks again. Asked one by one, each has its own answer, and one that was taken
  /// is not asked about again.
  Future<Set<String>?> _takenByHost(List<String> eventIds, bool Function() isOver) async {
    final Future<Set<String>> Function(List<String>)? which = _whichHandledElsewhere;
    final Future<bool> Function(String)? was = _wasHandledElsewhere;
    final Set<String> taken = eventIds.where(_knownTaken.contains).toSet();
    if (eventIds.isEmpty || (which == null && was == null)) return taken;
    if (isOver()) return null;
    int open = which != null ? 1 : eventIds.length - taken.length;
    Object? problem;
    Future<void> ask(Future<Iterable<String>> Function() question) async {
      try {
        taken.addAll(await question());
        open--;
      } catch (error) {
        problem = error;
      }
    }

    await Future.wait(<Future<void>>[
      if (which != null)
        ask(() => which(eventIds))
      else
        for (final String eventId in eventIds)
          if (!taken.contains(eventId)) ask(() async => <String>[if (await was!(eventId)) eventId]),
    ]).timeout(kHostAnswerWait, onTimeout: () => const <void>[]);
    // The answer to a pipe that was given up or cleared meanwhile is nobody's.
    if (isOver()) return null;
    // What comes after the time is over changes nothing any more.
    final Set<String> answer = Set<String>.of(taken);
    _knownTaken.addAll(answer);
    if (open == 0) {
      _unanswered = 0;
      return answer;
    }
    if (++_unanswered <= kHostQuestions) {
      final String next = _unanswered < kHostQuestions ? '${eventIds.length} event(s) wait' : 'from now on they count as not taken';
      _log(
        LogLevel.warn,
        'the host cannot say what it already took ($_unanswered in a row, $next): ${problem?.runtimeType ?? 'no answer'}',
      );
    }
    return _unanswered >= kHostQuestions ? answer : null;
  }

  /// Since the host was last ready.
  int _unready = 0;

  /// AM-5356 — lets the host get ready for [eventId], the next event, and returns whether it took that one since it was asked. An error, or
  /// no end in time, stops nothing: after [kHostQuestions] in a row it waits a tenth of the time until the host is ready again.
  Future<bool> _tookMeanwhile(Future<bool> Function(String eventId) beforeDecode, String eventId) async {
    try {
      final bool isTaken = await beforeDecode(eventId).timeout(_unready < kHostQuestions ? kHostAnswerWait : kHostAnswerWait ~/ 10);
      _unready = 0;
      return isTaken;
    } catch (error) {
      if (++_unready <= kHostQuestions) {
        _log(LogLevel.warn, 'the host was not ready for an inbound event ($_unready in a row, going on): ${error.runtimeType}');
      }
      return false;
    }
  }

  /// AM-4509 (PRD-329) — retires an event the host already took, without decoding it: records it in the dedup ledger so a
  /// redelivery is recognised without asking the host again, and re-sends the transport ACK for a type that needs one. The
  /// host acknowledged it too, but an ACK that failed there would otherwise leave the server redelivering it for seven days;
  /// the ACK is idempotent on the server.
  Future<void> _retireHandledElsewhere(
    bool Function() isOver, {
    required String eventId,
    required String eventName,
    required String? senderAddr,
  }) async {
    _log(LogLevel.info, 'inbound event already taken by the host handler (not decoded): eventId=$eventId eventName=$eventName');
    await _dedup.record(eventId);
    if (isOver()) return;
    _knownTaken.remove(eventId);
    final EventType? type = _registry.fromWireValue(eventName);
    if (type != null && type.ack == EventAck.needsAck && senderAddr != null) {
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
      // AM-5301 — nothing of it here: the store was cleared since, and its id says nothing in the new one.
      if (await _store.getInboundById(eventId) != null || await _parking?.getParkedInboundById(eventId) != null) {
        await _dedup.record(eventId);
      }
      await _store.markCommitted(eventId);
      _leftTheHost(<String>[eventId]);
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
    return (store as DurableInboundQueueSettlementStore).settleInboundQueueDurably(eventId).then((InboundQueueSettlementResult result) {
      if (result != InboundQueueSettlementResult.notReady) _leftTheHost(<String>[eventId]);
      return result;
    });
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
    final bool Function() isOver = _whetherOver();
    try {
      // First, also when another process has staged the event again.
      if (await _parkedNotSaved(eventId, reason, isOver, isAgain: false)) return;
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
        // AM-5301 — a new try only helps where the event, opened again, is known as one that was never saved ([_isNeverCommittedDuplicate]).
        // Elsewhere it would be put aside in silence, so its hole is told now, written down or not.
        if (!await _persistBeforeQuarantine(_downstreamHole(entry, reason), isOver) && (_wasContentCommitted != null || isOver())) {
          await _retryOrQuarantine(entry, isOver, reason: 'before-quarantine failed: downstream: $reason');
          return;
        }
      }
      try {
        await _store.markQuarantined(eventId, lastError: 'downstream: $reason');
      } catch (error) {
        if (isOver()) rethrow;
        // AM-5301 — on a full disk this fails as well as the host's own write. Told all the same: opened again at the next start, the
        // event is put aside in silence.
        _log(LogLevel.warn, 'a failed event cannot be put aside: eventId=$eventId error=${error.runtimeType}');
      }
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

  /// AM-5301 — [confirmFailed] for an envelope the pipe keeps (`Envelope.isKept`)
  /// when the host may be able to save it later, on a full disk above all: its
  /// hole shows now, and it is handed over again at every start of the process.
  /// This is an answer and uses up no try; the first one that comes more than a
  /// week after the event is the last. Returns false when nothing is kept of
  /// [eventId]: then it is [confirmFailed]. Never throws.
  Future<bool> retryKept(String eventId, String reason) async {
    try {
      return await _parkedNotSaved(eventId, reason, _whetherOver(), isAgain: true);
    } catch (error) {
      final bool isKept = _parkedInHand.contains(eventId);
      _log(LogLevel.error, 'retryKept failed: eventId=$eventId isKept=$isKept error=${error.runtimeType}');
      return isKept;
    }
  }

  /// AM-3856 — [confirmFailed] and [retryKept] for a parked envelope: parking
  /// removed its inbound row, so the parked entry is what surfaces the hole, the
  /// same one the row would have (the placeholder and the recovery request).
  /// Returns false when [eventId] is not parked.
  Future<bool> _parkedNotSaved(String eventId, String reason, bool Function() isOver, {required bool isAgain}) async {
    final DecodedInboundParkingStore? parking = _parking;
    if (parking == null) return false;
    final ParkedInboundEntry? parked = await parking.getParkedInboundById(eventId);
    if (parked == null) return false;
    // It has its answer, whatever can be written now.
    _unansweredParked.remove(eventId);
    _parkedWorkDone.remove(_parkedWork.remove(eventId))?.complete();
    if (isAgain && _countedParked == eventId) _countedParked = null;
    if (isAgain) {
      try {
        // First and by itself: whatever becomes of the hole, this was an answer.
        await parking.markParkedAnswered(eventId);
      } catch (error) {
        _log(LogLevel.warn, 'the tries of a parked event cannot be given back yet: eventId=$eventId error=${error.runtimeType}');
        if (!isOver()) {
          _owedAnswers.add(eventId);
          _oweAnswers();
        }
      }
    }
    final int age = (await _clock.now()).millisecondsSinceEpoch - parked.parkedAt;
    if (!isAgain || age > _quarantineTtlMs) {
      if (!await _giveUpParked(parking, parked, reason, isOver)) {
        _log(LogLevel.warn, 'parked event failed downstream; hole not persisted, entry kept: eventId=$eventId');
      }
    } else {
      await _showParkedHole(parking, parked, reason, isOver);
      _log(LogLevel.warn, 'parked event cannot be saved yet, again at the next start: eventId=$eventId');
    }
    if (isAgain) await _countOldestParked(parking);
    return true;
  }

  Future<bool> _deleteParkedAtCount(DecodedInboundParkingStore parking, ParkedInboundEntry entry) async {
    if (parking is! ConditionalParkedRedeliveryStore) {
      await parking.deleteParked(entry.eventId);
      return true;
    }
    if (await parking.deleteParkedAtCount(entry.eventId, expectedRedeliveries: entry.redeliveries)) return true;
    _leftTheHost(<String>[entry.eventId]);
    _mayFindParked = _maybeHasWork = _waitsForTick = true;
    return false;
  }

  /// AM-5301 — deletes [parked] once the host has its hole; false when it could not be handed that.
  Future<bool> _giveUpParked(
    DecodedInboundParkingStore parking,
    ParkedInboundEntry parked,
    String reason,
    bool Function() isOver, {
    bool atLimit = false,
  }) async {
    if (!await _showParkedHole(parking, parked, reason, isOver)) return false;
    if (atLimit) {
      if (!await _deleteParkedAtCount(parking, parked)) return false;
    } else {
      await parking.deleteParked(parked.eventId);
    }
    _leftTheHost(<String>[parked.eventId]);
    return true;
  }

  /// AM-5301 — shows the hole of [parked], once: the host persists it first ([_beforeQuarantine]), then it is marked, and only who marked
  /// it announces it. An end in between makes the host persist it again, which it recognises by the event's id.
  Future<bool> _showParkedHole(DecodedInboundParkingStore parking, ParkedInboundEntry parked, String reason, bool Function() isOver) async {
    if (parked.isHoleShown) return true;
    // Saved, and the process ended before it was confirmed: there is no hole.
    if (await _wasContentCommitted?.call(parked.eventId) ?? false) return true;
    final QuarantinedInboundEvent hole = QuarantinedInboundEvent(
      eventId: parked.eventId,
      senderAddr: parked.senderAddr ?? '',
      eventName: parked.eventName,
      reason: 'downstream: $reason',
      timestamp: parked.timestamp,
      groupId: null,
      cleartextChatId: parked.cleartextChatId,
    );
    if (!await _persistBeforeQuarantine(hole, isOver)) return false;
    if (await parking.markParkedHoleShown(parked.eventId)) {
      try {
        _onQuarantined?.call(hole);
      } catch (error) {
        _log(LogLevel.error, 'the host failed to take the hole of a parked event: eventId=${parked.eventId} error=${error.runtimeType}');
      }
    }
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
  ///
  /// With [momentary] the acknowledgement stays in memory and goes out once,
  /// with the next request.
  Future<void> sendAck(String eventId, String senderAddr, {bool momentary = false}) async {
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
        momentary: momentary,
      );
      if (!momentary) await _ackOutbound.flush();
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
  Future<void> _forceReconnect({String reason = 'heartbeat-reconnect', bool keepBackoff = false}) async {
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
      await _transport.rebuild(keepBackoff: keepBackoff);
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
      await _transport.rebuild(keepBackoff: true);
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
    final int? generation = _ackOutbound.acknowledgementGeneration;
    for (final eventId in ackMessage.acknowledgedEventUuids) {
      if (generation != _ackOutbound.acknowledgementGeneration) break;
      final bool existsInStore = await _ackOutbound.hasPersistedEvent(eventId, recipientAddr: senderAddr);
      if (!existsInStore) {
        stale++;
        continue;
      }
      await _ackOutbound.onDelivered(eventId, recipientAddr: senderAddr, acknowledgementGeneration: generation);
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
    _clearParkedWork();
    _owedAnswersTimer?.cancel();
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
  /// Calls before a request is sent share its result. Calls after it is
  /// sent share one following fetch and wait up to [_kJoinedWait].
  Future<int> drainPending({Duration timeout = const Duration(seconds: 5)}) async {
    final bool joins = _drainInFlight != null;
    final Future<FetchDrainResult> drain = _fetchAnew(reason: 'forced', timeout: timeout);
    final FetchDrainResult result = await (joins ? drain.timeout(_kJoinedWait, onTimeout: () => _notAttempted) : drain);
    return result.emitted;
  }

  /// PRD-CP-38 — fire a fetch-transport drain unless one is already
  /// in flight or the pipe is shutting down. The fetch transport
  /// itself coalesces concurrent calls; this guard is belt-and-braces
  /// to keep log noise predictable and to avoid scheduling redundant
  /// async work.
  ///
  /// Returns the outcome, with the number of envelopes emitted to the inbound
  /// stream during this drain (PRD-125 §9: [drainPending] surfaces it).
  ///
  /// AM-3269 — [reason] now also reaches the host metric sink as a
  /// dimension. Keep it a LOW-CARDINALITY label: never interpolate a call
  /// uuid, event id, chat id or any other per-occurrence value into it.
  Future<FetchDrainResult> _maybeDrainFetchTransport({required String reason, Duration timeout = kOwnFetchLimit, bool isRepeat = false}) {
    final FetchInboundTransport? fetch = _fetchTransport;
    if (fetch == null || _stopping) return Future<FetchDrainResult>.value(_notAttempted);
    // AM-4279 — `fetch.events` is a broadcast stream: with no ingest
    // subscription every fetched event is dropped by the pipe. [start] clears
    // `_stopping` before it awaits `requeueInFlight` and subscribes only
    // after it, and a pipe never started has `_stopping` false too, so the
    // stop check alone let a drain through in both. What the server holds
    // stays there for [start]'s first-connect drain or the next one asked.
    final StreamSubscription<RawInboundEvent>? ingest = _fetchSub;
    if (ingest == null) {
      _log(LogLevel.info, 'fetch drain skipped (fetch stream not listened to yet): reason=$reason');
      return Future<FetchDrainResult>.value(_notAttempted);
    }
    final Future<FetchDrainResult>? pending = _drainInFlight;
    if (pending != null) {
      _log(LogLevel.debug, 'fetch drain coalesced (in-flight): reason=$reason');
      return pending;
    }
    if (!isRepeat) _cancelRepeat();
    // Calls made together can share the same request before it goes out.
    _drainSent = false;
    final Future<FetchDrainResult> started = Future<FetchDrainResult>.microtask(() {
      if (_stopping || !identical(_fetchSub, ingest)) return _notAttempted;
      _drainSent = true;
      return _runDrain(fetch: fetch, reason: reason, timeout: timeout);
    });
    _lastDrain = _drainInFlight = started;
    unawaited(
      started.then((FetchDrainResult result) {
        if (!identical(_drainInFlight, started)) return;
        _drainInFlight = null;
        final owed = _owesFetch;
        if (owed != null) {
          _owesFetch = null;
          owed.completion.complete(_maybeDrainFetchTransport(reason: owed.reason));
        } else if (reason == 'forced' && result.errorKind == 'overallLimit' && result.emitted + result.skipped > 0) {
          unawaited(_maybeDrainFetchTransport(reason: 'rest'));
        } else {
          _repeatLater(result);
        }
        _passSoon();
      }),
    );
    return started;
  }

  Future<FetchDrainResult> _runDrain({required FetchInboundTransport fetch, required String reason, required Duration timeout}) async {
    try {
      _log(LogLevel.debug, 'fetch drain start: reason=$reason');
      // AM-3269 — remember WHICH subscription was draining into the pipe. A
      // `stop()` mid-GET cancels it without disposing the transport, so the
      // emit loop runs to the end and the answer reads `drained` while every
      // event is dropped: `fetch.events` is a BROADCAST stream, and an `add`
      // with nobody listening is silently discarded.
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
      return result;
    } catch (error) {
      _log(LogLevel.error, 'fetch drain failed: reason=$reason error=${error.runtimeType}');
      final FetchDrainResult failed = FetchDrainResult(outcome: FetchDrainOutcome.transportError, errorKind: error.runtimeType.toString());
      _reportDrain(failed, reason);
      return failed;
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
      // `emitted` has always meant; `available` keeps the count offered by the
      // transport.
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

/// AM-5301 — leaves a decode before its key is settled: the pass it belongs to is over.
final class _PassAbandoned implements Exception {
  const _PassAbandoned();
}
