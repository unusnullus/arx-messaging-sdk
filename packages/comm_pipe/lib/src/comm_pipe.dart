import 'dart:async';

import 'package:comm_pipe/src/inbound/inbound_queue_settlement.dart';
import 'package:comm_pipe/src/codec/base64_wrapper_codec.dart';
import 'package:comm_pipe/src/time/impl/system_clock.dart';
import 'package:meta/meta.dart';

import 'codec/codec_registry.dart';
import 'codec/event_codec.dart';
import 'codec/passthrough_codec.dart';
import 'heartbeat/heartbeat_controller.dart';
import 'inbound/dispatcher.dart';
import 'inbound/inbound_pipe.dart';
import 'inbound/parked_inbound.dart';
import 'inbound/quarantined_inbound_event.dart';
import 'package:pipe_log/pipe_log.dart';

import 'outbound/batcher.dart';
import 'outbound/outbound_pipe.dart';
import 'outbound/send_options.dart';
import 'status/status_tracker.dart';
import 'store/event_store.dart';
import 'transport/fetch_drain_result.dart';
import 'transport/fetch_inbound_transport.dart';
import 'transport/inbound_transport.dart';
import 'transport/outbound_transport.dart';
import 'types/envelope.dart';
import 'types/event_channel.dart';
import 'types/event_type.dart';
import 'types/event_type_registry.dart';
import 'types/send_ticket.dart';

/// Outcome of [CommPipe.quiesceForSuspend], used for pause-edge breadcrumbs.
class CommPipeSuspendOutcome {
  /// `true` when the in-flight inbound pass finished (or none was running)
  /// before the drain timeout.
  final bool drained;

  /// `true` when the store checkpoint completed without throwing.
  final bool checkpointed;

  /// Wall time spent in [CommPipe.quiesceForSuspend].
  final int elapsedMs;

  const CommPipeSuspendOutcome({required this.drained, required this.checkpointed, required this.elapsedMs});
}

/// Retry policy for failed outbound events.
class RetryPolicy {
  final int maxAttempts;

  const RetryPolicy.exponential({this.maxAttempts = 5});
}

/// Bundle of transport implementations provided by the app.
///
/// [fetch] is optional. When supplied, `InboundPipe` subscribes to its
/// stream alongside [inbound] and triggers a drain on every realtime
/// `disconnected → connected` transition (PRD-CP-38). When null, the
/// fetch-recovery path is a complete no-op and the pipe behaves
/// identically to pre-PRD-CP-38.
class TransportBundle {
  final InboundTransport inbound;
  final OutboundTransport outbound;
  final FetchInboundTransport? fetch;

  const TransportBundle({required this.inbound, required this.outbound, this.fetch});
}

/// Top-level configuration for [CommPipe].
class CommPipeConfig {
  /// Interval between automatic batch flushes.
  final int batchIntervalMs;

  /// Maximum events per batch.
  final int batchMaxSize;

  /// Default codec applied when no type-specific or per-send codec is set.
  final EventCodec? defaultCodec;

  /// Retry policy for failed sends.
  final RetryPolicy retryPolicy;

  /// Cooldown before retrying an already-attempted event.
  final Duration retryCooldown;

  /// Interval between inbound queue processing ticks.
  final Duration processInterval;

  /// How long processed inbound IDs are kept for deduplication.
  final Duration dedupRetentionPeriod;

  /// AM-3011 — how long a SUBMITTED outbound row is kept before the TTL sweep
  /// deletes it. `Duration.zero` or any negative value DISABLES the sweep,
  /// which is the rollback for a change that deletes user data. Defaults to
  /// [OutboundPipe.kDefaultSubmittedRetention] (7 days).
  ///
  /// Read once, when the pipe is built, and there is no remote flag behind it:
  /// an embedder chooses the value at composition time. Do not re-add a
  /// comment promising a flag-driven rollback — the earlier one was untrue and
  /// masked a composition site that never forwarded this at all.
  final Duration submittedRetention;
  final LogFn? inboundOnLog;
  final LogFn? outboundOnLog;

  /// PRD-CP-43 — dedicated sink for the heartbeat liveness probe and its
  /// watchdog reconnect. When non-null, every heartbeat log line
  /// (send, echo/RTT, stale-detection, reconnect) is routed here instead
  /// of [inboundOnLog], so heartbeat traffic can be filtered, levelled,
  /// and grepped independently of normal inbound logs. When null, those
  /// lines transparently fall back to [inboundOnLog] (pre-CP-43 behaviour).
  final LogFn? heartbeatOnLog;

  /// PRD-CP-43 — master switch for the self-heartbeat liveness probe.
  /// Defaults to `false`: with it off the pipe behaves exactly as
  /// pre-CP-43 and no controller is constructed.
  final bool heartbeatEnabled;

  /// PRD-CP-43 — `T`: idle window before a heartbeat is sent to self.
  final Duration heartbeatInterval;

  /// PRD-CP-43 — reconnect threshold as a multiple of [heartbeatInterval]
  /// (default 1.5 → force a reconnect after `T × 1.5` of inbound silence).
  final double heartbeatReconnectMultiplier;

  /// PRD-CP-43 — resolves this device's own address (registration id) so
  /// the heartbeat can be addressed to self. Required when
  /// [heartbeatEnabled] is `true`; `null` disables the feature.
  final String Function()? heartbeatSelfAddrProvider;

  /// PRD-253 — connectivity predicate for the heartbeat's grace-expiry
  /// force-reconnect. `null` ⇒ always available (comm_pipe stays app-agnostic).
  final bool Function()? heartbeatIsNetworkAvailable;

  /// PRD-235 IT-2b — when this returns true, the inbound pipe ACKs a `needsAck`
  /// event only after its codec.decode succeeds (so an undecryptable event is
  /// left un-ACKed for the server to redeliver). Re-evaluated per event so a
  /// remote flag flip takes effect live. `null` → the pipe's default (false,
  /// ACK-before-decode).
  final bool Function()? ackAfterDecode;

  /// PRD-235 IT-8 — notified when an inbound event is quarantined for an
  /// undecryptable ciphertext, so the app can surface a "couldn't decrypt"
  /// placeholder. `null` disables the notification.
  final void Function(QuarantinedInboundEvent)? onQuarantined;

  /// AM-3269 — notified once per catch-up drain the inbound pipe runs, with
  /// the drain's outcome and the pipe's own trigger label (`first-connect`,
  /// `reconnect`, `forced`, …). Lets a host count the drains that did NOT
  /// complete, which used to be indistinguishable from an empty queue.
  /// `null` disables the notification; the pipe's log lines are unaffected.
  final FetchDrainObserver? onFetchDrain;

  /// AM-2611 — awaited BEFORE an inbound event is retired as a hole (and
  /// before [onQuarantined]), with the same event: a host persists its
  /// placeholder here, so a crash or reload in between cannot retire the row
  /// with no placeholder. If it throws, the row is not retired but
  /// rescheduled, and reported again. AM-5301 — a failure the host reported
  /// itself (`confirmInboundFailed`) can only come again with
  /// [wasContentCommitted]; without that, [onQuarantined] is told at once.
  /// `null` (the default) changes nothing.
  final Future<void> Function(QuarantinedInboundEvent)? beforeQuarantine;

  /// PRD-235B Phase C — commit-ledger gate. When it returns true for an event
  /// type, that dispatched event's inbound row is kept `processing` until the
  /// app confirms a durable commit via [CommPipe.confirmInboundCommitted], and
  /// its dedup record is deferred to that confirmation — closing the
  /// dispatch→commit crash-loss window. `null` (the default) keeps every event
  /// on the legacy grace-sweep path, so the feature ships dark until the app
  /// supplies a predicate (which it gates on its own remote flag).
  final bool Function(EventType)? awaitInboundCommit;

  /// AM-4509 (PRD-329) — whether the host already took an inbound event: decrypted, stored and acknowledged it (the push
  /// handler in the iOS notification extension or the Android push isolate). A `true` retires the event without decoding it,
  /// because decoding it again would be a second decrypt of a ratchet step that already advanced: it is acknowledged again,
  /// its id is recorded, and its row goes.
  ///
  /// AM-5356 — asked when a pass takes events up, and never while they are stored: whatever arrives is stored first, still
  /// encrypted, also what the host already took, and stays until the next pass, in this session or a later one. Without an
  /// answer (an error, or none in five seconds) the events stay as they are, neither decoded nor retired nor acknowledged, and
  /// the next tick asks again. After three times in a row, those still without an answer count as not taken.
  /// `null` (the default) never asks.
  final Future<bool> Function(String eventId)? wasHandledElsewhere;

  /// AM-5356 — [wasHandledElsewhere] for a whole batch, at most 100: which of these did the host already take? Asked once under
  /// [acquireDecodeLease], so the host's push handler must take none while that is held. When it is given, [wasHandledElsewhere]
  /// is not asked.
  final Future<Set<String>> Function(List<String> eventIds)? whichHandledElsewhere;

  /// AM-5356 — awaited before each event is taken up, so the host can get ready what [mayKeepDecoded] has to answer at once, and say
  /// `true` for one it took itself since [whichHandledElsewhere] was asked: that one is dropped like the others it took.
  ///
  /// Before each, as the last events of a batch are opened long after its first. The pass goes on after an error, or after five
  /// seconds; after three of these in a row it waits half a second, until this ends in time again. `null` (the default) waits for nothing.
  final Future<bool> Function(String eventId)? beforeDecode;

  /// AM-5301 — whether the decoded payload of an inbound event may be kept in the event store until the host confirms its
  /// commit. The pipe asks for durable content only ([awaitInboundCommit]), after the decode and before the one-time key it
  /// used is settled, so the content survives an end of the process at any moment. It is kept as plaintext in the event
  /// store's file: answer `false` for whatever must never be written down. Everything that encrypts or decrypts waits for the
  /// answer, so give it at once, and never by way of the messenger.
  /// `null` (the default) or an error keeps nothing.
  final FutureOr<bool> Function(EventType type, Map<String, dynamic> payload, String? sender)? mayKeepDecoded;

  /// AM-4509 (PRD-329 D7) — the host's lease around a decode pass: the push handler and the app can both advance the Signal
  /// ratchet, so they must never decode at once. The pipe awaits it once per pass over the pending rows (only when there is
  /// work) and calls the returned callback when the pass ends. It returns `null` when the lease could not be had: the pass
  /// is skipped, never run without it. `null` (the default) means no lease is needed. A throw counts as "not available".
  final Future<void Function()?> Function()? acquireDecodeLease;

  /// AM-497 (PRD-332 D9) — the host's lease around the encode of one encrypted event for one recipient: the push handler
  /// can now encrypt too (a reply from a notification), and two writers on one Signal session reuse a message counter. The
  /// pipe awaits it before the encode and the seqno allocation, and calls the returned callback right after them, so the
  /// session's write-back is done before the lease ends. Plaintext events (receipts, acks) never ask. A `null` result or a
  /// throw fails that recipient, as any other encode failure does (the fan-out continues). `null` (the default) means no
  /// lease is needed.
  ///
  /// Encrypted events can be enqueued while a decode pass holds [acquireDecodeLease] (a handler that answers what it just
  /// received). A host that backs both hooks with one lock that is not reentrant within the process must let a holder in
  /// this process join it, or such a send waits for its own pass.
  final Future<void Function()?> Function()? acquireEncodeLease;

  /// AM-5305 — called when encrypted events are stored, and before a batch leaves that has others: returns once the state the
  /// codec advanced for them is on the storage device, so that the next start goes on where this one stopped. One call covers
  /// every event encoded before it. When it fails or hangs, and while the host is being suspended, they leave anyway. Goes by the
  /// event's own type, not by an encryption policy that differs from it.
  final Future<void> Function()? settleEncoded;

  /// AM-2066 — set membership only, independent of any feature flag: is this a
  /// content type the app persists? Lets the pipe tell "not durable content"
  /// apart from "durable content, ledger currently off", which decides whether
  /// a dedup record deferred at ingest must be written before the row is swept.
  final bool Function(EventType)? isDurableContent;

  /// PRD-261 IT-1 — app-provided ATOMIC committed discriminator (keyed by wire
  /// eventId, written atomically with the durable content commit). The inbound
  /// pipe consults it before promoting a group `duplicate` to a hole (which
  /// deletes the sender's key), so a committed replay is never mistaken for a
  /// never-committed hole. `null` (the default) → the promotion never fires, so
  /// a healthy chain can never be nacked/deleted in a crash window.
  final Future<bool> Function(String eventId)? wasContentCommitted;

  /// Selects durable parked redeliveries whose tries count when the host begins work.
  /// When opting in, select all durable types the host can keep.
  /// A parked retry can wait indefinitely until work begins.
  /// Await `beginParkedInboundWork()` as the handler's first statement.
  /// If the future fails, stop that conversation's queue or call begin again before proceeding.
  final bool Function(EventType)? signalParkedInboundWork;

  const CommPipeConfig({
    this.batchIntervalMs = 500,
    this.batchMaxSize = 100,
    this.defaultCodec,
    this.retryPolicy = const RetryPolicy.exponential(),
    this.retryCooldown = const Duration(seconds: 60),
    this.processInterval = const Duration(seconds: 1),
    this.dedupRetentionPeriod = const Duration(days: 7),
    this.submittedRetention = OutboundPipe.kDefaultSubmittedRetention,
    this.inboundOnLog,
    this.outboundOnLog,
    this.heartbeatOnLog,
    this.heartbeatEnabled = false,
    this.heartbeatInterval = const Duration(seconds: 10),
    this.heartbeatReconnectMultiplier = 1.5,
    this.heartbeatSelfAddrProvider,
    this.heartbeatIsNetworkAvailable,
    this.ackAfterDecode,
    this.onQuarantined,
    this.onFetchDrain,
    this.beforeQuarantine,
    this.awaitInboundCommit,
    this.isDurableContent,
    this.wasContentCommitted,
    this.wasHandledElsewhere,
    this.whichHandledElsewhere,
    this.beforeDecode,
    this.mayKeepDecoded,
    this.signalParkedInboundWork,
    this.acquireDecodeLease,
    this.acquireEncodeLease,
    this.settleEncoded,
  });

  /// PRD-CP-43 — assembled [HeartbeatConfig] for the inbound pipe.
  HeartbeatConfig get heartbeatConfig =>
      HeartbeatConfig(enabled: heartbeatEnabled, interval: heartbeatInterval, reconnectMultiplier: heartbeatReconnectMultiplier);
}

enum CommPipeConnectionState { idle, connecting, connected, disconnected, failed, shuttingDown }

/// Unified communication pipe.
///
/// Provides [send] for outbound events, [on] for inbound subscriptions,
/// and [onStatusChange] for delivery tracking.
///
/// ```dart
/// final pipe = CommPipe(
///   config: CommPipeConfig(...),
///   store: mySqliteEventStore,
///   transports: TransportBundle(
///     inbound: pusherTransport,
///     outbound: httpBatchTransport,
///   ),
/// );
/// await pipe.start();
/// ```
class CommPipe implements CheckedInboundQueueSettlement, DecodedInboundParking, KeptInboundRetry {
  final CommPipeConfig config;
  final CodecRegistry _codecs;
  final StatusTracker _statusTracker;
  final OutboundPipe _outbound;
  final InboundPipe _inbound;
  final Dispatcher _dispatcher;
  final EventStore? _store;
  final StreamController<CommPipeConnectionState> _connectionStates = StreamController<CommPipeConnectionState>.broadcast();
  CommPipeConnectionState _connectionState = CommPipeConnectionState.idle;
  bool _connectionStreamClosed = false;
  StreamSubscription<InboundTransportConnectionState>? _inboundConnectionSub;

  /// AM-3011 — the outbound pipe this instance built, so a test can prove the
  /// factory below threads [CommPipeConfig] settings (notably the TTL sweep's
  /// kill switch) into it. Not part of the public surface.
  @visibleForTesting
  OutboundPipe get outbound => _outbound;

  /// Construct from pre-built components. Used by [CommPipeDI] and when
  /// the caller manages component lifecycle externally.
  CommPipe.fromComponents({
    this.config = const CommPipeConfig(),
    required CodecRegistry codecs,
    required StatusTracker statusTracker,
    required OutboundPipe outbound,
    required InboundPipe inbound,
    required Dispatcher dispatcher,
    EventStore? store,
  }) : _codecs = codecs,
       _statusTracker = statusTracker,
       _outbound = outbound,
       _inbound = inbound,
       _dispatcher = dispatcher,
       _store = store {
    // PRD-125 §7 — drive the public connection-state machine from real
    // transport lifecycle transitions instead of only flipping it from
    // [waitForConnection]. The default transport-level stream is
    // empty, so test fakes / mocks that do not wire connection events
    // remain silent and the existing PRD-CP-41 §A5 contract for stop()
    // / shutdown() is preserved.
    _inboundConnectionSub = inbound.connectionEvents.listen(_onInboundConnectionEvent);
  }

  /// Convenience constructor that builds all internal components
  /// automatically. Suitable for tests and simple setups without DI.
  ///
  /// [registry] must contain every event type the pipe will see on the
  /// wire (in or out). [EventType.commPipeAck] is always force-included
  /// by [EventTypeRegistry] so the pipe's own ACK envelopes round-trip
  /// regardless.
  factory CommPipe({
    CommPipeConfig config = const CommPipeConfig(),
    required EventStore store,
    required TransportBundle transports,
    required EventTypeRegistry registry,
  }) {
    final CodecRegistry codecs = CodecRegistry(defaultCodec: config.defaultCodec);

    final Set<EventType> b64Types = registry.values.where((EventType t) => t.b64encode).toSet();
    if (b64Types.isNotEmpty) {
      codecs.registerAll(b64Types, Base64WrapperCodec(inner: codecs.defaultCodec));
    }
    // Keep commPipeAck as plain JSON on the wire (see CommPipeDI.register).
    codecs.register(EventType.commPipeAck, const PassthroughCodec());
    // PRD-CP-43 — the heartbeat envelope is plaintext minimal JSON.
    codecs.register(EventType.commPipeHeartbeat, const PassthroughCodec());

    final StatusTracker statusTracker = StatusTracker();
    final Dispatcher dispatcher = Dispatcher();
    final SystemClock clock = SystemClock();

    final OutboundPipe outbound = OutboundPipe(
      store: store,
      transport: transports.outbound,
      codecs: codecs,
      statusTracker: statusTracker,
      registry: registry,
      batchConfig: BatchConfig.checked(
        maxBatchSize: config.batchMaxSize,
        retryCooldown: config.retryCooldown,
        maxAttempts: config.retryPolicy.maxAttempts,
      ),
      batchInterval: Duration(milliseconds: config.batchIntervalMs),
      submittedRetention: config.submittedRetention,
      clock: clock,
      onLog: config.outboundOnLog,
      acquireEncodeLease: config.acquireEncodeLease,
      settleEncoded: config.settleEncoded,
    );

    final InboundPipe inbound = InboundPipe(
      transport: transports.inbound,
      fetchTransport: transports.fetch,
      store: store,
      codecs: codecs,
      dispatcher: dispatcher,
      ackOutbound: outbound,
      clock: clock,
      registry: registry,
      dedupRetentionPeriod: config.dedupRetentionPeriod,
      onLog: config.inboundOnLog,
      heartbeatConfig: config.heartbeatConfig,
      selfAddrProvider: config.heartbeatSelfAddrProvider,
      heartbeatIsNetworkAvailable: config.heartbeatIsNetworkAvailable,
      heartbeatOnLog: config.heartbeatOnLog,
      ackAfterDecode: config.ackAfterDecode,
      onQuarantined: config.onQuarantined,
      onFetchDrain: config.onFetchDrain,
      beforeQuarantine: config.beforeQuarantine,
      awaitInboundCommit: config.awaitInboundCommit,
      isDurableContent: config.isDurableContent,
      wasContentCommitted: config.wasContentCommitted,
      wasHandledElsewhere: config.wasHandledElsewhere,
      whichHandledElsewhere: config.whichHandledElsewhere,
      beforeDecode: config.beforeDecode,
      mayKeepDecoded: config.mayKeepDecoded,
      signalParkedInboundWork: config.signalParkedInboundWork,
      acquireDecodeLease: config.acquireDecodeLease,
    );

    return CommPipe.fromComponents(
      config: config,
      codecs: codecs,
      statusTracker: statusTracker,
      outbound: outbound,
      inbound: inbound,
      dispatcher: dispatcher,
      store: store,
    );
  }

  /// Access the codec registry to register type-specific codecs.
  CodecRegistry get codecs => _codecs;

  /// Access the dispatcher (useful when resolving components from DI).
  Dispatcher get dispatcher => _dispatcher;

  /// Start both inbound and outbound pipes.
  Future<void> start() async {
    _outbound.start();
    await _inbound.start(processInterval: config.processInterval);
  }

  /// PRD-235B Phase C — confirm that a dispatched inbound event has been DURABLY
  /// committed by the app-layer handler. Deletes the retained inbound row and
  /// records the dedup ledger. Required for event types the [config]'s
  /// [CommPipeConfig.awaitInboundCommit] gate marks durable — until this is
  /// called their rows stay `processing` and are re-delivered after a crash. A
  /// no-op-safe call for any other event. See [InboundPipe.confirmCommitted].
  Future<void> confirmInboundCommitted(String eventId) => _inbound.confirmCommitted(eventId);

  /// AM-3856 — parks envelopes the host was handed and could not handle before
  /// it stops, so a later session hands them over again without decoding. Call
  /// before [shutdown]; see [InboundPipe.parkDecoded].
  @override
  Future<int> parkDecodedInbound(List<Envelope> envelopes) => _inbound.parkDecoded(envelopes);

  /// Checked queue settlement; no application-terminal or authenticated-receipt
  /// proof is implied. Throws when the configured store lacks this capability.
  @override
  Future<InboundQueueSettlementResult> confirmInboundCommittedChecked(String eventId) => _inbound.confirmCommittedChecked(eventId);

  /// AM-1925 — the failure counterpart to [confirmInboundCommitted]: report that
  /// a dispatched inbound event decrypted fine but could NOT be committed by the
  /// app-layer handler, with the real downstream [reason].
  ///
  /// Retires the row as quarantined instead of leaving it to be re-delivered
  /// into a re-decrypt that can only raise a false duplicate (the ratchet has
  /// already advanced), and surfaces the event as a hole so the app can place a
  /// placeholder and request recovery.
  ///
  /// The caller must only invoke this for a failure that provably PRECEDES its
  /// content commit — see [InboundPipe.confirmFailed].
  Future<void> confirmInboundFailed(String eventId, String reason) => _inbound.confirmFailed(eventId, reason);

  @override
  Future<bool> retryKeptInbound(String eventId, String reason) => _inbound.retryKept(eventId, reason);

  /// Stop both pipes. Safe to call multiple times.
  /// Whether the inbound pass is halted for suspend (see [quiesceForSuspend]).
  bool get debugInboundHaltedForSuspend => _inbound.isHaltedForSuspend;

  void stop() {
    _inbound.stop();
    _outbound.stop();
    _setConnectionState(CommPipeConnectionState.disconnected);
  }

  /// Stops both pipes and completes only after the realtime socket has closed.
  ///
  /// [stop] returns while that close is still in flight. Callers that must
  /// know the channel is vacant — a logout that then deletes the device row —
  /// await this instead. Safe to call more than once. A disconnect that
  /// throws still completes, with the pipe left stopped. The next [start]
  /// reconnects. Sending stops before that close is awaited, so a slow
  /// disconnect does not tick another batch out.
  Future<void> vacateRealtime() async {
    _outbound.stop();
    await _inbound.disconnectRealtime();
    _setConnectionState(CommPipeConnectionState.disconnected);
  }

  /// Prepares the pipe for OS suspension: stops accepting new work (when
  /// [stopTransports]), awaits the in-flight inbound pass and a write to the key
  /// store that runs behind outbound events, then reclaims WAL.
  ///
  /// [stopTransports] must be `false` while a call is live — inbound signaling
  /// has to survive the pause. The drain and the checkpoint still run.
  ///
  /// Never closes the store: the handle is reused by the next resume and by
  /// reused background isolates.
  ///
  /// [haltInboundPass] also stops a running inbound pass at the next event
  /// boundary instead of letting it finish its batch, until the next [start]
  /// (see `InboundPipe.haltForSuspend`; nothing is dropped). Off by default: the
  /// host turns it on where the platform kills a suspended process for a
  /// database lock it still holds. Ignored when [stopTransports] is false — a
  /// live call needs its inbound signalling through the pause.
  Future<CommPipeSuspendOutcome> quiesceForSuspend({
    bool stopTransports = true,
    bool haltInboundPass = false,
    Duration drainTimeout = const Duration(seconds: 2),
  }) async {
    final Stopwatch watch = Stopwatch()..start();
    try {
      await _store?.configureAutoReclaim(enabled: false);
    } catch (e) {
      // Best-effort — drain and checkpoint still run. Logged because a failure
      // here leaves store-owned reclaim ON for the whole suspension.
      config.inboundOnLog?.call(LogLevel.warn, 'quiesceForSuspend: configureAutoReclaim(false) failed: ${e.runtimeType}');
    }
    if (stopTransports) {
      stop();
      if (haltInboundPass) {
        _inbound.haltForSuspend();
      }
    }
    final (bool drained, _) = await (
      _inbound.drainForSuspend(timeout: drainTimeout),
      // AM-5305 — the write behind outbound events goes to the key store, which the host closes off after this.
      _outbound.quiesceForSuspend(timeout: drainTimeout),
    ).wait;
    bool checkpointed = false;
    final EventStore? store = _store;
    if (store == null) {
      // AM-2585 (PRD-292) — distinct from a failed checkpoint. `checkpointed: false`
      // used to mean either, and the two want opposite fixes.
      config.inboundOnLog?.call(LogLevel.warn, 'quiesceForSuspend: no event store — nothing to checkpoint');
    } else {
      try {
        await store.checkpoint();
        checkpointed = true;
      } catch (e) {
        // AM-2585 (PRD-292) — this used to be `catch (_)`, and the beacon carried
        // `commPipeCheckpointed: false` on every single suspension with no way
        // to ask why. A 4.2.3 dev run showed the event-store WAL at 22 MB
        // against a 4 KB main database, i.e. never reclaimed — on an App Group
        // file the NSE opens too, which is the shape `0xdead10cc` kills for.
        checkpointed = false;
        config.inboundOnLog?.call(LogLevel.warn, 'quiesceForSuspend: store checkpoint failed: ${e.runtimeType}');
      }
    }
    watch.stop();
    return CommPipeSuspendOutcome(drained: drained, checkpointed: checkpointed, elapsedMs: watch.elapsedMilliseconds);
  }

  /// Re-enables store-owned WAL reclaim after a [quiesceForSuspend] cycle.
  ///
  /// Safe to call when no store is attached. Errors are swallowed by the host.
  Future<void> resumeFromSuspend() async {
    _outbound.resumeFromSuspend();
    final EventStore? store = _store;
    if (store != null) {
      await store.configureAutoReclaim(enabled: true);
    }
  }

  /// AM-2326 — host-driven WAL reclaim after the first foreground resume.
  ///
  /// [open] no longer TRUNCATEs by default (that `pwrite` ran on the main
  /// isolate during boot). An unchecked WAL is recovered on the next open;
  /// this is the opportunistic reclaim. Errors propagate to the host.
  Future<void> reclaimWal({bool truncate = false}) async {
    final EventStore? store = _store;
    if (store == null) {
      return;
    }
    await store.checkpoint(truncate: truncate);
  }

  /// Wipe ALL persisted state from the underlying [EventStore]
  /// (outbound queue, inbound queue, dedup table, seqno counters).
  /// Schema and connection are preserved — the pipe can keep running.
  ///
  /// Used by app-level data wipe flows (account reset / self-destruct).
  /// Caller is expected to [stop] (or otherwise quiesce) the pipe first.
  Future<void> clearStore() async {
    final EventStore? store = _store;
    if (store == null) return;
    _inbound.discardRunning();
    _outbound.discardRunning();
    await store.clear();
  }

  /// Shut down the pipe: disconnect transports, cancel timers, close store.
  ///
  /// AM-1724 — bounded end to end. Each half waits at most [grace] for its
  /// in-flight pass (inbound's `processQueue`, outbound's batch send), so
  /// the worst case is roughly `2 * grace` plus cleanup instead of the
  /// previous unbounded wait: both halves used to busy-poll a boolean, and
  /// because inbound is awaited first a stuck handler blocked logout /
  /// account switch forever without outbound teardown even being reached.
  ///
  /// Never throws on timeout. A degraded shutdown still closes the store and
  /// reaches [CommPipeConnectionState.disconnected]; in-flight inbound rows
  /// stay `processing` (re-delivered by `requeueInFlight`) and in-flight
  /// outbound rows stay queued (retried next session under the same event
  /// ids), so delivery semantics are unchanged.
  Future<void> shutdown({Duration grace = OutboundPipe.kDefaultShutdownGrace}) async {
    _setConnectionState(CommPipeConnectionState.shuttingDown);
    await _inbound.shutdown(grace: grace);
    await _inboundConnectionSub?.cancel();
    _inboundConnectionSub = null;
    await _outbound.shutdown(grace: grace);
    _store?.close();
    _setConnectionState(CommPipeConnectionState.disconnected);
  }

  // ── Outbound API ──────────────────────────────────────────────────

  /// Enqueue outbound events and return tickets keyed by recipient address.
  ///
  /// When [eventId] is supplied, it is used as the wire envelope id for
  /// the send. Multi-recipient reuse requires the catalogue's explicit
  /// recipientScopedId capability and a capable store; see
  /// [OutboundPipe.enqueue] for the full contract.
  Future<Map<String, SendTicket>> send({
    required EventType type,
    required Map<String, dynamic> payload,
    required List<String> recipients,
    SendOptions options = SendOptions.defaults,
    Map<String, dynamic> metadata = const {},
    String? eventId,
  }) {
    return _outbound.enqueue(type: type, payload: payload, recipients: recipients, options: options, metadata: metadata, eventId: eventId);
  }

  /// Force an immediate batch flush.
  Future<void> flush() => _outbound.flush();

  /// Generate a wire-compatible event id using the pipe's internal id
  /// scheme. Useful for callers that need to know the id before [send].
  Future<String> generateEventId() => _outbound.generateEventId();

  // ── Inbound API ───────────────────────────────────────────────────

  /// Subscribe to inbound events on [channel], optionally filtered to [types].
  Stream<Envelope> on(EventChannel channel, {Set<EventType>? types}) {
    return _inbound.subscribe(channel, types: types);
  }

  /// Force-process pending inbound queue entries.
  ///
  /// Returns the number of entries picked up by this pass (PRD-224 — a
  /// concurrent internal pass no longer makes this a silent no-op; the call
  /// waits for it and then runs its own pass). That is also 0 when the store
  /// cannot be written just then: the entries wait for the next pass.
  Future<int> processInbound() => _inbound.processQueue();

  /// PRD-125 §9.2.1 — Force a best-effort catch-up fetch via
  /// the registered `FetchInboundTransport` (when configured).
  ///
  /// Handles the case in PRD-125 §1.4 where the iOS
  /// realtime transport reports a stale `connected` state while the
  /// underlying WebSocket has been suspended by the OS. Auto-triggers
  /// in [InboundPipe.start] and [InboundPipe.processQueue] depend on
  /// the realtime transport flipping false → true; this method does
  /// not.
  ///
  /// Calls before a request is sent share its result. Calls after it is
  /// sent share one following fetch. Each call returns its fetch's emitted
  /// envelope count. A caller joining pending work waits at most ten seconds
  /// and returns 0 if its wait expires, even if the fetch is still running.
  Future<int> drainPending({Duration timeout = const Duration(seconds: 5)}) => _inbound.drainPending(timeout: timeout);

  /// PRD-245 — force the realtime inbound transport through a full
  /// disconnect/connect cycle, **ignoring `isConnected`**, then catch up over
  /// HTTP.
  ///
  /// For hosts that observe a system event which invalidates the socket but
  /// leaves the client's own flags untouched — desktop resume-from-suspend
  /// being the case this was added for. [drainPending] alone recovers what the
  /// server already holds, but leaves a dead-but-`connected` socket in place, so
  /// the NEXT message is stranded too; this heals the socket and drains.
  ///
  /// Best-effort and non-throwing at the [InboundPipe] layer: a reconnect that
  /// fails is logged, and the heartbeat ladder still owns recovery afterwards.
  Future<void> forceRealtimeReconnect({String reason = 'host-request'}) => _inbound.forceRealtimeReconnect(reason: reason);

  CommPipeConnectionState get connectionState => _connectionState;

  Stream<CommPipeConnectionState> onConnectionState() => _connectionStates.stream;

  /// Resolves once the inbound transport confirms its subscription, or throws after
  /// [timeout].
  ///
  /// AM-2324 — the failure branch consults the transport's live
  /// `isConnected` before flipping the pipe to `failed`. A waiter can lose
  /// its race with the connection and time out even after the transport
  /// has connected and subscribed. Recording `failed` for a socket that is
  /// demonstrably up made the next `start()` guard re-run against a live
  /// pipe and reported a fake outage to every observer of [onConnectionState].
  /// This recovery fallback still accepts the live socket after a failed
  /// waiter. The normal path awaits subscription even when socket lifecycle
  /// events already reported `connected`, so callers cannot send their first
  /// batch before the receive channel is ready.
  Future<void> waitForConnection({Duration timeout = const Duration(seconds: 10)}) async {
    if (_connectionState != CommPipeConnectionState.connected && !_inbound.isConnected) {
      _setConnectionState(CommPipeConnectionState.connecting);
    }
    try {
      await _inbound.waitForConnection(timeout: timeout);
      _setConnectionState(CommPipeConnectionState.connected);
    } catch (error) {
      if (_inbound.isConnected) {
        config.inboundOnLog?.call(
          LogLevel.warn,
          'waitForConnection: waiter failed (${error.runtimeType}) but the inbound transport reports connected — '
          'treating as connected, not failed (AM-2324)',
        );
        _setConnectionState(CommPipeConnectionState.connected);
        return;
      }
      _setConnectionState(CommPipeConnectionState.failed);
      rethrow;
    }
  }

  // ── Status API ────────────────────────────────────────────────────

  /// Stream of all outbound status transitions.
  Stream<StatusChangeEvent> onStatusChange() => _statusTracker.changes;

  /// Retrieve the [SendTicket] for [eventId] if still tracked.
  SendTicket? getTicket(String eventId) => _statusTracker.getTicket(eventId);

  /// Recipient-specific tracking for a shared wire UUID. Recovery reads
  /// persisted DATA only; it neither enqueues nor re-encodes anything.
  SendTicket? getRecipientTicket(String eventId, String recipientAddr) => _statusTracker.getRecipientTicket(eventId, recipientAddr);
  Future<SendTicket?> restoreRecipientTicket(String eventId, String recipientAddr) =>
      _outbound.restoreRecipientTicket(eventId, recipientAddr);
  bool cancelRecipient(String eventId, String recipientAddr) => _statusTracker.cancelRecipient(eventId, recipientAddr);

  /// Cancel a queued outbound event by [eventId].
  ///
  /// Returns `true` when cancellation succeeded.
  bool cancel(String eventId) => _statusTracker.cancel(eventId);

  /// Cancel every still-queued outbound event whose metadata holds
  /// [metadataKey] equal to [metadataValue].
  ///
  /// Survives a restart: the queue is matched in the store, not against
  /// in-memory tickets. The request of an event already in flight goes on and
  /// is not counted; when it does not succeed, the event is not sent again.
  ///
  /// Returns the number of cancelled events.
  Future<int> cancelPendingByMetadata(String metadataKey, String metadataValue) =>
      _outbound.cancelPendingByMetadata(metadataKey, metadataValue);

  /// Notify the pipe that the peer delivered [eventId].
  void markDelivered(String eventId, {String? recipientAddr}) {
    unawaited(_outbound.onDelivered(eventId, recipientAddr: recipientAddr));
  }

  /// Release all resources.
  void dispose() {
    unawaited(_inboundConnectionSub?.cancel());
    _inboundConnectionSub = null;
    _inbound.dispose();
    _outbound.dispose();
    _statusTracker.dispose();
    if (!_connectionStreamClosed) {
      _connectionStreamClosed = true;
      _connectionStates.close();
    }
  }

  void _setConnectionState(CommPipeConnectionState state) {
    if (_connectionState == state) return;
    final CommPipeConnectionState previous = _connectionState;
    _connectionState = state;
    config.inboundOnLog?.call(LogLevel.info, 'connection state: $previous → $state');
    if (_connectionStreamClosed) return;
    _connectionStates.add(state);
  }

  void _onInboundConnectionEvent(InboundTransportConnectionState event) {
    switch (event) {
      case InboundTransportConnectionState.connecting:
        // Surface a `connecting` transition only when we are not
        // already connected — during recovery from a `disconnected`
        // state the reconnect controller emits `connecting` to mark
        // the start of a retry attempt. When already `connected`,
        // ignore (the stream may emit `connecting` before `connected`
        // on the very first cycle and we want a single transition).
        if (_connectionState != CommPipeConnectionState.connected) {
          _setConnectionState(CommPipeConnectionState.connecting);
        }
        break;
      case InboundTransportConnectionState.connected:
        _setConnectionState(CommPipeConnectionState.connected);
        break;
      case InboundTransportConnectionState.disconnected:
        // Only flip to `disconnected` when the previous state was
        // `connected` — a stream that emits a stale `disconnected`
        // before we ever connected (e.g. early lifecycle noise) must
        // not flip a freshly-constructed pipe out of its `idle`
        // state. PRD-CP-41 §A5 still owns the stop()/shutdown()
        // semantics.
        if (_connectionState == CommPipeConnectionState.connected || _connectionState == CommPipeConnectionState.connecting) {
          _setConnectionState(CommPipeConnectionState.disconnected);
        }
        break;
    }
  }
}
