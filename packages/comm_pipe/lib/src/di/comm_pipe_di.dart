import 'package:comm_pipe/comm_pipe_core.dart';
import 'package:get_it/get_it.dart';

/// Registers all [CommPipe] components as singletons in a [GetIt] container.
///
/// The integrating layer must build an [EventTypeRegistry] containing
/// every event type the app will ever send or receive (the registry
/// always force-includes [EventType.commPipeAck] regardless).
///
/// ```dart
/// CommPipeDI.register(
///   appLocator,
///   store: appLocator<SqliteEventStore>(),
///   inboundTransport: appLocator<PusherInboundTransport>(),
///   outboundTransport: appLocator<HttpBatchOutbound>(),
///   clock: appLocator<Clock>(),
///   registry: kAppEventTypeRegistry,
/// );
///
/// final pipe = appLocator<CommPipe>();
/// ```
abstract final class CommPipeDI {
  static void register(
    GetIt locator, {
    required EventStore store,
    required InboundTransport inboundTransport,
    required OutboundTransport outboundTransport,
    required Clock clock,
    required EventTypeRegistry registry,
    FetchInboundTransport? fetchInboundTransport,
    CommPipeConfig config = const CommPipeConfig(),
  }) {
    final CodecRegistry codecRegistry = CodecRegistry(defaultCodec: config.defaultCodec);
    locator.registerSingleton<CodecRegistry>(codecRegistry);

    // Wire base64 wrappers for every type that opted into b64encode.
    // The registry is the single source of truth — we no longer
    // hardcode the `userDrivenEncrypted` set inside comm_pipe.
    final Set<EventType> b64Types = registry.values.where((EventType t) => t.b64encode).toSet();
    if (b64Types.isNotEmpty) {
      codecRegistry.registerAll(b64Types, Base64WrapperCodec(inner: codecRegistry.defaultCodec));
    }

    // commPipeAck is a transport-level receipt with a fixed schema
    // ({acknowledgedEventUuids: [...]}). It must travel as plain JSON on
    // the wire so the server / peer can read it without going through
    // any encryption / wrapping pipeline. Registered explicitly here so
    // an app cannot accidentally override it.
    codecRegistry.register(EventType.commPipeAck, const PassthroughCodec());

    // PRD-CP-43 — the heartbeat envelope is plaintext minimal JSON. Like
    // commPipeAck it must bypass the encryption pipeline; registered
    // explicitly so an app cannot override it.
    codecRegistry.register(EventType.commPipeHeartbeat, const PassthroughCodec());

    locator.registerSingleton<EventTypeRegistry>(registry);
    locator.registerSingleton<StatusTracker>(StatusTracker());
    locator.registerSingleton<Dispatcher>(Dispatcher());
    locator.registerSingleton<Clock>(clock);

    final BatchConfig batchConfig = BatchConfig.checked(
      maxBatchSize: config.batchMaxSize,
      retryCooldown: config.retryCooldown,
      maxAttempts: config.retryPolicy.maxAttempts,
    );

    locator.registerSingleton<Batcher>(Batcher(store: store, config: batchConfig));

    locator.registerSingleton<OutboundPipe>(
      OutboundPipe(
        store: store,
        transport: outboundTransport,
        codecs: locator<CodecRegistry>(),
        statusTracker: locator<StatusTracker>(),
        registry: registry,
        batchConfig: batchConfig,
        batchInterval: Duration(milliseconds: config.batchIntervalMs),
        // AM-3011 — the TTL sweep's kill switch. Zero or negative disables it.
        submittedRetention: config.submittedRetention,
        clock: clock,
        onLog: config.outboundOnLog,
        acquireEncodeLease: config.acquireEncodeLease,
        settleEncoded: config.settleEncoded,
      ),
    );

    locator.registerSingleton<InboundPipe>(
      InboundPipe(
        transport: inboundTransport,
        fetchTransport: fetchInboundTransport,
        store: store,
        codecs: locator<CodecRegistry>(),
        dispatcher: locator<Dispatcher>(),
        ackOutbound: locator<OutboundPipe>(),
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
      ),
    );

    locator.registerSingleton<CommPipe>(
      CommPipe.fromComponents(
        config: config,
        codecs: locator<CodecRegistry>(),
        statusTracker: locator<StatusTracker>(),
        outbound: locator<OutboundPipe>(),
        inbound: locator<InboundPipe>(),
        dispatcher: locator<Dispatcher>(),
        // AM-2585 (PRD-292) — this was missing, and it is the DI path the app
        // actually takes (`SecureMessengerDI`); the `CommPipe(...)` factory
        // passes it, which is why the omission never showed up in a test.
        //
        // `store` is required by `register` and reaches `Batcher`,
        // `OutboundPipe` and `InboundPipe` — so events were stored and read
        // correctly and nothing looked wrong. What a null `_store` silently
        // disabled is every WAL-reclaim path the pipe owns:
        // `quiesceForSuspend` checkpointed nothing, `configureAutoReclaim`
        // was a no-op on both edges, `reclaimWal` was dead entirely, and
        // `shutdown` never closed the store.
        //
        // Observed: the event-store `-wal` at 23 MB against a 4 KB main
        // database, still growing, on an App Group file the NSE also opens —
        // and `commPipeCheckpointed: false` in every suspend beacon we have.
        store: store,
      ),
    );
  }
}
