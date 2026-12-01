import 'dart:async';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:get_it/get_it.dart';
import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/signal_crypto_codec.dart';
import 'package:signal_crypto/signal_crypto_lifecycle.dart';

import '../adapters/api_prekey_provider.dart';
import '../adapters/crypto_event_adapter.dart';
import '../adapters/crypto_payload_adapter.dart';
import '../adapters/crypto_prekey_adapter.dart';
import '../adapters/crypto_registration_adapter.dart';
import '../adapters/crypto_session_adapter.dart';
import '../adapters/file_encryption_service_impl.dart';
import '../adapters/signal_event_codec.dart';
import '../logging/secure_messenger_log_config.dart';
import '../secure_messenger.dart';
import '../secure_messenger_impl.dart';
import '../types/secure_messenger_config.dart';
import '../types/signal_event_types.dart';

/// Registers a fully-wired [SecureMessenger] singleton in a [GetIt] container.
///
/// Constructs all signal_crypto, CommPipe, and adapter components directly
/// (does not delegate to [SignalCryptoDI]) so that per-component logging
/// callbacks from [SecureMessengerConfig.logConfig] can be threaded to each
/// component individually.
///
/// **Protocol store:** provide either [protocolStore] (custom implementation)
/// or [protocolStoreDbPath] (path to a dedicated SQLite file; the package
/// creates a [SignalKeyDatabase] + [SqliteProtocolStore] automatically).
/// When using [protocolStoreDbPath] also supply [localRegistrationId].
///
/// ```dart
/// await SecureMessengerDI.register(
///   appLocator,
///   inboundTransport: pusherTransport,
///   outboundTransport: httpBatchTransport,
///   eventStoreDbPath: '$appDocDir/comm_pipe_events.db',
///   protocolStoreDbPath: '$appDocDir/signal_keys.db',
///   localRegistrationId: crc32OfPublicAddress,
///   fetchPreKeys: preKeyClient.fetchPreKeys,
///   uploadPreKeys: preKeyClient.uploadPreKeys,
/// );
///
/// final messenger = appLocator<SecureMessenger>();
/// ```
abstract final class SecureMessengerDI {
  static Future<void> register(
    GetIt locator, {
    required EventTypeRegistry appEventTypeRegistry,
    required InboundTransport inboundTransport,
    required OutboundTransport outboundTransport,
    required Future<RemotePreKeyData> Function(String peerId) fetchPreKeys,
    required Future<void> Function(PreKeyBatchPayload batch) uploadPreKeys,
    FetchInboundTransport? fetchInboundTransport,
    SignalProtocolStore? protocolStore,
    String? protocolStoreDbPath,
    int localRegistrationId = 0,
    EventStore? eventStore,
    String? eventStoreDbPath,
    bool eventStoreCheckpointOnOpen = false,
    Future<void> Function()? eventStoreOnWriteBegin,
    Future<void> Function()? eventStoreOnWriteEnd,
    EncryptionPolicy? encryptionPolicy,
    Clock? clock,
    NativeFileCipher? nativeFileCipher,
    SecureMessengerConfig config = const SecureMessengerConfig(),
  }) async {
    // AM-1809 — start loading the Rust Signal library now, so the first
    // message does not pay for it and synchronous signature verification runs
    // in Rust. Not awaited and not fatal here: every engine operation awaits
    // the same load and reports its failure where it matters.
    unawaited(RustSignalEngine.ensureInitialized().catchError((Object _) {}));

    assert(eventStore != null || eventStoreDbPath != null, 'Provide either eventStore or eventStoreDbPath');
    assert(protocolStore != null || protocolStoreDbPath != null, 'Provide either protocolStore or protocolStoreDbPath');

    // The integrating app may supply a network-corrected clock so a skewed
    // device wall-clock does not leak into outbound wire-envelope timestamps
    // (the recipient trusts the envelope timestamp verbatim). Defaults to the
    // raw system clock when the host does not care about skew correction.
    final Clock resolvedClock = clock ?? SystemClock();

    // Merge crypto-internal event types (signal pre-key bookkeeping) into
    // the app-supplied registry so comm_pipe sees the full catalogue.
    // CommPipeDI.register() owns the GetIt lifetime of the registry — we
    // only build the merged value here and hand it down.
    final EventTypeRegistry mergedRegistry = EventTypeRegistry(<EventType>[...appEventTypeRegistry.values, ...SignalEventTypes.values]);

    final SecureMessengerLogConfig log = config.logConfig;

    // ── Resolve per-component log callbacks ─────────────────────
    final LogFn? codecLog = log.codec?.resolve();
    final LogFn? encryptionLog = log.encryption?.resolve();
    final LogFn? decryptionLog = log.decryption?.resolve();
    final LogFn? keyManagerLog = log.keyManager?.resolve();
    final LogFn? keyDatabaseLog = log.keyDatabase?.resolve();
    final LogFn? registrationLog = log.registration?.resolve();
    final LogFn? preKeysLog = log.preKeys?.resolve();
    final LogFn? sessionLog = log.session?.resolve();
    final LogFn? fileCryptoLog = log.fileCrypto?.resolve();
    final LogFn? messengerLog = log.messenger?.resolve();
    final LogFn? inboundLog = log.commPipeInbound?.resolve();
    final LogFn? outboundLog = log.commPipeOutbound?.resolve();
    final LogFn? eventStoreLog = log.eventStore?.resolve();
    final LogFn? heartbeatLog = log.commPipeHeartbeat?.resolve();

    // ── Event store ─────────────────────────────────────────────
    final EventStore resolvedStore =
        eventStore ??
        await EventStoreSqlite.open(
          dbPath: eventStoreDbPath!,
          registry: mergedRegistry,
          clock: resolvedClock,
          onLog: eventStoreLog,
          checkpointOnOpen: eventStoreCheckpointOnOpen,
          onWriteBegin: eventStoreOnWriteBegin,
          onWriteEnd: eventStoreOnWriteEnd,
          encryptionKey: config.databaseEncryptionKey,
        );

    // ── Protocol store ──────────────────────────────────────────
    final SignalProtocolStore resolvedProtocolStore;
    // PRD-154 — group Sender Key store, sharing the same CypherKey database as
    // the pairwise stores. Only available on the db-path branch (a custom
    // [protocolStore] has no dao); when absent the codec is built without group
    // services and its group methods throw a clear StateError.
    SignalSenderKeyStore? senderKeyStore;
    Future<void> Function()? wipeProtocolStore;
    if (protocolStore != null) {
      resolvedProtocolStore = protocolStore;
    } else {
      final SignalKeyDatabase keyDb = await SignalKeyDatabase.open(
        protocolStoreDbPath!,
        onLog: keyDatabaseLog,
        encryptionKey: config.databaseEncryptionKey,
      );
      resolvedProtocolStore = SqliteProtocolStore(
        dao: keyDb.dao,
        localRegistrationId: localRegistrationId,
        identityOnLog: keyManagerLog,
        preKeyOnLog: keyManagerLog,
        signedPreKeyOnLog: keyManagerLog,
        sessionOnLog: sessionLog,
      );
      senderKeyStore = SqliteSenderKeyStore(dao: keyDb.dao, onLog: keyManagerLog);
      wipeProtocolStore = keyDb.dao.deleteAll;
    }

    final EncryptionPolicy effectivePolicy =
        encryptionPolicy ??
        EncryptionPolicy(
          plaintextEventTypes: <String>{
            for (final EventType t in mergedRegistry.values)
              if (!t.encrypt) t.wireValue,
          },
        );

    // PRD-268 — expose the resolved protocol store so host code can reach the
    // Signal **identity** keys it already holds (the local `IdentityKeyPair` for
    // signing an owner statement, and a peer device's `IdentityKey` for
    // verifying one) without opening a second `signal_keys.db` handle — the
    // extra-open-handle shape behind the iOS `0xdead10cc` suspend crashes.
    // Registration only; nothing here changes how the messenger itself behaves.
    if (!locator.isRegistered<SignalProtocolStore>()) {
      locator.registerSingleton<SignalProtocolStore>(resolvedProtocolStore);
    }

    // ── Signal crypto components (built directly) ───────────────
    final SignalCryptoEventStreamImpl eventStream = SignalCryptoEventStreamImpl(onLog: sessionLog);
    locator.registerSingleton<CryptoEventStream>(eventStream);

    final ApiPreKeyProvider preKeyProvider = ApiPreKeyProvider(fetchRemotePreKeys: fetchPreKeys);

    // PRD-154 — wire the group Sender Key services into the codec when a
    // sender-key store is available (db-path branch). Pairwise paths above are
    // unaffected.
    GroupEncryptionService? groupEncryptionService;
    GroupDecryptionService? groupDecryptionService;
    SkdmService? skdmService;
    if (senderKeyStore != null) {
      groupEncryptionService = GroupEncryptionService(senderKeyStore: senderKeyStore, onLog: encryptionLog);
      groupDecryptionService = GroupDecryptionService(senderKeyStore: senderKeyStore, onLog: decryptionLog);
      skdmService = SkdmService(senderKeyStore: senderKeyStore, onLog: keyManagerLog);
    }

    final SignalCodec signalCodec = SignalCodec(
      encryptionService: SignalEncryptionService(protocolStore: resolvedProtocolStore, onLog: encryptionLog),
      decryptionService: SignalDecryptionService(protocolStore: resolvedProtocolStore, eventSink: eventStream, onLog: decryptionLog),
      compressionService: CompressionService(),
      preKeyProvider: preKeyProvider,
      encryptionPolicy: effectivePolicy,
      eventSink: eventStream,
      sessionService: SignalSessionService(protocolStore: resolvedProtocolStore, onLog: sessionLog),
      groupEncryptionService: groupEncryptionService,
      groupDecryptionService: groupDecryptionService,
      skdmService: skdmService,
      bundleBuilder: PreKeyBundleBuilder(onLog: sessionLog, initiatePqxdh: config.postQuantumEnabled),
      onLog: codecLog,
      acceptUncompressedPayloads: config.acceptUncompressedPayloads,
    );
    locator.registerSingleton<SignalCodec>(signalCodec);

    final SignalCryptoKeyManager keyManager = SignalCryptoKeyManager(
      keyGenerator: SignalKeyGenerator(),
      protocolStore: resolvedProtocolStore,
      onLog: keyManagerLog,
      kyberEnabled: config.postQuantumEnabled,
    );
    locator.registerSingleton<CryptoKeyManager>(keyManager);

    // AM-3384 — the host's streaming platform cipher, when it has one; the
    // service self-tests it and keeps the Dart path for everything else.
    final SignalFileCryptoService fileCrypto = SignalFileCryptoService(
      symmetric: AesGcmEncryptionService(onLog: fileCryptoLog, nativeCipher: nativeFileCipher),
      onLog: fileCryptoLog,
    );
    locator.registerSingleton<FileCryptoService>(fileCrypto);

    // ── CommPipe (transport layer via CommPipeDI) ───────────────
    final SignalEventCodec codec = SignalEventCodec(codec: signalCodec);

    CommPipeDI.register(
      locator,
      registry: mergedRegistry,
      store: resolvedStore,
      inboundTransport: inboundTransport,
      outboundTransport: outboundTransport,
      fetchInboundTransport: fetchInboundTransport,
      clock: resolvedClock,
      config: CommPipeConfig(
        batchIntervalMs: config.batchIntervalMs,
        batchMaxSize: config.batchMaxSize,
        defaultCodec: codec,
        inboundOnLog: inboundLog,
        outboundOnLog: outboundLog,
        heartbeatOnLog: heartbeatLog,
        heartbeatEnabled: config.heartbeatEnabled,
        heartbeatInterval: config.heartbeatInterval,
        heartbeatReconnectMultiplier: config.heartbeatReconnectMultiplier,
        heartbeatSelfAddrProvider: config.heartbeatSelfAddrProvider,
        heartbeatIsNetworkAvailable: config.heartbeatIsNetworkAvailable,
        ackAfterDecode: config.ackAfterDecode,
        submittedRetention: config.submittedRetention,
        onQuarantined: config.onQuarantined,
        onFetchDrain: config.onFetchDrain,
        awaitInboundCommit: config.awaitInboundCommit,
        isDurableContent: config.isDurableContent,
        wasContentCommitted: config.wasContentCommitted,
        wasHandledElsewhere: config.wasHandledElsewhere,
        acquireDecodeLease: config.acquireDecodeLease,
      ),
    );

    final CommPipe commPipe = locator<CommPipe>();

    // ── Crypto adapters ─────────────────────────────────────────
    final CryptoRegistrationAdapter registration = CryptoRegistrationAdapter(keyManager: keyManager, onLog: registrationLog);
    final CryptoPreKeyAdapter preKeys = CryptoPreKeyAdapter(keyManager: keyManager, uploadPreKeys: uploadPreKeys, onLog: preKeysLog);
    final CryptoSessionAdapter session = CryptoSessionAdapter(codec: signalCodec, onLog: sessionLog);
    final CryptoEventAdapter events = CryptoEventAdapter(cryptoEventStream: eventStream);
    final CryptoPayloadAdapter payload = CryptoPayloadAdapter(codec: signalCodec);
    final FileEncryptionServiceImpl fileEncryption = FileEncryptionServiceImpl(fileCrypto: fileCrypto, onLog: fileCryptoLog);

    locator.registerSingleton<SecureMessenger>(
      SecureMessengerImpl(
        commPipe: commPipe,
        registration: registration,
        preKeys: preKeys,
        session: session,
        events: events,
        payload: payload,
        fileEncryption: fileEncryption,
        wipeProtocolStore: wipeProtocolStore,
        onLog: messengerLog,
        shouldResyncPreKeys: config.shouldResyncPreKeys,
        onPreKeyResyncComplete: config.onPreKeyResyncComplete,
      ),
    );
  }

  /// Unregisters all singletons that [register] created from [locator].
  ///
  /// Call this as part of a full stack shutdown before re-initialising with
  /// new credentials (e.g. after onboarding completes).
  ///
  /// Does NOT call [SecureMessenger.shutdown] — the caller is responsible for
  /// stopping the messenger gracefully before invoking this.
  static void unregisterAll(GetIt locator) {
    locator.unregister<SecureMessenger>();
    locator.unregister<EventTypeRegistry>();
    locator.unregister<CommPipe>();
    locator.unregister<InboundPipe>();
    locator.unregister<OutboundPipe>();
    locator.unregister<Batcher>();
    locator.unregister<Clock>();
    locator.unregister<Dispatcher>();
    locator.unregister<StatusTracker>();
    locator.unregister<CodecRegistry>();
    locator.unregister<FileCryptoService>();
    locator.unregister<CryptoKeyManager>();
    locator.unregister<SignalCodec>();
    locator.unregister<CryptoEventStream>();
  }
}
