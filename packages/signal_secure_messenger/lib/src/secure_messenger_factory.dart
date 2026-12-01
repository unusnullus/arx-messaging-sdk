import 'dart:async';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/signal_crypto_codec.dart';
import 'package:signal_crypto/signal_crypto_lifecycle.dart';

import 'adapters/api_prekey_provider.dart';
import 'adapters/crypto_event_adapter.dart';
import 'adapters/crypto_payload_adapter.dart';
import 'adapters/crypto_prekey_adapter.dart';
import 'adapters/crypto_registration_adapter.dart';
import 'adapters/crypto_session_adapter.dart';
import 'adapters/file_encryption_service_impl.dart';
import 'adapters/signal_event_codec.dart';
import 'logging/secure_messenger_log_config.dart';
import 'secure_messenger.dart';
import 'secure_messenger_impl.dart';
import 'lightweight_secure_messenger.dart';
import 'lightweight_secure_messenger_impl.dart';
import 'types/secure_messenger_config.dart';
import 'types/signal_event_types.dart';

/// Builds a fully-wired [SecureMessenger] instance.
///
/// The app provides transport implementations, the protocol store,
/// and HTTP callbacks for pre-key operations. Everything else
/// (CommPipe, codecs, Signal sessions, adapters) is constructed
/// internally.
///
/// **Logging:** configure via [SecureMessengerConfig.logConfig] with
/// per-component [ComponentLogConfig] slots.
class SecureMessengerFactory {
  /// Build a [SecureMessenger] from app-provided dependencies.
  ///
  /// [fetchPreKeys] fetches a peer's pre-key bundle from the server.
  /// [uploadPreKeys] uploads a generated pre-key batch to the server.
  /// Both are app-provided HTTP callbacks — the package has zero
  /// knowledge of Dio, URLs, or server API schemas.
  static Future<SecureMessenger> create({
    required EventTypeRegistry appEventTypeRegistry,
    required InboundTransport inboundTransport,
    required OutboundTransport outboundTransport,
    required EventStore eventStore,
    required SignalProtocolStore protocolStore,
    required Future<RemotePreKeyData> Function(String peerId) fetchPreKeys,
    required Future<void> Function(PreKeyBatchPayload batch) uploadPreKeys,
    FetchInboundTransport? fetchInboundTransport,
    EncryptionPolicy? encryptionPolicy,
    SignalSenderKeyStore? senderKeyStore,
    NativeFileCipher? nativeFileCipher,
    SecureMessengerConfig config = const SecureMessengerConfig(),
  }) async {
    // AM-1809 — start loading the Rust Signal library now, so the first
    // message does not pay for it and synchronous signature verification runs
    // in Rust. Not awaited and not fatal here: every engine operation awaits
    // the same load and reports its failure where it matters.
    unawaited(RustSignalEngine.ensureInitialized().catchError((Object _) {}));

    // Merge crypto-internal event types into the registry the host app supplied.
    final EventTypeRegistry mergedRegistry = EventTypeRegistry(<EventType>[...appEventTypeRegistry.values, ...SignalEventTypes.values]);

    final EncryptionPolicy effectivePolicy =
        encryptionPolicy ??
        EncryptionPolicy(
          plaintextEventTypes: <String>{
            for (final EventType t in mergedRegistry.values)
              if (!t.encrypt) t.wireValue,
          },
        );

    final SecureMessengerLogConfig log = config.logConfig;

    // ── Resolve per-component log callbacks ──────────────────────
    final LogFn? codecLog = log.codec?.resolve();
    final LogFn? encryptionLog = log.encryption?.resolve();
    final LogFn? decryptionLog = log.decryption?.resolve();
    final LogFn? keyManagerLog = log.keyManager?.resolve();
    final LogFn? registrationLog = log.registration?.resolve();
    final LogFn? preKeysLog = log.preKeys?.resolve();
    final LogFn? sessionLog = log.session?.resolve();
    final LogFn? fileCryptoLog = log.fileCrypto?.resolve();
    final LogFn? messengerLog = log.messenger?.resolve();
    final LogFn? inboundLog = log.commPipeInbound?.resolve();
    final LogFn? heartbeatLog = log.commPipeHeartbeat?.resolve();

    final SignalCryptoEventStreamImpl eventStream = SignalCryptoEventStreamImpl(onLog: sessionLog);

    // ── Signal codec (encode/decode pipeline) ──────────────────
    final ApiPreKeyProvider preKeyProvider = ApiPreKeyProvider(fetchRemotePreKeys: fetchPreKeys);

    // PRD-154 — wire the group Sender Key services into the codec when a
    // sender-key store is supplied; pairwise (1:1) paths are unaffected either
    // way. Mirrors [SecureMessengerDI.register]'s db-path branch so a
    // factory-built messenger can also encode/decode group messages.
    final GroupEncryptionService? groupEncryptionService = senderKeyStore == null
        ? null
        : GroupEncryptionService(senderKeyStore: senderKeyStore, onLog: encryptionLog);
    final GroupDecryptionService? groupDecryptionService = senderKeyStore == null
        ? null
        : GroupDecryptionService(senderKeyStore: senderKeyStore, onLog: decryptionLog);
    final SkdmService? skdmService = senderKeyStore == null ? null : SkdmService(senderKeyStore: senderKeyStore, onLog: keyManagerLog);

    final SignalCodec signalCodec = SignalCodec(
      encryptionService: SignalEncryptionService(protocolStore: protocolStore, onLog: encryptionLog),
      decryptionService: SignalDecryptionService(protocolStore: protocolStore, eventSink: eventStream, onLog: decryptionLog),
      compressionService: CompressionService(),
      preKeyProvider: preKeyProvider,
      encryptionPolicy: effectivePolicy,
      eventSink: eventStream,
      sessionService: SignalSessionService(protocolStore: protocolStore, onLog: sessionLog),
      groupEncryptionService: groupEncryptionService,
      groupDecryptionService: groupDecryptionService,
      skdmService: skdmService,
      bundleBuilder: PreKeyBundleBuilder(onLog: sessionLog, initiatePqxdh: config.postQuantumEnabled),
      onLog: codecLog,
      acceptUncompressedPayloads: config.acceptUncompressedPayloads,
    );

    // ── CommPipe (transport layer) ─────────────────────────────
    final SignalEventCodec codec = SignalEventCodec(codec: signalCodec);
    final CommPipe commPipe = CommPipe(
      registry: mergedRegistry,
      config: CommPipeConfig(
        batchIntervalMs: config.batchIntervalMs,
        batchMaxSize: config.batchMaxSize,
        defaultCodec: codec,
        inboundOnLog: inboundLog,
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
      store: eventStore,
      transports: TransportBundle(inbound: inboundTransport, outbound: outboundTransport, fetch: fetchInboundTransport),
    );

    // ── Crypto adapters ────────────────────────────────────────
    final SignalCryptoKeyManager keyManager = SignalCryptoKeyManager(
      keyGenerator: SignalKeyGenerator(),
      protocolStore: protocolStore,
      onLog: keyManagerLog,
      kyberEnabled: config.postQuantumEnabled,
    );

    final CryptoRegistrationAdapter registration = CryptoRegistrationAdapter(keyManager: keyManager, onLog: registrationLog);
    final CryptoPreKeyAdapter preKeys = CryptoPreKeyAdapter(keyManager: keyManager, uploadPreKeys: uploadPreKeys, onLog: preKeysLog);
    final CryptoSessionAdapter session = CryptoSessionAdapter(codec: signalCodec, onLog: sessionLog);
    final CryptoEventAdapter events = CryptoEventAdapter(cryptoEventStream: eventStream);

    final FileEncryptionServiceImpl fileEncryption = FileEncryptionServiceImpl(
      fileCrypto: SignalFileCryptoService(
        symmetric: AesGcmEncryptionService(onLog: fileCryptoLog, nativeCipher: nativeFileCipher),
        onLog: fileCryptoLog,
      ),
      onLog: fileCryptoLog,
    );

    final CryptoPayloadAdapter payload = CryptoPayloadAdapter(codec: signalCodec);

    return SecureMessengerImpl(
      commPipe: commPipe,
      registration: registration,
      preKeys: preKeys,
      session: session,
      events: events,
      payload: payload,
      fileEncryption: fileEncryption,
      onLog: messengerLog,
    );
  }

  /// Build a [LightweightSecureMessenger] for notification previews.
  static Future<LightweightSecureMessenger> createLightweight({
    required EventTypeRegistry appEventTypeRegistry,
    required SingleEventFetcher singleEventFetcher,
    required SignalProtocolStore protocolStore,
    SignalSenderKeyStore? senderKeyStore,
    required Future<RemotePreKeyData> Function(String peerId) fetchPreKeys,
    EncryptionPolicy? encryptionPolicy,
    Duration fetchTimeout = const Duration(seconds: 10),
    Duration decodeTimeout = const Duration(seconds: 12),
    SecureMessengerLogConfig logConfig = const SecureMessengerLogConfig(),
    Future<void> Function()? onDispose,
  }) async {
    // AM-1809 — start loading the Rust Signal library now, so the first
    // message does not pay for it and synchronous signature verification runs
    // in Rust. Not awaited and not fatal here: every engine operation awaits
    // the same load and reports its failure where it matters.
    unawaited(RustSignalEngine.ensureInitialized().catchError((Object _) {}));

    final EventTypeRegistry mergedRegistry = EventTypeRegistry(<EventType>[...appEventTypeRegistry.values, ...SignalEventTypes.values]);
    final EncryptionPolicy effectivePolicy =
        encryptionPolicy ??
        EncryptionPolicy(
          plaintextEventTypes: <String>{
            for (final EventType t in mergedRegistry.values)
              if (!t.encrypt) t.wireValue,
          },
        );

    return LightweightSecureMessengerImpl(
      registry: mergedRegistry,
      singleEventFetcher: singleEventFetcher,
      protocolStore: protocolStore,
      senderKeyStore: senderKeyStore,
      fetchPreKeys: fetchPreKeys,
      encryptionPolicy: effectivePolicy,
      fetchTimeout: fetchTimeout,
      decodeTimeout: decodeTimeout,
      logConfig: logConfig,
      onDispose: onDispose,
    );
  }
}
