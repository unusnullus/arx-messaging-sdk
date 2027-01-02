/// Unified secure messaging facade for ARX Messenger.
///
/// Application code imports ONLY this barrel. Everything else
/// (CommPipe, signal_crypto, adapters) is internal to this package.
library;

// Public interface
export 'src/secure_messenger.dart';
export 'src/post_quantum_key_lifecycle.dart';
export 'src/adapters/crypto_registration_adapter.dart' show kRegistrationKyberLastResortField;
export 'src/secure_messenger_factory.dart';
export 'src/lightweight_secure_messenger.dart';
export 'src/secure_file_decryptor.dart';

// DI
export 'src/di/secure_messenger_di.dart';

// App-facing types
export 'src/types/file_encryption_result.dart';
export 'src/types/secure_channel_event.dart';
export 'src/types/secure_messenger_config.dart';
export 'src/types/secure_messenger_suspend_outcome.dart';
export 'src/types/signal_event_types.dart';

// Per-component logging configuration
export 'src/logging/component_log_config.dart';
export 'src/logging/secure_messenger_log_config.dart';

// Default console logging (level filter + stdout) — same idea as comm_pipe pipe_factory
export 'src/logging/messenger_console_log.dart';
export 'src/logging/stdout_long_write.dart';
export 'src/unanswered_session_restart.dart';

// Unified logging types (shared by comm_pipe, signal_crypto, and this package)
export 'package:pipe_log/pipe_log.dart';

// Crypto facade types
export 'package:signal_crypto/signal_crypto.dart' show SignalProtocolStore, EncryptionPolicy;

// The platform file cipher the app may inject (AM-3384)
export 'package:signal_crypto/signal_crypto.dart' show NativeFileCipher, NativeFileCipherException, NativeFileCipherAuthenticationException;

// Peer identity verification (AM-5073, AM-5074)
export 'package:signal_crypto/signal_crypto.dart'
    show
        IdentityChangeDecisions,
        PeerDeviceBinding,
        PeerIdentityDecision,
        PeerIdentityDeferredException,
        PeerIdentityException,
        PeerIdentityRefusedException,
        PeerIdentityReplacement,
        PeerIdentityRequest,
        PeerIdentitySource,
        PeerIdentityVerifier;

// A peer that cannot do post-quantum session setup yet (AM-5076)
export 'package:signal_crypto/signal_types.dart' show MissingKyberPreKeyException, SignalProtocolAddress;

// Persistence types exposed for one-time data migration (SignalKeysMigrator in lib/)
export 'package:signal_crypto/signal_crypto.dart'
    show
        SignalKeyDatabase,
        SignalKeyCipher,
        SignalKeyStoreException,
        SignalKeyStoreFailure,
        SignalKeyStoreKind,
        SignalKeyStorePaths,
        SignalStoreMigrator,
        SignalStoreMigrationResult,
        SignalStoreMigrationStep,
        SignalStoreLease,
        CypherKeyDao,
        CypherKeyEntity,
        CypherKeyType,
        LegacySignalImportException,
        LegacySignalImportFailure;

// Re-exports from comm_pipe (so app never imports comm_pipe directly)
export 'package:comm_pipe/comm_pipe.dart'
    show
        BatchResult,
        CheckedInboundQueueSettlement,
        CommPipeConnectionState,
        CommPipeSuspendOutcome,
        DecodedInboundParking,
        KeptInboundRetry,
        // LogLevel and LogFn are re-exported from pipe_log above
        Envelope,
        EventAck,
        EventChannel,
        EventSource,
        EventStatus,
        EventStore,
        EventStoreSqlite,
        HeldInboundStore,
        EventType,
        EventTypeRegistry,
        HttpBatchOutboundTransport,
        HttpBatchOutboundTransportConfig,
        HttpBatchPostResponse,
        InboundEntry,
        InboundEntryStatus,
        InboundQueueSettlementFailed,
        InboundQueueSettlementResult,
        InboundTransport,
        InboundTransportConnectionState,
        OutboundEntry,
        OutboundEnvelope,
        OutboundPipe,
        OutboundTransport,
        ParkedInboundWork,
        Priority,
        RawInboundEvent,
        RecipientResult,
        SendOptions,
        SendTicket,
        StatusChangeEvent;

// Opaque DTOs needed for DI wiring callbacks (fetchPreKeys / uploadPreKeys)
export 'package:signal_crypto/signal_crypto_lifecycle.dart'
    show RemotePreKeyData, PreKeyBatchPayload, OneTimePreKeyEntry, KyberPreKeyEntry, SignedPreKeyRotationPayload;
