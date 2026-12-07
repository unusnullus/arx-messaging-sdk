import 'package:comm_pipe/comm_pipe.dart';
import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/signal_crypto_codec.dart';
import 'package:signal_crypto/signal_crypto_lifecycle.dart';
import 'package:signal_crypto/signal_crypto_stores.dart';

import 'adapters/api_prekey_provider.dart';
import 'adapters/signal_event_codec.dart';
import 'lightweight_secure_messenger.dart';
import 'logging/secure_messenger_log_config.dart';

class LightweightSecureMessengerImpl implements LightweightSecureMessenger {
  final EventTypeRegistry _registry;
  final SingleEventFetcher _singleEventFetcher;
  final SignalProtocolStore _protocolStore;
  final Future<RemotePreKeyData> Function(String peerId) _fetchPreKeys;
  final EncryptionPolicy _encryptionPolicy;
  final Duration _fetchTimeout;
  final Duration _decodeTimeout;
  final SecureMessengerLogConfig _logConfig;
  final Future<void> Function()? _onDispose;

  bool _disposed = false;

  LightweightSecureMessengerImpl({
    required EventTypeRegistry registry,
    required SingleEventFetcher singleEventFetcher,
    required SignalProtocolStore protocolStore,
    required Future<RemotePreKeyData> Function(String peerId) fetchPreKeys,
    required EncryptionPolicy encryptionPolicy,
    required Duration fetchTimeout,
    required Duration decodeTimeout,
    required SecureMessengerLogConfig logConfig,
    Future<void> Function()? onDispose,
  }) : _registry = registry,
       _singleEventFetcher = singleEventFetcher,
       _protocolStore = protocolStore,
       _fetchPreKeys = fetchPreKeys,
       _encryptionPolicy = encryptionPolicy,
       _fetchTimeout = fetchTimeout,
       _decodeTimeout = decodeTimeout,
       _logConfig = logConfig,
       _onDispose = onDispose;

  @override
  Future<LightweightDecodeResult?> processInboundEventByUuid(String uuid) async {
    if (_disposed || uuid.isEmpty) {
      return null;
    }

    final RawInboundEvent? raw = await _singleEventFetcher.fetchSingle(uuid, timeout: _fetchTimeout);
    if (raw == null) {
      return null;
    }

    final EventType? type = _registry.fromWireValue(raw.name);
    if (type == null) {
      return null;
    }

    final BufferingProtocolStore overlay = BufferingProtocolStore(_protocolStore);
    final SignalCodec signalCodec = _buildSignalCodec(overlay);
    final SignalEventCodec signalEventCodec = SignalEventCodec(codec: signalCodec);
    final EventCodec eventCodec = type.b64encode ? Base64WrapperCodec(inner: signalEventCodec) : signalEventCodec;

    try {
      final Map<String, dynamic> decoded = await eventCodec.decode(raw.data, senderId: raw.senderAddr, type: type).timeout(_decodeTimeout);
      return LightweightDecodeResult(
        uuid: raw.id,
        type: type,
        senderAddr: raw.senderAddr,
        decodedPayload: decoded,
        timestamp: raw.timestamp,
      );
    } catch (_) {
      return null;
    }
  }

  SignalCodec _buildSignalCodec(SignalProtocolStore protocolStore) {
    final LogFn? codecLog = _logConfig.codec?.resolve();
    final LogFn? encryptionLog = _logConfig.encryption?.resolve();
    final LogFn? decryptionLog = _logConfig.decryption?.resolve();
    final LogFn? sessionLog = _logConfig.session?.resolve();
    final SignalCryptoEventStreamImpl eventStream = SignalCryptoEventStreamImpl(onLog: sessionLog);
    final ApiPreKeyProvider preKeyProvider = ApiPreKeyProvider(fetchRemotePreKeys: _fetchPreKeys);

    return SignalCodec(
      encryptionService: SignalEncryptionService(protocolStore: protocolStore, onLog: encryptionLog),
      decryptionService: SignalDecryptionService(
        protocolStore: protocolStore,
        eventSink: eventStream,
        onLog: decryptionLog,
        allowIdentityRotation: false,
      ),
      compressionService: CompressionService(),
      preKeyProvider: preKeyProvider,
      encryptionPolicy: _encryptionPolicy,
      eventSink: eventStream,
      sessionService: SignalSessionService(protocolStore: protocolStore, onLog: sessionLog),
      bundleBuilder: PreKeyBundleBuilder(onLog: sessionLog),
      onLog: codecLog,
    );
  }

  @override
  Future<void> dispose() async {
    if (_disposed) {
      return;
    }
    _disposed = true;
    await _singleEventFetcher.dispose();
    await _onDispose?.call();
  }
}
