import 'package:get_it/get_it.dart';

import '../facade/crypto_event_stream.dart';
import '../facade/crypto_key_manager.dart';
import '../facade/encryption_policy.dart';
import '../facade/file_crypto_service.dart';
import '../facade/identity_change_decisions.dart';
import '../facade/peer_identity_verifier.dart';
import '../facade/pre_key_provider.dart';
import '../facade_impl/signal_crypto_event_stream.dart';
import '../facade_impl/signal_crypto_key_manager.dart';
import '../facade_impl/signal_file_crypto_service.dart';
import '../file_crypto/aes_gcm_impl.dart';
import '../keys/key_generator.dart';
import '../keys/pre_key_bundle_builder.dart';
import 'package:pipe_log/pipe_log.dart';
import '../protocol/compression_service.dart';
import '../protocol/decryption_service.dart';
import '../protocol/encryption_service.dart';
import '../protocol/session_service.dart';
import '../store/signal_protocol_store.dart';
import '../codec/signal_codec.dart';

/// Registers all signal_crypto facade components into a [GetIt] container.
///
/// Only the **4 facade types** are registered:
/// - [SignalCodec]
/// - [CryptoKeyManager]
/// - [FileCryptoService]
/// - [CryptoEventStream]
///
/// Internal wiring (encryption/decryption services, compression, session
/// management, key generators) is constructed inside and never exposed.
///
/// ```dart
/// SignalCryptoDI.register(
///   locator,
///   protocolStore: protocolStore,
///   preKeyProvider: apiPreKeyProvider,
/// );
///
/// final codec = locator<SignalCodec>();
/// ```
///
/// [postQuantumEnabled] is the AM-1809 rollout switch, read on every use:
/// while it returns false (the default) no Kyber key is generated and every
/// session this device starts is X3DH.
abstract final class SignalCryptoDI {
  static void register(
    GetIt locator, {
    required SignalProtocolStore protocolStore,
    required PreKeyProvider preKeyProvider,
    EncryptionPolicy? encryptionPolicy,
    LogFn? onLog,
    bool Function()? postQuantumEnabled,
    PeerIdentityVerifier? identityVerifier,
    IdentityChangeDecisions? identityChanges,
  }) {
    final EncryptionPolicy effectivePolicy = encryptionPolicy ?? const EncryptionPolicy(plaintextEventTypes: <String>{});

    // ── Event stream (used by codec + exposed to adapters) ──────
    final SignalCryptoEventStreamImpl eventStream = SignalCryptoEventStreamImpl(onLog: onLog);
    locator.registerSingleton<CryptoEventStream>(eventStream);

    // ── Signal codec ────────────────────────────────────────────
    final SignalCodec codec = SignalCodec(
      encryptionService: SignalEncryptionService(protocolStore: protocolStore, onLog: onLog),
      decryptionService: SignalDecryptionService(
        protocolStore: protocolStore,
        eventSink: eventStream,
        onLog: onLog,
        identityVerifier: identityVerifier,
        identityChanges: identityChanges,
      ),
      compressionService: CompressionService(),
      preKeyProvider: preKeyProvider,
      encryptionPolicy: effectivePolicy,
      eventSink: eventStream,
      sessionService: SignalSessionService(
        protocolStore: protocolStore,
        identityVerifier: identityVerifier,
        identityChanges: identityChanges,
        onLog: onLog,
      ),
      bundleBuilder: PreKeyBundleBuilder(onLog: onLog, initiatePqxdh: postQuantumEnabled),
      onLog: onLog,
    );
    locator.registerSingleton<SignalCodec>(codec);

    // ── Key manager ─────────────────────────────────────────────
    final SignalCryptoKeyManager keyManager = SignalCryptoKeyManager(
      keyGenerator: SignalKeyGenerator(),
      protocolStore: protocolStore,
      onLog: onLog,
      kyberEnabled: postQuantumEnabled,
    );
    locator.registerSingleton<CryptoKeyManager>(keyManager);

    // ── File crypto ─────────────────────────────────────────────
    final SignalFileCryptoService fileCrypto = SignalFileCryptoService(
      symmetric: AesGcmEncryptionService(onLog: onLog),
      onLog: onLog,
    );
    locator.registerSingleton<FileCryptoService>(fileCrypto);
  }
}
