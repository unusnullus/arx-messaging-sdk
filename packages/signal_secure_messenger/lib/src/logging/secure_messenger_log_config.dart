import 'package:pipe_log/pipe_log.dart';

import 'component_log_config.dart';

/// Aggregates per-component [ComponentLogConfig] slots for the entire
/// secure messenger stack.
///
/// All fields default to `null` (silent). Use the named constructors
/// [SecureMessengerLogConfig.allCrypto] or [SecureMessengerLogConfig.uniform]
/// for common configurations, or set individual fields for fine-grained control.
class SecureMessengerLogConfig {
  // ── Signal crypto layer ─────────────────────────────────────────
  final ComponentLogConfig? codec;
  final ComponentLogConfig? encryption;
  final ComponentLogConfig? decryption;
  final ComponentLogConfig? keyManager;
  final ComponentLogConfig? keyDatabase;

  // ── Secure messenger adapters ───────────────────────────────────
  final ComponentLogConfig? registration;
  final ComponentLogConfig? preKeys;
  final ComponentLogConfig? session;
  final ComponentLogConfig? fileCrypto;
  final ComponentLogConfig? messenger;

  // ── CommPipe layer ──────────────────────────────────────────────
  final ComponentLogConfig? commPipeInbound;
  final ComponentLogConfig? commPipeOutbound;
  final ComponentLogConfig? eventStore;

  /// PRD-CP-43 — dedicated channel for the comm_pipe heartbeat liveness
  /// probe and its watchdog reconnect. When null, heartbeat lines fall
  /// back to [commPipeInbound] inside comm_pipe.
  final ComponentLogConfig? commPipeHeartbeat;

  const SecureMessengerLogConfig({
    this.codec,
    this.encryption,
    this.decryption,
    this.keyManager,
    this.keyDatabase,
    this.registration,
    this.preKeys,
    this.session,
    this.fileCrypto,
    this.messenger,
    this.commPipeInbound,
    this.commPipeOutbound,
    this.eventStore,
    this.commPipeHeartbeat,
  });

  /// Single callback + level for ALL crypto components
  /// (codec, encryption, decryption, keyManager, keyDatabase,
  /// registration, preKeys, session, fileCrypto, messenger).
  factory SecureMessengerLogConfig.allCrypto({required LogFn onLog, LogLevel? maxLevel}) {
    final ComponentLogConfig cfg = ComponentLogConfig(maxLevel: maxLevel, onLog: onLog);
    return SecureMessengerLogConfig(
      codec: cfg,
      encryption: cfg,
      decryption: cfg,
      keyManager: cfg,
      keyDatabase: cfg,
      registration: cfg,
      preKeys: cfg,
      session: cfg,
      fileCrypto: cfg,
      messenger: cfg,
    );
  }

  /// Single callback + level for ALL components (crypto + comm_pipe).
  factory SecureMessengerLogConfig.uniform({required LogFn onLog, LogLevel? maxLevel}) {
    final ComponentLogConfig cfg = ComponentLogConfig(maxLevel: maxLevel, onLog: onLog);
    return SecureMessengerLogConfig(
      codec: cfg,
      encryption: cfg,
      decryption: cfg,
      keyManager: cfg,
      keyDatabase: cfg,
      registration: cfg,
      preKeys: cfg,
      session: cfg,
      fileCrypto: cfg,
      messenger: cfg,
      commPipeInbound: cfg,
      commPipeOutbound: cfg,
      eventStore: cfg,
      commPipeHeartbeat: cfg,
    );
  }
}
