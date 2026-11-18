import 'dart:typed_data';

import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' hide SignalProtocolStore;

import 'package:pipe_log/pipe_log.dart';
import 'package:signal_crypto/src/protocol/session_crypto_mutex.dart';
import '../store/signal_protocol_store.dart';
import 'rust_signal_engine.dart';

/// Protocol-level Signal session management.
///
/// Builds, queries and deletes sessions. Session establishment runs on Rust
/// libsignal through [RustSignalEngine] (AM-1809): PQXDH when the bundle
/// carries a Kyber prekey, X3DH otherwise. App-layer orchestration (API calls, contact updates, dummy
/// events) stays in the app's own `SessionService`.
class SignalSessionService {
  final SignalProtocolStore _protocolStore;
  final LogFn? _onLog;
  final RustSignalEngine _engine = const RustSignalEngine();

  SignalSessionService({required SignalProtocolStore protocolStore, LogFn? onLog}) : _protocolStore = protocolStore, _onLog = onLog;

  /// Builds a new session from a [preKeyBundle].
  ///
  /// [allowIdentityRotation] controls what happens when the bundle carries an
  /// identity key that does NOT match the one already pinned for [address]
  /// (libsignal raises [UntrustedIdentityException] from
  /// `processPreKeyBundle`):
  ///
  ///  * `true` (default, the AUTHENTICATED callers) — the new identity is saved
  ///    over the pinned one and the build is retried once. This is TOFU-style
  ///    auto-accept: it is what makes a legitimate peer reinstall / account
  ///    restore recover without user action. Every auto-accept is logged with
  ///    the `[identityRotation]` tag (AM-1720 Phase 1a observability) so the
  ///    real-world rate can be measured before block-vs-warn is decided.
  ///  * `false` (the UNAUTHENTICATED heal path) — nothing is saved and the
  ///    [UntrustedIdentityException] propagates. A decrypt failure is
  ///    attacker-triggerable, so it must never be able to drive a pinned
  ///    identity back to a freshly-fetched one (Global Plan §31/§33/§35).
  ///
  /// This flag governs rotation only. High-level restore/device-removal
  /// handlers preserve pins (AM-3218). Explicit low-level identity removal is
  /// still available and must not be used to bypass trust decisions.
  Future<void> buildSession(SignalProtocolAddress address, PreKeyBundle preKeyBundle, {bool allowIdentityRotation = true}) {
    return sessionCryptoMutex.run(
      address.getName(),
      () => runProtocolTransaction(
        _protocolStore,
        () => _buildSessionLocked(address, preKeyBundle, allowIdentityRotation: allowIdentityRotation),
      ),
    );
  }

  Future<void> _buildSessionLocked(SignalProtocolAddress address, PreKeyBundle preKeyBundle, {required bool allowIdentityRotation}) async {
    final String addressTag = '${address.getName()}:${address.getDeviceId()}';
    _onLog?.call(
      LogLevel.info,
      'buildSession: start address=$addressTag '
      'preKeyId=${preKeyBundle.getPreKeyId()} signedPreKeyId=${preKeyBundle.getSignedPreKeyId()} '
      'remoteRegistrationId=${preKeyBundle.getRegistrationId()} deviceId=${preKeyBundle.getDeviceId()}',
    );

    try {
      await _engine.processPreKeyBundle(_protocolStore, address, preKeyBundle);
      _onLog?.call(LogLevel.info, 'buildSession: success address=$addressTag');
    } on UntrustedIdentityException catch (e) {
      // AM-1720 Phase 1a — the unauthenticated (heal) path must not rotate.
      // Rethrow BEFORE touching the identity store: the pin survives, and the
      // caller degrades to a failed rebuild instead of a silent trust change.
      if (!allowIdentityRotation) {
        _onLog?.call(
          LogLevel.warn,
          '[identityRotation] buildSession: REFUSED — peer identity changed on an unauthenticated path, '
          'pinned identity kept address=$addressTag',
        );
        rethrow;
      }
      // Observability for the deferred block-vs-warn decision: count how often a
      // changed peer identity is auto-accepted in the field. Address tag only —
      // never key bytes, fingerprints, or handles.
      _onLog?.call(
        LogLevel.warn,
        '[identityRotation] buildSession: auto-accepting changed peer identity address=$addressTag — saving and retrying',
      );
      await _protocolStore.saveIdentity(address, e.key);
      try {
        await _engine.processPreKeyBundle(_protocolStore, address, preKeyBundle);
        _onLog?.call(LogLevel.info, '[identityRotation] buildSession: success after identity rotation address=$addressTag');
      } catch (retryError) {
        _onLog?.call(LogLevel.warn, 'buildSession: retry failed address=$addressTag error=$retryError');
        rethrow;
      }
    } catch (e) {
      _onLog?.call(LogLevel.warn, 'buildSession: failed address=$addressTag error=$e');
      rethrow;
    }
  }

  /// Processes an inbound [PreKeySignalMessage] to establish a session.
  Future<void> processPreKeyMessage(SignalProtocolAddress address, PreKeySignalMessage message) {
    return sessionCryptoMutex.run(
      address.getName(),
      () => runProtocolTransaction(_protocolStore, () => _processPreKeyMessageLocked(address, message)),
    );
  }

  Future<void> _processPreKeyMessageLocked(SignalProtocolAddress address, PreKeySignalMessage message) async {
    final String addressTag = '${address.getName()}:${address.getDeviceId()}';
    final Object preKeyIdLog = message.getPreKeyId().isPresent ? message.getPreKeyId().value : 'none';
    _onLog?.call(
      LogLevel.info,
      'processPreKeyMessage: address=$addressTag preKeyId=$preKeyIdLog signedPreKeyId=${message.getSignedPreKeyId()}',
    );
    try {
      final Uint8List bytes = message.serialize();
      await _engine.decrypt(_protocolStore, address, await _engine.inspect(bytes), bytes);
      _onLog?.call(LogLevel.info, 'processPreKeyMessage: success address=$addressTag');
    } catch (e) {
      _onLog?.call(LogLevel.warn, 'processPreKeyMessage: failed address=$addressTag error=$e');
      rethrow;
    }
  }

  /// Deletes the session for [address]. When [clearIdentity] is requested,
  /// both removals share one operation lock so no local cipher/build can run
  /// between them. High-level peer resets never request identity erasure;
  /// explicit low-level erasure is not approval of a changed key.
  /// Native SQLite stores also commit both removals in one transaction,
  /// serialized with cipher operations and approvals in other isolates.
  Future<void> deleteSession(SignalProtocolAddress address, {bool clearIdentity = false}) {
    return sessionCryptoMutex.run(
      address.getName(),
      () => runProtocolTransaction(_protocolStore, () async {
        _onLog?.call(LogLevel.info, 'deleteSession: address=${address.getName()}:${address.getDeviceId()}');
        await _protocolStore.deleteSession(address);
        if (clearIdentity) {
          await _protocolStore.removeIdentity(address);
        }
      }),
    );
  }

  /// Deletes all sessions for [name] (registration ID string).
  Future<void> deleteAllSessions(String name) {
    _onLog?.call(LogLevel.info, 'deleteAllSessions: name=$name');
    return sessionCryptoMutex.run(name, () => runProtocolTransaction(_protocolStore, () => _protocolStore.deleteAllSessions(name)));
  }

  /// Returns true if a session exists for [address].
  Future<bool> hasSession(SignalProtocolAddress address) => _protocolStore.containsSession(address);

  /// True when a session exists for [address] and can encrypt. A stored
  /// session whose first message was never answered stops being usable (see
  /// [SignalSessionInfo.canEncrypt]); the caller then builds a new one from a
  /// fresh bundle, which replaces it without losing the ability to decrypt
  /// what the peer still sends on the old one.
  Future<bool> hasUsableSession(SignalProtocolAddress address) async {
    final SignalSessionInfo? info = await _engine.sessionInfo(_protocolStore, address);
    if (info == null) return false;
    if (!info.canEncrypt) {
      _onLog?.call(
        LogLevel.info,
        'hasUsableSession: stored session cannot encrypt (unanswered and too old) address=${address.getName()}:${address.getDeviceId()}',
      );
    }
    return info.canEncrypt;
  }

  /// State of the session with [address], or null when there is none.
  Future<SignalSessionInfo?> sessionInfo(SignalProtocolAddress address) => _engine.sessionInfo(_protocolStore, address);

  /// Removes the stored remote identity key for [address] (if any).
  ///
  /// Explicit low-level erasure; high-level peer restores and device-session
  /// removal do not call this. Erasing a pin enables TOFU and is not approval
  /// of a changed identity. Account lifecycle/wipe policy owns such erasure.
  Future<void> removeIdentity(SignalProtocolAddress address) {
    _onLog?.call(LogLevel.info, 'removeIdentity: address=${address.getName()}:${address.getDeviceId()}');
    return sessionCryptoMutex.run(
      address.getName(),
      () => runProtocolTransaction(_protocolStore, () => _protocolStore.removeIdentity(address)),
    );
  }
}
