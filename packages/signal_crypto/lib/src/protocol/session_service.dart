import 'dart:convert';
import 'dart:typed_data';

import 'package:signal_crypto/signal_types.dart';

import 'package:pipe_log/pipe_log.dart';
import 'package:signal_crypto/src/protocol/session_crypto_mutex.dart';
import '../facade/identity_change_decisions.dart';
import '../facade/models/peer_device_binding.dart';
import '../facade/peer_identity_verifier.dart';
import '../keys/signal_pre_key_bundle.dart';
import '../store/signal_protocol_store.dart';
import 'peer_identity_gate.dart';
import 'rust_signal_engine.dart';

/// Protocol-level Signal session management.
///
/// Builds, queries and deletes sessions. Session establishment runs on Rust
/// libsignal through [RustSignalEngine] (AM-1809) and is always PQXDH; a
/// bundle without a Kyber prekey is refused (AM-5076). App-layer orchestration (API calls, contact updates, dummy
/// events) stays in the app's own `SessionService`.
class SignalSessionService {
  final SignalProtocolStore _protocolStore;
  final LogFn? _onLog;
  final RustSignalEngine _engine = const RustSignalEngine();

  final PeerIdentityGate? _gate;

  /// [identityVerifier] judges peer identity keys; without one a first contact
  /// is pinned and a changed key is refused. [identityChanges] is the account's
  /// decision store, used to apply an accepted change.
  SignalSessionService({
    required SignalProtocolStore protocolStore,
    PeerIdentityVerifier? identityVerifier,
    IdentityChangeDecisions? identityChanges,
    LogFn? onLog,
  }) : _protocolStore = protocolStore,
       _onLog = onLog,
       _gate = identityVerifier == null
           ? null
           : PeerIdentityGate(store: protocolStore, verifier: identityVerifier, changes: identityChanges, onLog: onLog);

  /// Builds a new session from a [preKeyBundle].
  ///
  /// The verifier, when set, is asked about the bundle's identity key and
  /// [binding] before anything is written. Its refusal or deferral throws a
  /// [PeerIdentityException].
  ///
  /// A bundle without a Kyber prekey throws [MissingKyberPreKeyException]
  /// first: the verifier is not asked and nothing changes.
  ///
  /// [allowIdentityRotation] controls a bundle whose identity key does NOT
  /// match the one pinned for [address]:
  ///
  ///  * `true` (default) — the pin is replaced only if the verifier accepts the
  ///    new key; without a verifier a [PeerIdentityRefusedException] is thrown.
  ///  * `false` (preview and heal paths) — the verifier is not asked and the
  ///    [UntrustedIdentityException] propagates. A decrypt failure is
  ///    attacker-triggerable, so it must never drive a pinned identity to a
  ///    freshly fetched one.
  Future<void> buildSession(
    SignalProtocolAddress address,
    PreKeyBundle preKeyBundle, {
    bool allowIdentityRotation = true,
    PeerDeviceBinding? binding,
  }) async {
    await _build(address, preKeyBundle, allowIdentityRotation: allowIdentityRotation, binding: binding);
  }

  /// Builds a session if the address still needs one at the write boundary.
  Future<bool> buildSessionIfNeeded(SignalProtocolAddress address, PreKeyBundle preKeyBundle, {PeerDeviceBinding? binding}) =>
      _build(address, preKeyBundle, allowIdentityRotation: true, binding: binding, onlyIfNeeded: true);

  /// As [buildSession] with identity rotation forbidden, but only while the session is still the one [unansweredStart]
  /// named [start]: that is looked at under the lock and in the transaction of the write. False when it wrote nothing.
  Future<bool> replaceUnansweredSession(
    SignalProtocolAddress address,
    PreKeyBundle preKeyBundle, {
    required String start,
    PeerDeviceBinding? binding,
  }) => _build(address, preKeyBundle, allowIdentityRotation: false, binding: binding, start: start);

  Future<bool> _build(
    SignalProtocolAddress address,
    PreKeyBundle preKeyBundle, {
    required bool allowIdentityRotation,
    PeerDeviceBinding? binding,
    String? start,
    bool onlyIfNeeded = false,
  }) {
    if (preKeyBundle is! SignalPreKeyBundle || preKeyBundle.kyberPreKey == null) {
      _onLog?.call(LogLevel.warn, 'buildSession: refused, the bundle has no Kyber prekey');
      return Future<bool>.error(MissingKyberPreKeyException(address), StackTrace.current);
    }
    Future<bool> apply() async {
      if (start != null && await unansweredStart(address) != start) return false;
      await _buildSessionLocked(address, preKeyBundle, allowIdentityRotation: allowIdentityRotation);
      return true;
    }

    Future<bool?> readCurrent() async {
      if (await hasUsableSession(address)) return false;
      return null;
    }

    final Future<bool?> Function()? useCurrent = onlyIfNeeded ? readCurrent : null;
    final PeerIdentityGate? gate = _gate;
    if (gate == null) {
      return sessionCryptoMutex.run(
        address.getName(),
        () => runProtocolTransaction(_protocolStore, useCurrent == null ? apply : () async => await useCurrent() ?? await apply()),
      );
    }
    return gate.run(
      address: address,
      identityKey: preKeyBundle.getIdentityKey(),
      binding: binding,
      source: PeerIdentitySource.outboundBundle,
      allowReplacement: allowIdentityRotation,
      apply: apply,
      useCurrent: useCurrent,
    );
  }

  Future<void> _buildSessionLocked(SignalProtocolAddress address, PreKeyBundle preKeyBundle, {required bool allowIdentityRotation}) async {
    _onLog?.call(
      LogLevel.info,
      'buildSession: start '
      'preKeyId=${preKeyBundle.getPreKeyId()} signedPreKeyId=${preKeyBundle.getSignedPreKeyId()} '
      'deviceId=${preKeyBundle.getDeviceId()}',
    );

    try {
      await _engine.processPreKeyBundle(_protocolStore, address, preKeyBundle);
      _onLog?.call(LogLevel.info, 'buildSession: success');
    } on UntrustedIdentityException {
      _onLog?.call(LogLevel.warn, '[identityRotation] buildSession: REFUSED — peer identity changed, pinned identity kept');
      if (!allowIdentityRotation) rethrow;
      throw PeerIdentityRefusedException(address, preKeyBundle.getIdentityKey());
    } catch (e) {
      _onLog?.call(LogLevel.warn, 'buildSession: failed error=${e.runtimeType}');
      rethrow;
    }
  }

  /// Processes an inbound `PreKeySignalMessage` ([preKeySignalMessage] is its
  /// serialized form) to establish a session; the message's plaintext is
  /// discarded.
  Future<void> processPreKeyMessage(SignalProtocolAddress address, Uint8List preKeySignalMessage) async {
    final Uint8List input = Uint8List.fromList(preKeySignalMessage);
    Future<void> apply() => _processPreKeyMessageLocked(address, input);
    final PeerIdentityGate? gate = _gate;
    final SignalCiphertextInfo? info = gate == null ? null : await _engine.inspect(input);
    final Uint8List? claimed = info?.identityKey;
    // A message that cannot start a session is left to the engine's refusal:
    // the verifier is not asked about it.
    if (gate == null || claimed == null || await _engine.needsMissingKyberPreKey(_protocolStore, address, info!)) {
      return sessionCryptoMutex.run(address.getName(), () => runProtocolTransaction(_protocolStore, apply));
    }
    return gate.run(
      address: address,
      identityKey: IdentityKey.fromBytes(claimed, 0),
      source: PeerIdentitySource.inboundPreKeyMessage,
      allowReplacement: true,
      apply: apply,
    );
  }

  Future<void> _processPreKeyMessageLocked(SignalProtocolAddress address, Uint8List bytes) async {
    try {
      final SignalCiphertextInfo info = await _engine.inspect(bytes);
      _onLog?.call(LogLevel.info, 'processPreKeyMessage: preKeyId=${info.preKeyId ?? 'none'} signedPreKeyId=${info.signedPreKeyId}');
      await _engine.decrypt(_protocolStore, address, info, bytes);
      _onLog?.call(LogLevel.info, 'processPreKeyMessage: success');
    } catch (e) {
      _onLog?.call(LogLevel.warn, 'processPreKeyMessage: failed error=${e.runtimeType}');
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
        _onLog?.call(LogLevel.info, 'deleteSession');
        await _protocolStore.deleteSession(address);
        if (clearIdentity) {
          await _protocolStore.removeIdentity(address);
        }
      }),
    );
  }

  /// Deletes all sessions for [name] (registration ID string).
  Future<void> deleteAllSessions(String name) {
    _onLog?.call(LogLevel.info, 'deleteAllSessions');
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
      _onLog?.call(LogLevel.info, 'hasUsableSession: stored session cannot encrypt (unanswered and too old)');
    }
    return info.canEncrypt;
  }

  /// Names the session used to write to [address] while it was started here and never answered; otherwise null.
  Future<String?> unansweredStart(SignalProtocolAddress address) async {
    final Uint8List? record = await _protocolStore.loadSessionBytes(address);
    if (record == null) return null;
    final Uint8List start = SessionRecord.fromSerialized(record).sessionState.unansweredStart;
    return start.isEmpty ? null : base64Encode(start);
  }

  /// State of the session with [address], or null when there is none.
  Future<SignalSessionInfo?> sessionInfo(SignalProtocolAddress address) => _engine.sessionInfo(_protocolStore, address);

  /// Removes the stored remote identity key for [address] (if any).
  ///
  /// Explicit low-level erasure; high-level peer restores and device-session
  /// removal do not call this. Erasing a pin enables TOFU and is not approval
  /// of a changed identity. Account lifecycle/wipe policy owns such erasure.
  Future<void> removeIdentity(SignalProtocolAddress address) {
    _onLog?.call(LogLevel.info, 'removeIdentity');
    return sessionCryptoMutex.run(
      address.getName(),
      () => runProtocolTransaction(_protocolStore, () => _protocolStore.removeIdentity(address)),
    );
  }
}
