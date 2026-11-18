import 'dart:async';
import 'dart:typed_data';

import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' hide SignalProtocolStore;
// ignore: implementation_imports
import 'package:libsignal_protocol_dart/src/invalid_message_exception.dart';

import '../facade/crypto_event_stream.dart';
import 'package:pipe_log/pipe_log.dart';
import '../facade/exceptions.dart';
import '../store/signal_protocol_store.dart';
import 'decrypt_failure_classifier.dart';
import 'decryption_result.dart';
import 'rust_signal_engine.dart';
import 'session_crypto_mutex.dart';

/// Trusted storage port for one prepared receive, not proof of authentication,
/// vault encryption or durability. An implementation must stage ALL protocol
/// reads/writes made by the callback, commit them with its sealed output, and
/// await its real persistence barrier before returning. No callback result may
/// escape on failure. Direct stores and arbitrary implementations are outside
/// these guarantees. No production browser implementation is activated yet.
abstract interface class SignalReceivePreparationBoundary {
  /// Reject expired/nested account operations BEFORE waiting for the peer lock.
  /// Must be synchronous and must not acquire a lock or mutate protocol state.
  void checkCanStart();

  /// Invoke and await [prepareSealed] exactly once inside the staging scope.
  /// Do not detach work or catch a callback error and commit its partial writes.
  /// Call [checkCurrent] synchronously immediately before commit and success;
  /// the callback's final check cannot fence the async handoff back to storage.
  Future<void> persist(Future<Uint8List> Function() prepareSealed, {required void Function() checkCurrent});
}

/// Decrypts ciphertext bytes from a sender using their Signal session.
class SignalDecryptionService {
  final SignalProtocolStore _protocolStore;
  final CryptoEventSink? _eventSink;
  final LogFn? _onLog;
  final bool _allowIdentityRotation;
  final RustSignalEngine _engine = const RustSignalEngine();

  /// Notification previews must set [allowIdentityRotation] to false: they
  /// cannot approve a replacement identity. The default preserves the legacy
  /// foreground policy until durable blocking and approval are integrated.
  SignalDecryptionService({
    required SignalProtocolStore protocolStore,
    CryptoEventSink? eventSink,
    LogFn? onLog,
    bool allowIdentityRotation = true,
  }) : _protocolStore = protocolStore,
       _eventSink = eventSink,
       _onLog = onLog,
       _allowIdentityRotation = allowIdentityRotation;

  /// Decrypts [ciphertext] from [sender].
  ///
  /// The message type ([SignalMessage] or [PreKeySignalMessage], version 3 or
  /// 4) is read from the bytes and the payload is decrypted once, as that
  /// type, on Rust libsignal (AM-1809).
  ///
  /// S3 (comm-loss audit 2026-08-08) — serialized per peer with the outbound
  /// encrypt path via [sessionCryptoMutex] so a concurrent decode + encode for
  /// the same session cannot interleave their load→ratchet→store and clobber the
  /// ratchet. All work here is local (no network is held under the lock).
  Future<DecryptionResult> decryptBytes(Uint8List ciphertext, SignalProtocolAddress sender) {
    return sessionCryptoMutex.run(sender.getName(), () async {
      final List<CryptoEvent> events = <CryptoEvent>[];
      final DecryptionResult result;
      try {
        result = await runProtocolTransaction(_protocolStore, () => _decryptBytesLocked(ciphertext, sender, events));
      } catch (error) {
        // Failure callbacks may trigger recovery. Publish only after rollback;
        // a failed commit must never advertise a refreshed secure channel.
        for (final CryptoEvent event in events.whereType<PeerSecureChannelDecryptFailed>()) {
          _eventSink?.add(event);
        }
        rethrow;
      }
      for (final CryptoEvent event in events) {
        _eventSink?.add(event);
      }
      return result;
    });
  }

  /// Keeps the peer lock through decrypt, normalization/sealing, paired commit
  /// and persistence. Returns no plaintext. [normalizeAndSeal] must do only
  /// local work and return vault-sealed bytes; opaque bytes alone prove nothing.
  /// Unlike the legacy API, this path NEVER auto-accepts a changed identity.
  ///
  /// [boundary] must own the same protocol storage. Account/trust authority,
  /// vault integration and production activation remain separate prerequisites.
  Future<void> prepareReceive(
    Uint8List ciphertext,
    SignalProtocolAddress sender, {
    required SignalReceivePreparationBoundary boundary,
    required FutureOr<Uint8List> Function(DecryptionResult result) normalizeAndSeal,
  }) {
    final Uint8List input = Uint8List.fromList(ciphertext);
    final SignalProtocolAddress address = SignalProtocolAddress(sender.getName(), sender.getDeviceId());
    sessionCryptoMutex.checkNotInGuardedOperation();
    boundary.checkCanStart();
    return sessionCryptoMutex.runGuarded(address.getName(), (void Function() checkCurrent) async {
      final List<CryptoEvent> events = <CryptoEvent>[];
      final _ReceivePreparation preparation = _ReceivePreparation(() async {
        checkCurrent();
        final DecryptionResult result = await _decryptBytesLocked(input, address, events, allowIdentityRotation: false);
        checkCurrent();
        final FutureOr<Uint8List> output = normalizeAndSeal(result);
        final Uint8List sealed = output is Future<Uint8List> ? await output : output;
        // A caught nested service call must refuse the overlay BEFORE SQL.
        checkCurrent();
        return Uint8List.fromList(sealed);
      });
      try {
        await boundary.persist(
          preparation.run,
          checkCurrent: () {
            checkCurrent();
            preparation.checkCurrent();
          },
        );
        preparation.checkCompleted();
        checkCurrent();
      } catch (error, stack) {
        // Notification failures must not replace the persistence/cipher error.
        for (final CryptoEvent event in events.whereType<PeerSecureChannelDecryptFailed>()) {
          try {
            _eventSink?.add(event);
          } catch (_) {
            // Preserve the failure that caused this prepared receive to fail.
          }
        }
        preparation.rethrowFailure();
        Error.throwWithStackTrace(error, stack);
      } finally {
        preparation.revoke();
      }
      for (final CryptoEvent event in events) {
        _eventSink?.add(event);
      }
    });
  }

  Future<DecryptionResult> _decryptBytesLocked(
    Uint8List ciphertext,
    SignalProtocolAddress sender,
    List<CryptoEvent> events, {
    bool? allowIdentityRotation,
  }) async {
    final String senderRegistrationId = sender.getName();
    _onLog?.call(
      LogLevel.debug,
      'decryptBytes: start sender=$senderRegistrationId:${sender.getDeviceId()} cipherBytes=${ciphertext.length}',
    );

    // AM-1809 — the message type comes from the bytes, before any crypto runs
    // and without reading a session. Bytes that are neither type are malformed;
    // nothing else below can raise that kind.
    final SignalCiphertextInfo info;
    try {
      info = await _engine.inspect(ciphertext);
    } catch (e) {
      _onLog?.call(LogLevel.warn, 'decryptBytes: unreadable payload sender=$senderRegistrationId error=$e');
      events.add(PeerSecureChannelDecryptFailed(senderRegistrationId, kind: classifyDecryptFailure(e)));
      rethrow;
    }
    // Read before the attempt: a failed decrypt writes nothing, so this is also
    // the state the failure is classified against.
    final bool hadSession = await _protocolStore.containsSession(sender);

    try {
      final Uint8List bytes;
      if (info.isPreKey) {
        _onLog?.call(
          LogLevel.info,
          'decryptBytes: PreKeySignalMessage sender=$senderRegistrationId cipherBytes=${ciphertext.length} '
          'version=${info.messageVersion} kyber=${info.kyberPreKeyId != null}',
        );
        bytes = await _decryptPreKeyWithIdentityRotation(
          sender,
          info,
          ciphertext,
          allowIdentityRotation: allowIdentityRotation ?? _allowIdentityRotation,
        );
        events.add(PeerSecureChannelRefreshed(senderRegistrationId));
      } else {
        bytes = await _engine.decrypt(_protocolStore, sender, info, ciphertext);
      }
      _onLog?.call(
        LogLevel.debug,
        'decryptBytes: decoded sender=$senderRegistrationId preKey=${info.isPreKey} version=${info.messageVersion} '
        'cipherBytes=${ciphertext.length} plaintextBytes=${bytes.length}',
      );
      return DecryptionResult(bytes: bytes, sessionRegenerated: info.isPreKey, senderRegistrationId: senderRegistrationId);
    } catch (e, st) {
      _onLog?.call(
        LogLevel.warn,
        'decryptBytes: failed sender=$senderRegistrationId preKey=${info.isPreKey} hadSession=$hadSession error=$e',
      );
      final Object effective = _effectiveFailure(e, info: info, hadSession: hadSession);
      // PRD-235 IT-1 — a DuplicateMessageException is a benign replay (a requeued
      // message whose key was already consumed), NOT a broken session. Emitting a
      // decrypt-failed event for it would trigger the heal → session-reset path
      // and destroy a healthy session (Global Plan §31/§33/§35). Suppress it.
      if (effective is! DuplicateMessageException) {
        events.add(PeerSecureChannelDecryptFailed(senderRegistrationId, kind: classifyDecryptFailure(effective)));
      }
      Error.throwWithStackTrace(effective, st);
    }
  }

  /// Turns a raw protocol failure into the marker the durability layer heals
  /// on. With the message type known up front there is one decrypt attempt, so
  /// each marker follows from the type, the failure and whether a session was
  /// stored:
  ///
  ///  * a MAC / ratchet failure ([InvalidMessageException]) against a session
  ///    that WAS present is a ratchet desync (PRD-235D IT-0): genuine content
  ///    bound to a dead ratchet, which never decodes on retry.
  ///  * the same failure on a PreKey message with NO stored session is a
  ///    de-synced prekey pool (AM-1730): the key agreement ran against prekey
  ///    material this device does not hold privately. It is evidence the
  ///    ciphertext really was addressed to this device, which a bare lookup
  ///    miss cannot show, and that is what makes a heal safe here (S1 /
  ///    AM-1322).
  ///  * a whisper with no stored session ([NoSessionException]) comes from a
  ///    peer that still holds a session whose local half is gone (AM-968).
  ///    Whether the address itself can be trusted is the heal service's call
  ///    (it refuses a bare peerId under multi-device), not this layer's.
  ///
  /// Everything else keeps its type: a duplicate stays a benign replay, a
  /// missing prekey stays a missing prekey, a refusal to trust never turns
  /// into a repair request, and a storage failure (which may follow an
  /// uncommitted session write) is not evidence of a broken ratchet.
  Object _effectiveFailure(Object error, {required SignalCiphertextInfo info, required bool hadSession}) {
    if (error is InvalidMessageException) {
      if (hadSession) {
        return RatchetDesyncException(cause: error, reason: error.toString());
      }
      if (info.isPreKey) {
        return BundleDesyncException(
          cause: error,
          reason: 'fresh-peer key agreement inner-MAC failure (no stored session) — pre-key pool de-synced',
        );
      }
    }
    if (error is NoSessionException && !info.isPreKey && !hadSession) {
      return LostSessionException(
        cause: error,
        reason: 'whisper SignalMessage with no stored session — the peer holds a session this device lost',
      );
    }
    return error;
  }

  /// A PreKey message carries the sender's claimed identity; it is not proof
  /// that a replacement key belongs to the previously trusted peer.
  ///
  /// Preview callers disable rotation and propagate the trust failure before
  /// any identity/session write. The legacy foreground policy still replaces
  /// the pin and retries once (AM-1720 Phase 1a); AM-3192 must replace that policy
  /// with durable blocking, approval and retry before claiming protection there.
  Future<Uint8List> _decryptPreKeyWithIdentityRotation(
    SignalProtocolAddress sender,
    SignalCiphertextInfo info,
    Uint8List ciphertext, {
    required bool allowIdentityRotation,
  }) async {
    try {
      return await _engine.decrypt(_protocolStore, sender, info, ciphertext);
    } on UntrustedIdentityException catch (e) {
      if (!allowIdentityRotation) {
        rethrow;
      }
      _onLog?.call(
        LogLevel.warn,
        '[identityRotation] decryptBytes: PreKeySignalMessage carries a changed peer identity '
        'sender=${sender.getName()}:${sender.getDeviceId()} — auto-accepting (inbound PreKey path) and retrying',
      );
      await _protocolStore.saveIdentity(sender, e.key);
      if (await _protocolStore.containsSession(sender)) {
        await _protocolStore.deleteSession(sender);
      }
      final Uint8List bytes = await _engine.decrypt(_protocolStore, sender, info, ciphertext);
      _onLog?.call(
        LogLevel.info,
        '[identityRotation] decryptBytes: PreKeySignalMessage decoded after auto-accepted identity change '
        'sender=${sender.getName()}:${sender.getDeviceId()}',
      );
      return bytes;
    }
  }
}

/// Detects accidental callback retention, double invocation and swallowed
/// errors at the trusted boundary. This cannot make an arbitrary storage port
/// transactional; the port must honor the staging/commit contract above.
final class _ReceivePreparation {
  _ReceivePreparation(this._prepare);

  final Future<Uint8List> Function() _prepare;
  bool _active = true;
  bool _started = false;
  bool _completed = false;
  Object? _failure;
  StackTrace? _failureStack;

  Future<Uint8List> run() {
    if (!_active || _started) {
      final StateError error = StateError('Prepared receive callback is not available');
      _failure ??= error;
      _failureStack ??= StackTrace.current;
      throw error;
    }
    _started = true;
    final Future<Uint8List> pending = _run();
    // Observe errors even if a broken boundary detaches the callback. The
    // original future still carries its error to a well-behaved boundary.
    unawaited(pending.then<void>((_) {}, onError: (Object _, StackTrace _) {}));
    return pending;
  }

  Future<Uint8List> _run() async {
    try {
      final Uint8List result = await _prepare();
      if (!_active) throw StateError('Prepared receive callback expired');
      rethrowFailure();
      _completed = true;
      return result;
    } catch (error, stack) {
      _failure ??= error;
      _failureStack ??= stack;
      rethrow;
    }
  }

  void checkCompleted() {
    rethrowFailure();
    if (!_started || !_completed) throw StateError('Persistence did not await prepared receive');
  }

  void checkCurrent() {
    rethrowFailure();
    if (!_active) throw StateError('Prepared receive callback expired');
  }

  void rethrowFailure() {
    final Object? failure = _failure;
    if (failure != null) Error.throwWithStackTrace(failure, _failureStack!);
  }

  void revoke() => _active = false;
}
