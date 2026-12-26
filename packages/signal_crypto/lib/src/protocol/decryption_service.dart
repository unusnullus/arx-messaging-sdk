import 'dart:async';
import 'dart:typed_data';

import 'package:signal_crypto/signal_types.dart';

import '../facade/crypto_event_stream.dart';
import 'package:pipe_log/pipe_log.dart';
import '../facade/exceptions.dart';
import '../facade/identity_change_decisions.dart';
import '../facade/peer_identity_verifier.dart';
import '../store/signal_protocol_store.dart';
import 'decrypt_failure_classifier.dart';
import 'decryption_result.dart';
import 'peer_identity_gate.dart';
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

  final PeerIdentityGate? _gate;

  /// [identityVerifier] judges the identity key of every PreKey message before
  /// it is processed; without one a first contact is pinned and a changed key
  /// is refused. Notification previews set [allowIdentityRotation] to false:
  /// they never replace a pinned key.
  SignalDecryptionService({
    required SignalProtocolStore protocolStore,
    CryptoEventSink? eventSink,
    LogFn? onLog,
    bool allowIdentityRotation = true,
    PeerIdentityVerifier? identityVerifier,
    IdentityChangeDecisions? identityChanges,
  }) : _protocolStore = protocolStore,
       _eventSink = eventSink,
       _onLog = onLog,
       _allowIdentityRotation = allowIdentityRotation,
       _gate = identityVerifier == null
           ? null
           : PeerIdentityGate(store: protocolStore, verifier: identityVerifier, changes: identityChanges, onLog: onLog);

  /// AM-5301 — whether a decrypt can be taken back: a store without
  /// transactions has stored the used key before `beforeCommit` could run.
  bool get canHoldBack => _protocolStore is TransactionalProtocolStore;

  /// Decrypts [ciphertext] from [sender].
  ///
  /// The message type ([SignalMessage] or [PreKeySignalMessage], version 3 or
  /// 4) is read from the bytes and the payload is decrypted once, as that
  /// type, on Rust libsignal (AM-1809).
  ///
  /// S3 (comm-loss audit 2026-08-08) — serialized per peer with the outbound
  /// encrypt path via [sessionCryptoMutex] so a concurrent decode + encode for
  /// the same session cannot interleave their load→ratchet→store and clobber the
  /// ratchet. All work here is local (no network is held under the lock): the
  /// verifier is asked about a PreKey message with the lock released.
  ///
  /// Throws a [PeerIdentityException] when the sender's identity key is not
  /// admitted. Nothing is consumed or written, so the same bytes can be
  /// decrypted again later.
  ///
  /// AM-5301 — [beforeCommit] is awaited with the plaintext inside the protocol
  /// transaction, after everything that can refuse the message and before the
  /// key it used is stored as used. If it throws, the transaction is rolled back
  /// and the same bytes can be decrypted again; no event is published for that.
  /// It holds up every other use of the key store, and must not use it itself.
  /// Only where [canHoldBack]; elsewhere it is refused before anything is read.
  Future<DecryptionResult> decryptBytes(
    Uint8List ciphertext,
    SignalProtocolAddress sender, {
    Future<void> Function(Uint8List plaintext)? beforeCommit,
  }) {
    if (beforeCommit != null && !canHoldBack) {
      throw UnsupportedError('beforeCommit needs a TransactionalProtocolStore');
    }
    final PeerIdentityGate? gate = _gate;
    if (gate != null) {
      return _decryptJudged(gate, Uint8List.fromList(ciphertext), sender, beforeCommit);
    }
    return sessionCryptoMutex.run(
      sender.getName(),
      () => _publishing(
        (List<CryptoEvent> events) =>
            runProtocolTransaction(_protocolStore, () => _decryptBeforeCommit(ciphertext, sender, events, beforeCommit)),
      ),
    );
  }

  Future<DecryptionResult> _decryptBeforeCommit(
    Uint8List ciphertext,
    SignalProtocolAddress sender,
    List<CryptoEvent> events,
    Future<void> Function(Uint8List plaintext)? beforeCommit,
  ) async {
    final DecryptionResult result = await _decryptBytesLocked(ciphertext, sender, events);
    await beforeCommit?.call(result.bytes);
    return result;
  }

  Future<DecryptionResult> _decryptJudged(
    PeerIdentityGate gate,
    Uint8List ciphertext,
    SignalProtocolAddress sender,
    Future<void> Function(Uint8List plaintext)? beforeCommit,
  ) async {
    final IdentityKey? claimed = await _claimedIdentity(ciphertext, sender);
    return _publishing((List<CryptoEvent> events) async {
      Future<DecryptionResult> apply() => _decryptBeforeCommit(ciphertext, sender, events, beforeCommit);
      if (claimed == null) {
        return sessionCryptoMutex.run(sender.getName(), () => runProtocolTransaction(_protocolStore, apply));
      }
      try {
        return await gate.run(
          address: sender,
          identityKey: claimed,
          source: PeerIdentitySource.inboundPreKeyMessage,
          allowReplacement: _allowIdentityRotation,
          apply: apply,
        );
      } on PeerIdentityRefusedException {
        if (events.isEmpty) {
          events.add(PeerSecureChannelDecryptFailed(sender.getName(), kind: DecryptFailureKind.untrustedIdentity));
        }
        rethrow;
      }
    });
  }

  /// The identity key the verifier has to be asked about: the one a PreKey
  /// message claims. Null for a whisper, for unreadable bytes and for a
  /// message that cannot start a session for want of a Kyber prekey; the
  /// decrypt itself reports the last two.
  Future<IdentityKey?> _claimedIdentity(Uint8List ciphertext, SignalProtocolAddress sender) async {
    final SignalCiphertextInfo info;
    try {
      info = await _engine.inspect(ciphertext);
    } on MalformedCiphertextException {
      return null;
    }
    final Uint8List? key = info.identityKey;
    if (key == null) return null;
    final bool refused = await sessionCryptoMutex.run(
      sender.getName(),
      () => _engine.needsMissingKyberPreKey(_protocolStore, sender, info),
    );
    return refused ? null : IdentityKey.fromBytes(key, 0);
  }

  Future<DecryptionResult> _publishing(Future<DecryptionResult> Function(List<CryptoEvent> events) decrypt) async {
    final List<CryptoEvent> events = <CryptoEvent>[];
    final DecryptionResult result;
    try {
      result = await decrypt(events);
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
    Future<void> prepare(Future<void> Function()? judged) =>
        sessionCryptoMutex.runGuarded(address.getName(), (void Function() checkCurrent) async {
          final List<CryptoEvent> events = <CryptoEvent>[];
          final _ReceivePreparation preparation = _ReceivePreparation(() async {
            checkCurrent();
            await judged?.call();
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
    final PeerIdentityGate? gate = _gate;
    if (gate == null) {
      return prepare(null);
    }
    return _judgeBeforePreparing(gate, input, address).then(prepare);
  }

  /// Asks the verifier before the preparation scope opens (it may not wait on
  /// the network inside it). A changed key is not asked about: this path never
  /// replaces a pin. The returned check runs inside the scope.
  Future<Future<void> Function()?> _judgeBeforePreparing(PeerIdentityGate gate, Uint8List input, SignalProtocolAddress address) async {
    final IdentityKey? claimed = await _claimedIdentity(input, address);
    if (claimed == null) {
      return null;
    }
    final IdentityKey? pinned = await sessionCryptoMutex.run(address.getName(), () => _protocolStore.getIdentity(address));
    if (pinned != null && pinned != claimed) {
      return null;
    }
    await gate.judge(
      PeerIdentityRequest(
        address: address,
        identityKey: claimed,
        pinnedIdentityKey: pinned,
        source: PeerIdentitySource.inboundPreKeyMessage,
      ),
    );
    return () async {
      if (await _protocolStore.getIdentity(address) != pinned) {
        throw PeerIdentityDeferredException(address, claimed);
      }
    };
  }

  Future<DecryptionResult> _decryptBytesLocked(
    Uint8List ciphertext,
    SignalProtocolAddress sender,
    List<CryptoEvent> events, {
    bool? allowIdentityRotation,
  }) async {
    final String senderRegistrationId = sender.getName();
    _onLog?.call(LogLevel.debug, 'decryptBytes: start cipherBytes=${ciphertext.length}');

    // AM-1809 — the message type comes from the bytes, before any crypto runs
    // and without reading a session. Bytes that are neither type are malformed;
    // nothing else below can raise that kind.
    final SignalCiphertextInfo info;
    try {
      info = await _engine.inspect(ciphertext);
    } catch (e) {
      _onLog?.call(LogLevel.warn, 'decryptBytes: unreadable payload error=${e.runtimeType}');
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
          'decryptBytes: PreKeySignalMessage cipherBytes=${ciphertext.length} '
          'version=${info.messageVersion} kyber=${info.kyberPreKeyId != null}',
        );
        bytes = await _decryptPreKey(sender, info, ciphertext, allowIdentityRotation: allowIdentityRotation ?? _allowIdentityRotation);
        events.add(PeerSecureChannelRefreshed(senderRegistrationId));
      } else {
        bytes = await _engine.decrypt(_protocolStore, sender, info, ciphertext);
      }
      _onLog?.call(
        LogLevel.debug,
        'decryptBytes: decoded preKey=${info.isPreKey} version=${info.messageVersion} '
        'cipherBytes=${ciphertext.length} plaintextBytes=${bytes.length}',
      );
      return DecryptionResult(bytes: bytes, sessionRegenerated: info.isPreKey, senderRegistrationId: senderRegistrationId);
    } catch (e, st) {
      _onLog?.call(LogLevel.warn, 'decryptBytes: failed preKey=${info.isPreKey} hadSession=$hadSession error=${e.runtimeType}');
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
  /// that a replacement key belongs to the previously trusted peer, so this
  /// never replaces a pin. A verifier-accepted change is applied by
  /// [PeerIdentityGate] before the engine runs.
  Future<Uint8List> _decryptPreKey(
    SignalProtocolAddress sender,
    SignalCiphertextInfo info,
    Uint8List ciphertext, {
    required bool allowIdentityRotation,
  }) async {
    try {
      return await _engine.decrypt(_protocolStore, sender, info, ciphertext);
    } on UntrustedIdentityException catch (e) {
      final IdentityKey? claimed = e.key;
      if (!allowIdentityRotation || claimed == null) rethrow;
      _onLog?.call(LogLevel.warn, '[identityRotation] decryptBytes: REFUSED — peer identity changed, pinned identity kept');
      throw PeerIdentityRefusedException(sender, claimed);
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
      if (!_active) {
        throw StateError('Prepared receive callback expired');
      }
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
    if (!_started || !_completed) {
      throw StateError('Persistence did not await prepared receive');
    }
  }

  void checkCurrent() {
    rethrowFailure();
    if (!_active) {
      throw StateError('Prepared receive callback expired');
    }
  }

  void rethrowFailure() {
    final Object? failure = _failure;
    if (failure != null) Error.throwWithStackTrace(failure, _failureStack!);
  }

  void revoke() => _active = false;
}
