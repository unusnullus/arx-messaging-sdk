import 'package:signal_crypto/signal_types.dart';

import '../facade/crypto_event_stream.dart';
import '../facade/exceptions.dart';
import '../facade/models/remote_pre_key_data.dart';
import '../facade/peer_identity_verifier.dart';
import '../facade/pre_key_provider.dart';
import '../keys/pre_key_bundle_builder.dart';
import 'package:pipe_log/pipe_log.dart';
import '../protocol/address_parser.dart';
import '../protocol/session_service.dart';

/// A running restart, and the session it replaces.
typedef _Restart = ({Future<String?> start, Future<bool> done});

class InternalSessionManager {
  final SignalSessionService _sessionService;
  final PreKeyProvider _preKeyProvider;
  final PreKeyBundleBuilder _bundleBuilder;
  final SignalAddressParser _addressParser;
  final CryptoEventSink _eventSink;
  final LogFn? _onLog;

  /// In-flight session builds keyed by peerId. A second concurrent
  /// [ensureSession] for the same peer awaits the existing Future
  /// instead of starting a duplicate build.
  final Map<String, Future<void>> _inflight = <String, Future<void>>{};

  /// How long a peer whose bundle had no Kyber prekey is not asked again.
  /// Every bundle fetch spends one of the peer's one-time prekeys.
  static const Duration missingKyberRetryInterval = Duration(minutes: 10);

  /// The restarts of [restartUnansweredSession] that are waited for. One that takes longer than [_restartWait] is out of
  /// here, so another one can begin; it still replaces only the session it began with.
  final Map<String, _Restart> _restarts = <String, _Restart>{};

  /// Enough for a usual key fetch, and no longer: a text that waits may hold a lock of the host meanwhile.
  final Duration _restartWait;

  final Map<String, DateTime> _missingKyberUntil = <String, DateTime>{};

  /// How long a peer whose identity key the host refused is not asked again,
  /// for the same reason. A deferred key is not remembered: the host asked for
  /// another try.
  static const Duration refusedIdentityRetryInterval = Duration(minutes: 10);

  final Map<String, ({DateTime until, PeerIdentityRefusedException refusal})> _refusedIdentities =
      <String, ({DateTime until, PeerIdentityRefusedException refusal})>{};

  /// False when the host remembers refusals itself.
  final bool _rememberRefusedIdentities;
  final DateTime Function() _now;

  InternalSessionManager({
    required SignalSessionService sessionService,
    required PreKeyProvider preKeyProvider,
    required PreKeyBundleBuilder bundleBuilder,
    required SignalAddressParser addressParser,
    required CryptoEventSink eventSink,
    LogFn? onLog,
    bool rememberRefusedIdentities = true,
    DateTime Function()? now,
    Duration restartWait = const Duration(seconds: 10),
  }) : _restartWait = restartWait,
       _rememberRefusedIdentities = rememberRefusedIdentities,
       _now = now ?? DateTime.now,
       _sessionService = sessionService,
       _preKeyProvider = preKeyProvider,
       _bundleBuilder = bundleBuilder,
       _addressParser = addressParser,
       _eventSink = eventSink,
       _onLog = onLog;

  /// Ensures a session that can encrypt exists for [peerId]. No-op if one
  /// already does. A stored session libsignal will no longer encrypt on (its
  /// first message was never answered; see `SignalSessionInfo.canEncrypt`)
  /// is replaced from a fresh bundle.
  ///
  /// If another call is already building a session for the same [peerId],
  /// this call awaits the in-flight build rather than starting a duplicate.
  /// Throws [SessionNotEstablished] if pre-key fetch or session build fails,
  /// or a [PeerIdentityException] if the identity key is not admitted.
  ///
  /// A peer without a Kyber prekey throws [MissingKyberPreKeyException], and
  /// for [missingKyberRetryInterval] after that without another bundle fetch.
  /// A refused identity key does the same for [refusedIdentityRetryInterval],
  /// unless the host remembers refusals itself.
  ///
  /// Waits for a running [restartUnansweredSession]. When that fails or takes too long, the old session is used, as
  /// without a restart.
  Future<void> ensureSession(String peerId) async {
    final SignalProtocolAddress address = _addressParser.parse(peerId);
    // Nothing is written on a session that is being replaced, also when that began during the look at the session. No
    // third time: restarts that follow each other don't hold a text for ever.
    _Restart? restart = _restarts[peerId];
    if (restart != null) await restart.done.catchError((Object _) => false);
    bool usable = await _sessionService.hasUsableSession(address);
    restart = _restarts[peerId];
    if (restart != null) {
      await restart.done.catchError((Object _) => false);
      usable = await _sessionService.hasUsableSession(address);
    }
    if (usable) {
      _onLog?.call(LogLevel.debug, 'ensureSession: session already exists');
      return;
    }

    final Future<void>? existing = _inflight[peerId];
    if (existing != null) {
      _onLog?.call(LogLevel.debug, 'ensureSession: awaiting in-flight build');
      return existing;
    }

    _checkNotAwaitingKyber(address, peerId);
    _checkNotRefused(peerId);
    _onLog?.call(LogLevel.info, 'ensureSession: building new session');
    final Future<void> build = _buildSession(peerId);
    _inflight[peerId] = build;

    try {
      await build;
    } finally {
      _inflight.remove(peerId);
    }
  }

  /// Discards a peer session after a server-signaled restore/re-registration.
  /// The pinned identity and durable decision remain intact: server event
  /// authentication does not prove continuity of a replacement identity.
  /// Emits [PeerSecureChannelReset] only after successful session deletion.
  ///
  /// This reset must not turn a known peer into TOFU.
  Future<void> resetPeerSession(String peerId) async {
    final SignalProtocolAddress address = _addressParser.parse(peerId);
    await _sessionService.deleteSession(address);
    _missingKyberUntil.remove(peerId);
    _refusedIdentities.remove(peerId);
    _onLog?.call(LogLevel.info, 'resetPeerSession: deleted session (identity kept)');
    _eventSink.add(PeerSecureChannelReset(peerId));
  }

  /// PRD-235 IT-1 — resets the session for [peerId] WITHOUT clearing the pinned
  /// remote identity. Deletes the (desynced) session so a rebuild can start
  /// fresh, but leaves the stored identity in place.
  ///
  /// Explicit deletion only. [rebuildSession] instead lets SessionBuilder
  /// replace the session after validation, preserving it on refused repair.
  /// This method never clears the pin.
  ///
  /// Emits [PeerSecureChannelReset] (the channel was reset).
  Future<void> resetSessionKeepIdentity(String peerId) async {
    final SignalProtocolAddress address = _addressParser.parse(peerId);
    await _sessionService.deleteSession(address);
    _onLog?.call(LogLevel.info, 'resetSessionKeepIdentity: deleted session (identity kept)');
    _eventSink.add(PeerSecureChannelReset(peerId));
  }

  /// Fetches a fresh bundle outside the local operation lock, then rebuilds
  /// with identity rotation forbidden. SessionBuilder verifies identity and
  /// signature before writing, and archives the existing session itself.
  /// Never pre-delete it: fetch, trust, or signature failures must preserve
  /// the old pin/session and emit no reset event (AM-3210).
  ///
  /// Successful replacement shares the cipher lock through buildSession.
  /// This does not make the underlying store writes crash-atomic; cross-process
  /// coordination and durable trust enforcement remain AM-3192 prerequisites.
  Future<void> rebuildSession(String peerId) async {
    await _rebuild(peerId);
  }

  /// With [start], only that unanswered session is replaced: any other is left alone, without an event or an error.
  /// Whether there is a new session.
  Future<bool> _rebuild(String peerId, {String? start}) async {
    _checkNotAwaitingKyber(_addressParser.parse(peerId), peerId);
    _checkNotRefused(peerId);
    _onLog?.call(LogLevel.info, 'rebuildSession: fetching bundle before reset');
    final RemotePreKeyData bundle;
    try {
      bundle = await _preKeyProvider.fetchPreKeys(peerId);
    } catch (e) {
      _onLog?.call(LogLevel.warn, 'rebuildSession: pre-key fetch failed — leaving existing session intact error=${e.runtimeType}');
      throw SessionNotEstablished(peerId: peerId, reason: e.toString());
    }

    if (start != null && await _sessionService.unansweredStart(_addressParser.parse(peerId)) != start) return false;
    if (!bundle.hasKyberPreKey) _missingKyberUntil[peerId] = _now().add(missingKyberRetryInterval);

    try {
      if (!await _buildSessionFromBundle(peerId, bundle, allowIdentityRotation: false, start: start)) return false;
    } on PeerIdentityRefusedException catch (refusal) {
      _rememberRefusal(peerId, refusal);
      rethrow;
    }
    _eventSink.add(PeerSecureChannelReset(peerId));
    _onLog?.call(LogLevel.info, 'rebuildSession: success');
    return true;
  }

  /// Starts again ([rebuildSession]) when the session with [peerId] was started here and never answered: when the peer
  /// starts one too, libsignal keeps the one with the higher id. One restart at a time per peer, and [ensureSession]
  /// waits for it. A session that is answered, removed or replaced meanwhile is left alone. If this throws, the session
  /// is as before; after [_restartWait] it throws too, but the restart may still end later.
  ///
  /// False when there was nothing to start again.
  Future<bool> restartUnansweredSession(String peerId) async {
    // The session that is there now is meant, also after the wait for another restart.
    final Future<String?> start = _sessionService.unansweredStart(_addressParser.parse(peerId));
    for (_Restart? running = _restarts[peerId]; running != null; running = _restarts[peerId]) {
      final String? asked = await start;
      if (asked == null) return false;
      if (await running.start.catchError((Object _) => null) == asked) return running.done;
      await running.done.catchError((Object _) => false);
    }
    final Future<bool> done = _restart(peerId, start)
        .timeout(
          _restartWait,
          onTimeout: () => throw SessionNotEstablished(peerId: peerId, reason: 'the restart takes too long'),
        )
        .whenComplete(() {
          _restarts.remove(peerId);
        });
    _restarts[peerId] = (start: start, done: done);
    return done;
  }

  Future<bool> _restart(String peerId, Future<String?> start) async {
    final String? asked = await start;
    // Looked at once more before the fetch, which spends a one-time prekey of the peer.
    if (asked == null || await _sessionService.unansweredStart(_addressParser.parse(peerId)) != asked) return false;
    return _rebuild(peerId, start: asked);
  }

  /// Establishes a session for [peerId] from an already-fetched [bundle]
  /// (e.g. a sibling device's `signal_identities` entry from `me/presence`),
  /// instead of fetching pre-keys via the [PreKeyProvider]. Used by multi-device
  /// inter-device session establishment (PRD-153D), where all sibling bundles
  /// arrive in a single presence call.
  ///
  /// No-op if a session already exists — this preserves the live Double Ratchet
  /// rather than clobbering it. Coalesces concurrent builds for the same
  /// [peerId] like [ensureSession]. Throws [SessionNotEstablished] on failure.
  Future<void> ensureSessionWithBundle(String peerId, RemotePreKeyData bundle) async {
    final SignalProtocolAddress address = _addressParser.parse(peerId);
    if (await _sessionService.hasUsableSession(address)) {
      _onLog?.call(LogLevel.debug, 'ensureSessionWithBundle: session already exists');
      return;
    }

    final Future<void>? existing = _inflight[peerId];
    if (existing != null) {
      _onLog?.call(LogLevel.debug, 'ensureSessionWithBundle: awaiting in-flight build');
      return existing;
    }

    _onLog?.call(LogLevel.info, 'ensureSessionWithBundle: building new session');
    final Future<void> build = _buildSessionFromBundle(peerId, bundle);
    _inflight[peerId] = build;

    try {
      await build;
    } finally {
      _inflight.remove(peerId);
    }
  }

  /// Removes the session for a removed sibling device without emitting a
  /// reset event. Preserve its identity pin and durable decision so reuse of
  /// the same device address cannot silently become first-use trust.
  /// This is session teardown, not device revocation or an account data wipe.
  Future<void> deleteSession(String peerId) async {
    final SignalProtocolAddress address = _addressParser.parse(peerId);
    await _sessionService.deleteSession(address);
    _onLog?.call(LogLevel.info, 'deleteSession: removed session (identity kept)');
  }

  /// [allowIdentityRotation] is forwarded verbatim to
  /// [SignalSessionService.buildSession]. It stays `true` for the authenticated
  /// callers ([ensureSessionWithBundle], the multi-device sibling establish) and
  /// is `false` only for the unauthenticated heal ([rebuildSession]).
  ///
  /// With [start], see [SignalSessionService.replaceUnansweredSession]; false when it replaced nothing.
  Future<bool> _buildSessionFromBundle(String peerId, RemotePreKeyData bundle, {bool allowIdentityRotation = true, String? start}) async {
    try {
      final SignalProtocolAddress address = _addressParser.parse(peerId);
      _requireKyber(address, peerId, bundle);
      final PreKeyBundle preKeyBundle = _bundleBuilder.buildFromRemoteData(peerId: peerId, data: bundle);
      if (start == null) {
        await _sessionService.buildSession(address, preKeyBundle, allowIdentityRotation: allowIdentityRotation, binding: bundle.binding);
      } else if (!await _sessionService.replaceUnansweredSession(address, preKeyBundle, start: start, binding: bundle.binding)) {
        return false;
      }
      _missingKyberUntil.remove(peerId);
      _refusedIdentities.remove(peerId);
      _onLog?.call(LogLevel.info, '_buildSessionFromBundle: success');
      return true;
    } on PeerIdentityException {
      _onLog?.call(LogLevel.warn, '_buildSessionFromBundle: peer identity not admitted');
      rethrow;
    } on MissingKyberPreKeyException {
      rethrow;
    } on UntrustedIdentityException {
      // Only a path that may not replace a pin (the heal) reaches this.
      const String reason = 'untrusted identity (rotation not permitted on this path)';
      _onLog?.call(
        LogLevel.warn,
        '[identityRotation] _buildSessionFromBundle: bundle identity differs from the pinned identity — '
        '$reason, session NOT rebuilt',
      );
      throw SessionNotEstablished(peerId: peerId, reason: reason);
    } catch (e) {
      _onLog?.call(LogLevel.warn, '_buildSessionFromBundle: failed error=${e.runtimeType}');
      throw SessionNotEstablished(peerId: peerId, reason: e.toString());
    }
  }

  Future<void> _buildSession(String peerId) async {
    try {
      final SignalProtocolAddress address = _addressParser.parse(peerId);
      // A session that is there can no longer encrypt. A restart may replace it first: then the new one stays.
      final String? expired = await _sessionService.unansweredStart(address);
      if (expired != null && await _sessionService.hasUsableSession(address)) return;
      _onLog?.call(LogLevel.debug, '_buildSession: fetching remote pre-keys');
      final RemotePreKeyData remoteKeys = await _preKeyProvider.fetchPreKeys(peerId);
      _onLog?.call(
        LogLevel.debug,
        '_buildSession: remote pre-keys received '
        'signedPreKeyId=${remoteKeys.signedPreKeyId} '
        'oneTimePreKeyId=${remoteKeys.oneTimePreKeyId ?? 'none'} '
        'hasOneTimePreKey=${remoteKeys.publicOneTimePreKey != null}',
      );
      // Only a fetched bundle starts the wait: it is what spends a prekey.
      if (!remoteKeys.hasKyberPreKey) _missingKyberUntil[peerId] = _now().add(missingKyberRetryInterval);
      _requireKyber(address, peerId, remoteKeys);
      final PreKeyBundle bundle = _bundleBuilder.buildFromRemoteData(peerId: peerId, data: remoteKeys);
      final bool isReplaced =
          expired != null &&
          await _sessionService.replaceUnansweredSession(
            address,
            bundle,
            start: expired,
            allowIdentityRotation: true,
            binding: remoteKeys.binding,
          );
      if (!isReplaced && (expired == null || !await _sessionService.hasUsableSession(address))) {
        await _sessionService.buildSession(address, bundle, binding: remoteKeys.binding);
      }
      _onLog?.call(LogLevel.info, '_buildSession: success');
    } on PeerIdentityException catch (e) {
      _onLog?.call(LogLevel.warn, '_buildSession: peer identity not admitted');
      if (e is PeerIdentityRefusedException) {
        _rememberRefusal(peerId, e);
      }
      rethrow;
    } on MissingKyberPreKeyException {
      rethrow;
    } catch (e) {
      _onLog?.call(LogLevel.warn, '_buildSession: failed error=${e.runtimeType}');
      throw SessionNotEstablished(peerId: peerId, reason: e.toString());
    }
  }

  /// Refuses a bundle without a Kyber prekey before the identity verifier or
  /// the engine sees it.
  void _requireKyber(SignalProtocolAddress address, String peerId, RemotePreKeyData bundle) {
    if (!bundle.hasKyberPreKey) _refuseMissingKyber(address, peerId);
  }

  void _checkNotAwaitingKyber(SignalProtocolAddress address, String peerId) {
    final DateTime? until = _missingKyberUntil[peerId];
    if (until != null && _now().isBefore(until)) _refuseMissingKyber(address, peerId);
  }

  void _rememberRefusal(String peerId, PeerIdentityRefusedException refusal) {
    if (!_rememberRefusedIdentities) return;
    _refusedIdentities[peerId] = (until: _now().add(refusedIdentityRetryInterval), refusal: refusal);
  }

  void _checkNotRefused(String peerId) {
    final ({DateTime until, PeerIdentityRefusedException refusal})? refused = _refusedIdentities[peerId];
    if (refused != null && _now().isBefore(refused.until)) {
      throw refused.refusal;
    }
  }

  Never _refuseMissingKyber(SignalProtocolAddress address, String peerId) {
    _onLog?.call(LogLevel.warn, 'session refused: the peer has no Kyber prekey');
    _eventSink.add(PeerMissingKyberPreKey(peerId));
    throw MissingKyberPreKeyException(address);
  }
}
