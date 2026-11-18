import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' hide SignalProtocolStore;

import '../facade/crypto_event_stream.dart';
import '../facade/exceptions.dart';
import '../facade/models/remote_pre_key_data.dart';
import '../facade/pre_key_provider.dart';
import '../keys/pre_key_bundle_builder.dart';
import 'package:pipe_log/pipe_log.dart';
import '../protocol/address_parser.dart';
import '../protocol/session_service.dart';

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

  InternalSessionManager({
    required SignalSessionService sessionService,
    required PreKeyProvider preKeyProvider,
    required PreKeyBundleBuilder bundleBuilder,
    required SignalAddressParser addressParser,
    required CryptoEventSink eventSink,
    LogFn? onLog,
  }) : _sessionService = sessionService,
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
  /// Throws [SessionNotEstablished] if pre-key fetch or session build fails.
  Future<void> ensureSession(String peerId) async {
    final SignalProtocolAddress address = _addressParser.parse(peerId);
    if (await _sessionService.hasUsableSession(address)) {
      _onLog?.call(LogLevel.debug, 'ensureSession: session already exists peerId=$peerId');
      return;
    }

    final Future<void>? existing = _inflight[peerId];
    if (existing != null) {
      _onLog?.call(LogLevel.debug, 'ensureSession: awaiting in-flight build peerId=$peerId');
      return existing;
    }

    _onLog?.call(LogLevel.info, 'ensureSession: building new session peerId=$peerId');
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
  /// Session establishment still has its legacy rotation policy until AM-3192
  /// integrates approval. This reset must not turn a known peer into TOFU.
  Future<void> resetPeerSession(String peerId) async {
    final SignalProtocolAddress address = _addressParser.parse(peerId);
    await _sessionService.deleteSession(address);
    _onLog?.call(LogLevel.info, 'resetPeerSession: deleted session (identity kept) peerId=$peerId');
    _eventSink.add(PeerSecureChannelReset(peerId));
  }

  /// PRD-235 IT-1 — resets the session for [peerId] WITHOUT clearing the pinned
  /// remote identity. Deletes the (desynced) session so a rebuild can start
  /// fresh, but leaves the stored identity in place.
  ///
  /// Explicit deletion only. [rebuildSession] instead lets SessionBuilder
  /// replace the session after validation, preserving it on refused repair.
  /// This method never clears the pin; automatic rotation elsewhere still
  /// needs to be removed under AM-3192.
  ///
  /// Emits [PeerSecureChannelReset] (the channel was reset).
  Future<void> resetSessionKeepIdentity(String peerId) async {
    final SignalProtocolAddress address = _addressParser.parse(peerId);
    await _sessionService.deleteSession(address);
    _onLog?.call(LogLevel.info, 'resetSessionKeepIdentity: deleted session (identity kept) peerId=$peerId');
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
    _onLog?.call(LogLevel.info, 'rebuildSession: fetching bundle before reset peerId=$peerId');
    final RemotePreKeyData bundle;
    try {
      bundle = await _preKeyProvider.fetchPreKeys(peerId);
    } catch (e) {
      _onLog?.call(LogLevel.warn, 'rebuildSession: pre-key fetch failed — leaving existing session intact peerId=$peerId error=$e');
      throw SessionNotEstablished(peerId: peerId, reason: e.toString());
    }

    await _buildSessionFromBundle(peerId, bundle, allowIdentityRotation: false);
    _eventSink.add(PeerSecureChannelReset(peerId));
    _onLog?.call(LogLevel.info, 'rebuildSession: success peerId=$peerId');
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
      _onLog?.call(LogLevel.debug, 'ensureSessionWithBundle: session already exists peerId=$peerId');
      return;
    }

    final Future<void>? existing = _inflight[peerId];
    if (existing != null) {
      _onLog?.call(LogLevel.debug, 'ensureSessionWithBundle: awaiting in-flight build peerId=$peerId');
      return existing;
    }

    _onLog?.call(LogLevel.info, 'ensureSessionWithBundle: building new session peerId=$peerId');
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
    _onLog?.call(LogLevel.info, 'deleteSession: removed session (identity kept) peerId=$peerId');
  }

  /// AM-1720 Phase 1a — [allowIdentityRotation] is forwarded verbatim to
  /// [SignalSessionService.buildSession]. It stays `true` for the authenticated
  /// callers ([ensureSessionWithBundle], the multi-device sibling establish) and
  /// is `false` only for the unauthenticated heal ([rebuildSession]).
  Future<void> _buildSessionFromBundle(String peerId, RemotePreKeyData bundle, {bool allowIdentityRotation = true}) async {
    try {
      final SignalProtocolAddress address = _addressParser.parse(peerId);
      final PreKeyBundle preKeyBundle = _bundleBuilder.buildFromRemoteData(peerId: peerId, data: bundle);
      await _sessionService.buildSession(address, preKeyBundle, allowIdentityRotation: allowIdentityRotation);
      _onLog?.call(LogLevel.info, '_buildSessionFromBundle: success peerId=$peerId');
    } on UntrustedIdentityException {
      // The bundle's identity differs from the pinned one. WHY we ended up here
      // depends on the path, and the two cases must not be conflated:
      //
      //  * rotation NOT permitted — the unauthenticated heal. Expected, and the
      //    whole point of Phase 1a: the pin is kept and the session is not
      //    rebuilt.
      //  * rotation permitted — an authenticated caller whose rotate-and-retry
      //    inside `buildSession` ALSO failed. That is a genuine anomaly, not a
      //    policy decision, and reporting it as "rotation not permitted" would
      //    send whoever reads the log looking for a gate that was never closed.
      //
      // Either way: peer id only, never key material, and callers still see the
      // normal SessionNotEstablished contract.
      final String reason = allowIdentityRotation
          ? 'untrusted identity (rotation permitted, but the retry after rotation also failed)'
          : 'untrusted identity (rotation not permitted on this path)';
      _onLog?.call(
        LogLevel.warn,
        '[identityRotation] _buildSessionFromBundle: bundle identity differs from the pinned identity — '
        '$reason, session NOT rebuilt peerId=$peerId',
      );
      throw SessionNotEstablished(peerId: peerId, reason: reason);
    } catch (e) {
      _onLog?.call(LogLevel.warn, '_buildSessionFromBundle: failed peerId=$peerId error=$e');
      throw SessionNotEstablished(peerId: peerId, reason: e.toString());
    }
  }

  Future<void> _buildSession(String peerId) async {
    try {
      _onLog?.call(LogLevel.debug, '_buildSession: fetching remote pre-keys peerId=$peerId');
      final RemotePreKeyData remoteKeys = await _preKeyProvider.fetchPreKeys(peerId);
      _onLog?.call(
        LogLevel.debug,
        '_buildSession: remote pre-keys received peerId=$peerId '
        'signedPreKeyId=${remoteKeys.signedPreKeyId} '
        'oneTimePreKeyId=${remoteKeys.oneTimePreKeyId ?? 'none'} '
        'hasOneTimePreKey=${remoteKeys.publicOneTimePreKey != null}',
      );
      final SignalProtocolAddress address = _addressParser.parse(peerId);
      final PreKeyBundle bundle = _bundleBuilder.buildFromRemoteData(peerId: peerId, data: remoteKeys);
      await _sessionService.buildSession(address, bundle);
      _onLog?.call(LogLevel.info, '_buildSession: success peerId=$peerId');
    } catch (e) {
      _onLog?.call(LogLevel.warn, '_buildSession: failed peerId=$peerId error=$e');
      throw SessionNotEstablished(peerId: peerId, reason: e.toString());
    }
  }
}
