import 'dart:async';
import 'dart:io';
import 'dart:typed_data';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/signal_crypto_lifecycle.dart' show SignedPreKeyRotationPayload;

import 'adapters/crypto_event_adapter.dart';
import 'adapters/crypto_payload_adapter.dart';
import 'adapters/crypto_prekey_adapter.dart';
import 'adapters/crypto_registration_adapter.dart';
import 'adapters/crypto_session_adapter.dart';
import 'adapters/file_encryption_service_impl.dart';
import 'adapters/signal_event_codec.dart';
import 'secure_messenger.dart';
import 'types/file_encryption_result.dart';
import 'types/secure_channel_event.dart';
import 'types/secure_messenger_suspend_outcome.dart';
import 'types/signal_event_types.dart';
import 'post_quantum_key_lifecycle.dart';

/// Composes [CommPipe] with all crypto adapters into a single facade.
///
/// Every [SecureMessenger] method delegates to the appropriate internal
/// component. The app never sees CommPipe, codecs, or adapters.
class SecureMessengerImpl
    implements
        SecureMessenger,
        CheckedInboundQueueSettlement,
        DecodedInboundParking,
        RecipientScopedDeliveryTracking,
        PostQuantumKeyLifecycle {
  final CommPipe _commPipe;
  final CryptoRegistrationAdapter _registration;
  final CryptoPreKeyAdapter _preKeys;
  final CryptoSessionAdapter _session;
  final CryptoEventAdapter _events;
  final CryptoPayloadAdapter _payload;
  final FileEncryptionServiceImpl _fileEncryption;
  final Future<void> Function()? _wipeProtocolStore;
  final LogFn? _onLog;

  StreamSubscription<Envelope>? _preKeySubscription;

  /// PRD-97 §3.F — concurrent callers of [start] coalesce onto a single
  /// in-flight future. This eliminates the locked-phone accept race
  /// against the cold-start `BackgroundServicesLauncher.initCommPipe`.
  ///
  /// Cleared on completion (success or error) so a subsequent [stop] +
  /// [start] cycle gets a fresh transport connect.
  Future<void>? _startInFlight;

  /// PRD-235 IT-7 — proactive OPK self-check knobs. Replenish when the local
  /// one-time pre-key pool drops below [_lowPreKeyWatermark]; re-check on start
  /// and every [_preKeyReplenishInterval]. [_preKeyReplenishBackoff] is the base
  /// delay for the exponential retry ladder on a failed upload.
  final int _lowPreKeyWatermark;
  final Duration _preKeyReplenishInterval;
  final Duration _preKeyReplenishBackoff;
  Timer? _preKeyCheckTimer;

  /// AM-1261 — serialises pre-key replenishment. All three triggers
  /// (`low_prekeys` push, start/timer self-check, and their own backoff
  /// retries) funnel through [_replenishWithBackoff]; without this two
  /// generate→upload→commit runs could interleave, both read the same local
  /// `getLastPreKeyId`, and mint the SAME pre-key ids with DIFFERENT key
  /// material — corrupting the server/local pool so every new inbound session
  /// fails X3DH. Concurrent triggers coalesce onto the single in-flight run.
  Future<void>? _replenishInFlight;

  /// AM-1261 — one-time repair of a server one-time-pre-key pool corrupted
  /// before the replenish-race fix shipped. When [_shouldResyncPreKeys] returns
  /// true on start, the device forces one full replenishment — generating a
  /// fresh full batch and letting the server (which REPLACEs its pool with
  /// exactly what is sent) overwrite the bad material.
  /// A forced full batch is used rather than re-uploading the surviving local
  /// keys because the count is what matters under REPLACE: a depleted device
  /// would otherwise shrink the server pool to its remainder. It also fires
  /// unconditionally (the corruption leaves the local COUNT healthy, so the
  /// low-watermark self-check never triggers). [_onPreKeyResyncComplete] then
  /// persists the done-flag so it never repeats. Both null → resync disabled
  /// (e.g. in tests).
  final Future<bool> Function()? _shouldResyncPreKeys;
  final Future<void> Function()? _onPreKeyResyncComplete;

  SecureMessengerImpl({
    required CommPipe commPipe,
    required CryptoRegistrationAdapter registration,
    required CryptoPreKeyAdapter preKeys,
    required CryptoSessionAdapter session,
    required CryptoEventAdapter events,
    required CryptoPayloadAdapter payload,
    required FileEncryptionServiceImpl fileEncryption,
    Future<void> Function()? wipeProtocolStore,
    LogFn? onLog,
    int lowPreKeyWatermark = 20,
    Duration preKeyReplenishInterval = const Duration(hours: 6),
    Duration preKeyReplenishBackoff = const Duration(seconds: 2),
    Future<bool> Function()? shouldResyncPreKeys,
    Future<void> Function()? onPreKeyResyncComplete,
  }) : _commPipe = commPipe,
       _registration = registration,
       _preKeys = preKeys,
       _session = session,
       _events = events,
       _payload = payload,
       _fileEncryption = fileEncryption,
       _wipeProtocolStore = wipeProtocolStore,
       _onLog = onLog,
       _lowPreKeyWatermark = lowPreKeyWatermark,
       _preKeyReplenishInterval = preKeyReplenishInterval,
       _preKeyReplenishBackoff = preKeyReplenishBackoff,
       _shouldResyncPreKeys = shouldResyncPreKeys,
       _onPreKeyResyncComplete = onPreKeyResyncComplete;

  // ── Messaging ──────────────────────────────────────────────────

  @override
  Future<Map<String, SendTicket>> send({
    required EventType type,
    required Map<String, dynamic> payload,
    required List<String> recipients,
    Map<String, dynamic> metadata = const <String, dynamic>{},
    String? eventId,
    SendOptions options = SendOptions.defaults,
  }) => _commPipe.send(type: type, payload: payload, recipients: recipients, metadata: metadata, eventId: eventId, options: options);

  @override
  Future<SendTicket?> restoreRecipientTicket(String eventId, String recipientAddr) =>
      _commPipe.restoreRecipientTicket(eventId, recipientAddr);

  @override
  SendTicket? getRecipientTicket(String eventId, String recipientAddr) => _commPipe.getRecipientTicket(eventId, recipientAddr);

  @override
  bool cancelRecipient(String eventId, String recipientAddr) => _commPipe.cancelRecipient(eventId, recipientAddr);

  @override
  Future<Map<String, SendTicket>> sendGroupMessage({
    required EventType type,
    required Map<String, dynamic> payload,
    required String groupId,
    required String selfId,
    required List<String> recipients,
    Map<String, dynamic> metadata = const <String, dynamic>{},
    SendOptions options = SendOptions.defaults,
  }) async {
    // Encrypt ONCE (group cipher + groupId frame); the blob is then fanned out
    // unchanged to every recipient — the codec's per-recipient encode is a
    // pass-through of this pre-encoded blob.
    final String blob = await _payload.encodeGroupMessage(payload, groupId: groupId, selfId: selfId);
    return _commPipe.send(
      type: type,
      payload: <String, dynamic>{SignalEventCodec.groupBlobPayloadKey: blob},
      recipients: recipients,
      // PRD-154 — tag the wire event as Sender-Key encrypted. Receivers route by
      // the blob frame, but the marker is carried for the server / observability.
      metadata: <String, dynamic>{...metadata, 'encryptionType': 'sk'},
      options: options,
    );
  }

  @override
  Stream<Envelope> on(EventChannel channel, {Set<EventType>? types}) => _commPipe.on(channel, types: types);

  @override
  Future<void> flush() => _commPipe.flush();

  @override
  Future<void> confirmInboundCommitted(String eventId) => _commPipe.confirmInboundCommitted(eventId);

  @override
  Future<InboundQueueSettlementResult> confirmInboundCommittedChecked(String eventId) => _commPipe.confirmInboundCommittedChecked(eventId);

  @override
  Future<void> confirmInboundFailed(String eventId, String reason) => _commPipe.confirmInboundFailed(eventId, reason);

  /// AM-3856 — see `CommPipe.parkDecodedInbound`. Call before [shutdown].
  @override
  Future<int> parkDecodedInbound(List<Envelope> envelopes) => _commPipe.parkDecodedInbound(envelopes);

  @override
  Future<String> generateEventId() => _commPipe.generateEventId();

  // ── Raw payload encryption ──────────────────────────────────────

  @override
  Future<Uint8List> encryptPayload(String peerId, Uint8List plaintext) => _payload.encryptPayload(peerId, plaintext);

  @override
  Future<Uint8List> decryptPayload(String senderId, Uint8List ciphertext) => _payload.decryptPayload(senderId, ciphertext);

  // ── Delivery tracking ──────────────────────────────────────────

  @override
  Stream<StatusChangeEvent> onStatusChange() => _commPipe.onStatusChange();

  @override
  SendTicket? getTicket(String eventId) => _commPipe.getTicket(eventId);

  @override
  Future<int> cancelPendingSendsByMetadata(String metadataKey, String metadataValue) =>
      _commPipe.cancelPendingByMetadata(metadataKey, metadataValue);

  @override
  void markDelivered(String eventId) => _commPipe.markDelivered(eventId);

  // ── Connection lifecycle ───────────────────────────────────────

  @override
  Future<void> start() {
    // PRD-97 §3.F — idempotent / serialised start. Two concurrent
    // callers must observe the same in-flight future so the underlying
    // `CommPipe.start()` runs exactly once. A subsequent [start] after
    // the in-flight one settles (success or failure) is free to retry
    // the connection.
    //
    // We drive the deduped future through a [Completer] so that the
    // cleanup chain (clearing `_startInFlight`) does not have to
    // attach a second listener to the underlying `_doStart()` future
    // — that second listener would otherwise surface an unhandled
    // error when the transport throws, even though both real callers
    // do attach error handlers.
    // PRD-235 IT-3 — already connected → no-op. AppLifecycleTracker calls
    // start() on every `resumed`; without this an already-live transport is
    // torn down and rebuilt, which re-runs InboundPipe.start()/requeueInFlight
    // and manufactures the duplicate storm. This is the robust backstop that
    // covers every call site, not just the lifecycle one.
    if (_commPipe.connectionState == CommPipeConnectionState.connected) {
      return Future<void>.value();
    }

    final Future<void>? existing = _startInFlight;
    if (existing != null) {
      return existing;
    }

    final Completer<void> completer = Completer<void>();
    _startInFlight = completer.future;

    _doStart().then<void>(
      (void _) {
        if (identical(_startInFlight, completer.future)) {
          _startInFlight = null;
        }
        completer.complete();
      },
      onError: (Object error, StackTrace stack) {
        if (identical(_startInFlight, completer.future)) {
          _startInFlight = null;
        }
        completer.completeError(error, stack);
      },
    );

    return completer.future;
  }

  Future<void> _doStart() async {
    await _commPipe.start();
    // PRD-235 IT-3 — cancel any prior subscription before re-listening so a
    // second start() cannot stack a duplicate `_onLowPrekeys` handler.
    await _preKeySubscription?.cancel();
    _preKeySubscription = _commPipe.on(EventChannel.other, types: <EventType>{SignalEventTypes.lowPrekeysCount}).listen(_onLowPrekeys);

    // PRD-235 IT-7 — proactive OPK replenishment. The server's `low_prekeys`
    // push is the primary trigger, but it is a single best-effort signal; if it
    // is missed the pool can silently drain to zero and every new inbound
    // session then fails to build (message loss). Self-check on start and on a
    // slow timer so the pool refills regardless. The check is a local COUNT —
    // it only touches the network when actually below the watermark.
    unawaited(_replenishIfLow());
    _preKeyCheckTimer?.cancel();
    _preKeyCheckTimer = Timer.periodic(_preKeyReplenishInterval, (Timer _) => unawaited(_replenishIfLow()));

    // AM-1261 — one-time repair of a pre-fix-corrupted server OTP pool.
    unawaited(_maybeResyncPreKeys());
  }

  @override
  void stop() {
    _preKeySubscription?.cancel();
    _preKeySubscription = null;
    _preKeyCheckTimer?.cancel();
    _preKeyCheckTimer = null;
    // Drop any in-flight [start] so a subsequent [start] after background
    // stop/suspend does not await a dead transport future (iOS silent-push wake).
    _startInFlight = null;
    _commPipe.stop();
  }

  @override
  Future<SecureMessengerSuspendOutcome> quiesceForSuspend({
    bool stopTransports = true,
    bool haltInboundPass = false,
    Duration drainTimeout = const Duration(seconds: 2),
  }) async {
    if (stopTransports) {
      _preKeySubscription?.cancel();
      _preKeySubscription = null;
      _preKeyCheckTimer?.cancel();
      _preKeyCheckTimer = null;
      _startInFlight = null;
    }
    final CommPipeSuspendOutcome pipe = await _commPipe.quiesceForSuspend(
      stopTransports: stopTransports,
      haltInboundPass: haltInboundPass,
      drainTimeout: drainTimeout,
    );
    final KeyDbSuspendOutcome keys = await SignalKeyDatabase.quiesceAllForSuspend();
    return SecureMessengerSuspendOutcome(
      pipe: pipe,
      keyDbDrained: keys.drained,
      keyDbDrainMs: keys.drainMs,
      keyDbCheckpointed: keys.checkpointed,
    );
  }

  @override
  Future<void> resumeFromSuspend() async {
    await _commPipe.resumeFromSuspend();
    await SignalKeyDatabase.resumeAllFromSuspend();
  }

  @override
  Future<void> reclaimEventStoreWal({bool truncate = false}) => _commPipe.reclaimWal(truncate: truncate);

  @override
  Future<void> waitForConnection({Duration timeout = const Duration(seconds: 10)}) => _commPipe.waitForConnection(timeout: timeout);

  @override
  CommPipeConnectionState get connectionState => _commPipe.connectionState;

  @override
  Stream<CommPipeConnectionState> onConnectionState() => _commPipe.onConnectionState();

  @override
  Future<int> drainPending({Duration timeout = const Duration(seconds: 5)}) => _commPipe.drainPending(timeout: timeout);

  @override
  Future<void> forceRealtimeReconnect({String reason = 'host-request'}) => _commPipe.forceRealtimeReconnect(reason: reason);

  // ── Registration ───────────────────────────────────────────────

  @override
  Future<Map<String, dynamic>> generateRegistrationFields() => _registration.generateRegistrationFields();

  @override
  Future<void> onRegistrationConfirmed(String address) => _registration.onRegistrationConfirmed(address);

  // ── PostQuantumKeyLifecycle (AM-1809) ──────────────────────────

  @override
  void dropPendingKyberLastResortKey() => _registration.dropPendingKyberLastResortKey();

  @override
  Future<bool> isKyberCapable() => _preKeys.isKyberCapable();

  @override
  Future<int?> currentSignedPreKeyTimestampMs() => _preKeys.currentSignedPreKeyTimestampMs();

  @override
  Future<bool> hasPendingSignedPreKeyRotation() => _preKeys.hasPendingSignedPreKeyRotation();

  @override
  Future<SignedPreKeyRotationPayload> generateSignedPreKeyRotation() => _preKeys.generateSignedPreKeyRotation();

  /// A device that just became Kyber-capable has no one-time Kyber prekeys
  /// yet, so the commit is followed by the usual low-pool check.
  @override
  Future<void> commitSignedPreKeyRotation(SignedPreKeyRotationPayload rotation) async {
    await _preKeys.commitSignedPreKeyRotation(rotation);
    unawaited(_replenishIfLow());
  }

  // ── Peer lifecycle ─────────────────────────────────────────────

  @override
  Future<void> onPeerRestored(String peerId) => _session.onPeerRestored(peerId);

  @override
  Future<void> rebuildPeerSession(String peerId) => _session.rebuildPeerSession(peerId);

  @override
  Future<void> ensureSessionWithBundle({
    required String peerId,
    required String identityKey,
    required String signedPreKey,
    required int signedPreKeyId,
    required String signedPreKeySignature,
    String? oneTimePreKey,
    int? oneTimePreKeyId,
  }) => _session.ensureSessionWithBundle(
    peerId: peerId,
    identityKey: identityKey,
    signedPreKey: signedPreKey,
    signedPreKeyId: signedPreKeyId,
    signedPreKeySignature: signedPreKeySignature,
    oneTimePreKey: oneTimePreKey,
    oneTimePreKeyId: oneTimePreKeyId,
  );

  @override
  Future<void> removeSession(String peerId) => _session.removeSession(peerId);

  // ── File attachments ───────────────────────────────────────────

  @override
  Future<FileEncryptionResult> encryptFile({required File file, required String messageId}) =>
      _fileEncryption.encryptFile(file: file, messageId: messageId);

  @override
  Future<File> decryptFile({required File encryptedFile, required String outputPath, required String fileEncryptionKey}) =>
      _fileEncryption.decryptFile(encryptedFile: encryptedFile, outputPath: outputPath, fileEncryptionKey: fileEncryptionKey);

  // ── Secure channel events ─────────────────────────────────────

  @override
  Stream<SecureChannelEvent> onSecureChannelEvent() => _events.onSecureChannelEvent();

  // ── Data wipe ──────────────────────────────────────────────────

  @override
  Future<void> wipeAllData() async {
    _onLog?.call(LogLevel.info, 'SecureMessengerImpl.wipeAllData: clearing event store + protocol store');
    try {
      await _commPipe.clearStore();
    } catch (e) {
      _onLog?.call(LogLevel.error, 'SecureMessengerImpl.wipeAllData: event store clear failed: $e');
      rethrow;
    }
    final Future<void> Function()? wipeProtocolStore = _wipeProtocolStore;
    if (wipeProtocolStore == null) {
      _onLog?.call(LogLevel.warn, 'SecureMessengerImpl.wipeAllData: no protocol-store wiper registered, skipping');
      return;
    }
    try {
      await wipeProtocolStore();
    } catch (e) {
      _onLog?.call(LogLevel.error, 'SecureMessengerImpl.wipeAllData: protocol store clear failed: $e');
      rethrow;
    }
  }

  // ── Teardown ───────────────────────────────────────────────────

  @override
  Future<void> shutdown() async {
    _preKeySubscription?.cancel();
    _preKeySubscription = null;
    _preKeyCheckTimer?.cancel();
    _preKeyCheckTimer = null;
    await _commPipe.shutdown();
  }

  @override
  void dispose() {
    _preKeySubscription?.cancel();
    _preKeySubscription = null;
    _preKeyCheckTimer?.cancel();
    _preKeyCheckTimer = null;
    _commPipe.dispose();
  }

  // ── Internal ──────────────────────────────────────────────────

  Future<void> _onLowPrekeys(Envelope envelope) async {
    // PRD-235 IT-7 — the server's low-prekeys push must not be swallowed on a
    // single transient failure; retry with backoff so a lone 502 does not leave
    // the pool un-replenished until the next push (which may never come).
    try {
      await _replenishWithBackoff();
    } catch (e) {
      _onLog?.call(LogLevel.error, 'SecureMessengerImpl._onLowPrekeys failed after retries: $e');
    }
  }

  /// PRD-235 IT-7 — top up the OPK pool if it has drained below the watermark.
  /// Cheap when healthy: a local count, network only when actually low.
  Future<void> _replenishIfLow() async {
    try {
      final int count = await _preKeys.oneTimePreKeyCount();
      // AM-1809 — a Kyber-capable device keeps a second pool, refilled by the
      // same upload. Null for a device without Kyber keys.
      final int? kyberCount = await _preKeys.kyberPreKeyCount();
      if (count >= _lowPreKeyWatermark && (kyberCount == null || kyberCount >= _lowPreKeyWatermark)) {
        return;
      }
      _onLog?.call(
        LogLevel.info,
        'SecureMessengerImpl: prekey pool low (ec=$count kyber=${kyberCount ?? 'none'} watermark=$_lowPreKeyWatermark) — replenishing',
      );
      // PRD-235B Phase A — pool-health marker ([M235] prefix → filterable in Talker).
      _onLog?.call(LogLevel.warn, '[M235] opk_low {count: $count, kyber: ${kyberCount ?? -1}, watermark: $_lowPreKeyWatermark}');
      await _replenishWithBackoff();
      _onLog?.call(LogLevel.info, '[M235] opk_replenish {trigger: self_check}');
    } catch (e) {
      _onLog?.call(LogLevel.error, 'SecureMessengerImpl._replenishIfLow failed: $e');
    }
  }

  /// AM-1261 — runs the one-time OTP resync exactly once per device. Gated by
  /// the host-persisted [_shouldResyncPreKeys] flag so it repairs a pre-fix
  /// corrupted server pool on the first start after the fix ships and never
  /// again. Forces one full replenish through [_replenishWithBackoff] so it
  /// generates a fresh full batch (never the depleted local remainder, which
  /// under a REPLACE server would shrink the pool) and coalesces with any
  /// concurrent replenish rather than racing it. Best-effort: on failure the
  /// done-flag stays unset so a later start retries. Never rethrows — it must
  /// not fail start().
  Future<void> _maybeResyncPreKeys() async {
    final Future<bool> Function()? shouldResync = _shouldResyncPreKeys;
    if (shouldResync == null) {
      return;
    }
    try {
      if (!await shouldResync()) {
        return;
      }
      _onLog?.call(LogLevel.info, '[M235] opk_resync {trigger: one_time}');
      await _replenishWithBackoff();
      await _onPreKeyResyncComplete?.call();
      _onLog?.call(LogLevel.info, '[M235] opk_resync_done');
    } catch (e) {
      _onLog?.call(LogLevel.error, 'SecureMessengerImpl._maybeResyncPreKeys failed (will retry next start): $e');
    }
  }

  /// AM-1261 — serialised entry point for replenishment. Two concurrent
  /// generate→upload→commit sequences would mint the same pre-key ids with
  /// different key material and corrupt the pool, so every trigger coalesces
  /// onto a single in-flight run. Mirrors the [start] `_startInFlight` idiom:
  /// the deduped future is driven through a [Completer] so the cleanup listener
  /// cannot surface an unhandled error when the underlying run throws (all real
  /// callers already attach error handlers).
  Future<void> _replenishWithBackoff() {
    final Future<void>? existing = _replenishInFlight;
    if (existing != null) {
      _onLog?.call(LogLevel.debug, 'SecureMessengerImpl: replenish already in-flight — coalescing');
      return existing;
    }

    final Completer<void> completer = Completer<void>();
    _replenishInFlight = completer.future;

    _doReplenishWithBackoff().then<void>(
      (void _) {
        if (identical(_replenishInFlight, completer.future)) {
          _replenishInFlight = null;
        }
        completer.complete();
      },
      onError: (Object error, StackTrace stack) {
        if (identical(_replenishInFlight, completer.future)) {
          _replenishInFlight = null;
        }
        completer.completeError(error, stack);
      },
    );

    return completer.future;
  }

  /// Generate + upload + commit a pre-key batch, retrying transient failures on
  /// an exponential backoff. Rethrows once the ladder is exhausted so callers
  /// can log the terminal failure. Always invoked via [_replenishWithBackoff]
  /// so only one instance runs at a time.
  Future<void> _doReplenishWithBackoff() async {
    const int maxAttempts = 4;
    Duration delay = _preKeyReplenishBackoff;
    for (int attempt = 1; attempt <= maxAttempts; attempt++) {
      try {
        await _preKeys.replenishPreKeys();
        return;
      } catch (e) {
        if (attempt == maxAttempts) {
          rethrow;
        }
        _onLog?.call(
          LogLevel.warn,
          'SecureMessengerImpl: prekey replenish attempt $attempt/$maxAttempts failed ($e) — retrying in ${delay.inMilliseconds}ms',
        );
        await Future<void>.delayed(delay);
        delay *= 2;
      }
    }
  }
}
