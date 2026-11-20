import 'dart:io';
import 'dart:typed_data';

import 'package:comm_pipe/comm_pipe.dart';

import 'types/file_encryption_result.dart';
import 'types/secure_channel_event.dart';
import 'types/secure_messenger_suspend_outcome.dart';

/// The single facade the application layer uses for ALL communication.
///
/// Combines networking (CommPipe) and encryption (Signal adapters) into
/// one interface. The app never imports CommPipe or any crypto adapter
/// directly. Encryption is completely transparent — [send] accepts
/// plaintext and [on] returns plaintext.
///
/// Sessions are managed automatically. The app never checks session
/// health, calls encrypt/decrypt, or references Signal Protocol concepts.
abstract interface class SecureMessenger {
  // ── Messaging (transparent E2E encryption) ─────────────────────

  /// Send a plaintext payload to one or more recipients.
  /// Encryption, compression, batching, retry — all handled internally.
  ///
  /// Optional [metadata] is attached to the outbound envelope for
  /// transport-level bookkeeping (e.g. messageId for server timestamp
  /// tracking). It is NOT encrypted or sent to the peer.
  ///
  /// When [eventId] is supplied, it is used as the wire envelope id of
  /// the send. Use this when the caller needs the wire id to match an
  /// id it already controls (e.g. a locally persisted message id, an id
  /// echoed by a VoIP push). Sharing it across recipients requires the
  /// catalogue's explicit recipientScopedId capability and native outbox.
  /// Ordinary sends still reject collisions. See [generateEventId] for IDs.
  Future<Map<String, SendTicket>> send({
    required EventType type,
    required Map<String, dynamic> payload,
    required List<String> recipients,
    Map<String, dynamic> metadata = const <String, dynamic>{},
    String? eventId,
    SendOptions options = SendOptions.defaults,
  });

  /// Send a group message (PRD-154 Group Sender Keys).
  ///
  /// Encrypts [payload] EXACTLY ONCE with this device's group Sender Key for
  /// [groupId], then delivers the identical ciphertext to every recipient via
  /// the batch endpoint (no per-recipient re-encryption). [type] is the host's
  /// `group_message` event type; [selfId] is this device's own address id.
  ///
  /// The device's Sender Key must already be distributed to members — the
  /// caller is responsible for that (e.g. via the host group key service)
  /// before the first group send; otherwise the underlying cipher throws.
  Future<Map<String, SendTicket>> sendGroupMessage({
    required EventType type,
    required Map<String, dynamic> payload,
    required String groupId,
    required String selfId,
    required List<String> recipients,
    Map<String, dynamic> metadata = const <String, dynamic>{},
    SendOptions options = SendOptions.defaults,
  });

  /// Subscribe to inbound events on a channel. Returns plaintext.
  Stream<Envelope> on(EventChannel channel, {Set<EventType>? types});

  /// Force-flush the outbound queue.
  Future<void> flush();

  /// PRD-235B Phase C — confirm that a dispatched inbound event has been DURABLY
  /// committed by the host (e.g. persisted to its message DB). Required for the
  /// event types the config's `awaitInboundCommit` gate marks durable: until
  /// this is called their inbound rows are retained and re-delivered after a
  /// crash, closing the dispatch→commit loss window. A no-op-safe call for any
  /// other event. See `CommPipe.confirmInboundCommitted`.
  Future<void> confirmInboundCommitted(String eventId);

  /// AM-1925 — the failure counterpart to [confirmInboundCommitted]: report that
  /// a dispatched inbound event decrypted successfully but could NOT be
  /// committed by the host, passing the real downstream [reason].
  ///
  /// Retires the retained row with that reason and surfaces the event as a hole
  /// (placeholder + recovery request). Without it the row stayed re-deliverable
  /// and the next pass re-decrypted an already-advanced ratchet, turning a
  /// commit failure into a silent `duplicate` quarantine.
  ///
  /// Only call this for a failure that provably PRECEDES the host's content
  /// commit; calling it for an event that did commit would claim a hole that
  /// does not exist. See `CommPipe.confirmInboundFailed`.
  Future<void> confirmInboundFailed(String eventId, String reason);

  /// Generate a wire-compatible event id using the same scheme [send]
  /// would use internally. Pass the returned value back into [send] via
  /// the `eventId` argument when the caller needs to know the wire id
  /// before the send completes (e.g. to persist a local row keyed by
  /// the same id the receiver will see in `envelope.id`).
  Future<String> generateEventId();

  // ── Raw payload encryption ──────────────────────────────────────

  /// Encrypt raw bytes for a single peer using the Signal session.
  ///
  /// Unlike [send], this does NOT route through the CommPipe pipeline —
  /// there is no batching, no compression, no base64 encoding.
  /// The caller is responsible for framing and transport.
  ///
  /// Primarily used for legacy code paths (e.g. call offers, batch API
  /// payloads) that encrypt outside the normal [send] flow.
  Future<Uint8List> encryptPayload(String peerId, Uint8List plaintext);

  /// Decrypt raw bytes from a sender using their Signal session.
  ///
  /// Inverse of [encryptPayload]. Performs ONLY Signal Protocol decryption —
  /// no base64, no decompression. The caller is responsible for framing.
  ///
  /// Used by the Pusher event decoder and push notification handler
  /// for inbound payloads that bypass the normal CommPipe inbound pipeline.
  Future<Uint8List> decryptPayload(String senderId, Uint8List ciphertext);

  // ── Delivery tracking ──────────────────────────────────────────

  /// Stream of outbound delivery status changes.
  Stream<StatusChangeEvent> onStatusChange();

  /// Check current status of a sent event.
  SendTicket? getTicket(String eventId);

  /// Cancel every still-queued outbound event whose transport metadata holds
  /// [metadataKey] equal to [metadataValue].
  ///
  /// Matching happens in the persisted outbound queue, so it also covers
  /// events enqueued in a previous app session. Events already in flight are
  /// not cancelled.
  ///
  /// Returns the number of cancelled events.
  Future<int> cancelPendingSendsByMetadata(String metadataKey, String metadataValue);

  /// Notify that a peer received an event.
  void markDelivered(String eventId);

  // ── Connection lifecycle ───────────────────────────────────────

  /// Start all transports (WebSocket, HTTP batch, inbound processing).
  Future<void> start();

  /// Stop transports. Safe to call multiple times.
  void stop();

  /// Prepares the pipe and every live `signal_keys.db` handle for OS
  /// suspension: optionally stops transports, awaits the in-flight inbound
  /// pass, disables auto-checkpoint, drains reader pools, then PASSIVE-checkpoints.
  ///
  /// [stopTransports] must be `false` while a call is live — inbound signaling
  /// has to survive the pause. Never closes the store.
  ///
  /// [haltInboundPass] stops a running inbound pass at the next event boundary
  /// rather than at the end of its batch, until the next [start]; see
  /// `CommPipe.quiesceForSuspend`.
  Future<SecureMessengerSuspendOutcome> quiesceForSuspend({
    bool stopTransports = true,
    bool haltInboundPass = false,
    Duration drainTimeout = const Duration(seconds: 2),
  });

  /// Re-enables store-owned WAL reclaim on the pipe and every live key-store
  /// handle after [quiesceForSuspend].
  ///
  /// Call from the foreground resume path. Never closes the store.
  Future<void> resumeFromSuspend();

  /// AM-2326 — reclaim the event-store WAL after boot (host calls this
  /// once on the first foreground resume). [truncate] requests a full
  /// reclaim; the default is a non-blocking PASSIVE pass.
  Future<void> reclaimEventStoreWal({bool truncate = false});

  /// Wait until the real-time channel is connected.
  Future<void> waitForConnection({Duration timeout = const Duration(seconds: 10)});

  /// Current connection state.
  CommPipeConnectionState get connectionState;

  /// Stream of connection state changes.
  Stream<CommPipeConnectionState> onConnectionState();

  /// PRD-125 §9.2.2 — Force a single best-effort catch-up fetch via
  /// the registered fetch transport (HTTP `GET /api/v3/events`).
  ///
  /// **Why this exists.** The real-time transport on iOS can keep
  /// reporting `connected` while the OS has suspended the underlying
  /// WebSocket. Auto-triggers in [CommPipe] (first-connect on
  /// [start], reconnect rising-edge on the periodic process tick)
  /// rely on a `connected → disconnected → connected` cycle that
  /// never happens in this scenario. This method bypasses that gating
  /// and demands a fresh fetch regardless of the messenger's reported
  /// connection state.
  ///
  /// Use from app-layer hooks where missing inbound events would
  /// produce a user-visible failure (e.g. CallKit ring, app resume),
  /// and from any other code path that has out-of-band evidence
  /// (a VoIP push, a notification) that the server has events
  /// queued for this device.
  ///
  /// Returns the number of envelopes emitted to the inbound stream
  /// during this drain. Returns 0 when no fetch transport is
  /// configured, the messenger is shutting down, the messenger is not
  /// started or still starting (nothing would receive what the fetch
  /// reads, AM-4279), or the request failed / timed out.
  ///
  /// Idempotent: concurrent callers coalesce onto the same in-flight
  /// drain so two near-simultaneous invocations (e.g. CallKit ring
  /// and lifecycle-resume hook firing on the same VoIP wake) issue
  /// a single HTTP roundtrip.
  Future<int> drainPending({Duration timeout = const Duration(seconds: 5)});

  /// PRD-245 — force the realtime transport through a full disconnect/connect
  /// cycle **ignoring `isConnected`**, then catch up over HTTP.
  ///
  /// [drainPending] recovers what the server already holds but leaves a
  /// dead-but-`connected` socket in place, so the next message is stranded too.
  /// This heals the socket as well, and is the right call for a host that has
  /// observed something which invalidates the connection without the client
  /// noticing — desktop resume-from-suspend (macOS `NSWorkspace.didWake`, Linux
  /// logind `PrepareForSleep(false)`).
  ///
  /// Best-effort: never throws. [reason] tags the log line and the drain.
  Future<void> forceRealtimeReconnect({String reason = 'host-request'});

  // ── Registration (opaque key generation) ───────────────────────

  /// Returns opaque fields to include in the registration API request.
  /// The caller does not inspect or understand these fields.
  Future<Map<String, dynamic>> generateRegistrationFields();

  /// Called after the server confirms registration. Persists keys locally.
  Future<void> onRegistrationConfirmed(String address);

  // ── Peer lifecycle ─────────────────────────────────────────────

  /// Called when the server signals a contact restored or re-registered.
  /// Discards the session while preserving the identity pin and trust decision.
  /// The next message attempts establishment under the existing trust policy.
  Future<void> onPeerRestored(String peerId);

  /// PRD-203 hardening — non-destructive re-heal for [peerId]. Unlike
  /// [onPeerRestored] (delete-then-rebuild), this fetches a fresh pre-key
  /// bundle FIRST and only resets the existing session if the fetch succeeds.
  /// On failure (one-time-prekey exhaustion, a degenerate bundle, a transport
  /// error) the existing session is left intact and the call throws — a heal
  /// that cannot be satisfied degrades to a safe no-op instead of stranding the
  /// peer. Used by the recipient-side secure-channel heal.
  Future<void> rebuildPeerSession(String peerId);

  /// PRD-153D — proactively establish a Signal session with [peerId] from an
  /// already-fetched pre-key bundle (e.g. one of the account's own sibling
  /// devices, discovered via `me/presence` → `signal_identities`).
  ///
  /// Idempotent: a no-op when a session already exists, so it never clobbers a
  /// live ratchet. The bundle fields are the raw base64 values from the
  /// `signal_identities` entry (shared `identityKey` + that device's signed
  /// pre-key, plus an optional one-time pre-key which may be absent if the
  /// device's OPKs are exhausted). Used by multi-device sync (PRD-153B/C/D).
  Future<void> ensureSessionWithBundle({
    required String peerId,
    required String identityKey,
    required String signedPreKey,
    required int signedPreKeyId,
    required String signedPreKeySignature,
    String? oneTimePreKey,
    int? oneTimePreKeyId,
  });

  /// Removes the Signal session for [peerId], e.g. a removed linked device.
  /// Retains the identity pin and trust decision; this does not approve a new
  /// key or revoke the device. Quiet teardown (no secure-channel-reset event).
  Future<void> removeSession(String peerId);

  // ── File attachments (opaque encryption) ───────────────────────

  /// Encrypt a file before upload. Returns encrypted file + opaque key.
  Future<FileEncryptionResult> encryptFile({required File file, required String messageId});

  /// Decrypt a downloaded file using the opaque key from the sender.
  Future<File> decryptFile({required File encryptedFile, required String outputPath, required String fileEncryptionKey});

  // ── Secure channel events (optional UI feedback) ───────────────

  /// Stream of transport-level events the UI may optionally display.
  /// e.g. "Secure connection refreshed", "Secure connection reset".
  Stream<SecureChannelEvent> onSecureChannelEvent();

  // ── Data wipe ──────────────────────────────────────────────────

  /// Erase ALL persisted data owned by the messenger:
  /// - the CommPipe event store (outbound queue, inbound queue, dedup,
  ///   seqno counters);
  /// - every Signal Protocol key (identity, sessions, pre-keys, signed
  ///   pre-keys) in the encryption store.
  ///
  /// Schemas and underlying connections are preserved — the messenger
  /// can be restarted (via [start]) on top of a freshly empty state.
  ///
  /// The caller is expected to [stop] (or otherwise quiesce) the
  /// messenger before invoking this. Used by app-level wipe flows
  /// (account reset / inactivity self-destruct).
  Future<void> wipeAllData();

  // ── Teardown ───────────────────────────────────────────────────

  Future<void> shutdown();
  void dispose();
}

/// Optional durable per-recipient tracking for an explicitly shared wire UUID.
/// Restoring a ticket observes existing queue DATA; it does not enqueue or
/// renew any Native authority. The caller retains its original/current guards.
abstract interface class RecipientScopedDeliveryTracking {
  Future<SendTicket?> restoreRecipientTicket(String eventId, String recipientAddr);
  SendTicket? getRecipientTicket(String eventId, String recipientAddr);
  bool cancelRecipient(String eventId, String recipientAddr);
}
