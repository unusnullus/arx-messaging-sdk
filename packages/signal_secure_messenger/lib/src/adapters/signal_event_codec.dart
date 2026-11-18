import 'package:comm_pipe/comm_pipe_core.dart';
// One import of the messaging barrel, prefixed: signal_crypto and comm_pipe
// both declare `DecodeRejectionReason`.
import 'package:signal_crypto/signal_crypto_messaging.dart' as signal_crypto;

/// Implements [EventCodec] by delegating entirely to [signal_crypto.SignalCodec].
///
/// This adapter has ZERO crypto knowledge — it bridges CommPipe's
/// [EventCodec] interface to the signal_crypto package's SignalCodec.
class SignalEventCodec implements EventCodec {
  final signal_crypto.SignalCodec _codec;

  SignalEventCodec({required signal_crypto.SignalCodec codec}) : _codec = codec;

  /// Payload key under which [SecureMessenger.sendGroupMessage] stashes the
  /// already-framed group ciphertext, so the per-recipient encode loop is a
  /// pure pass-through (the group cipher runs ONCE, not once per recipient).
  static const String groupBlobPayloadKey = '__group_blob';

  /// AM-1310 — the wire `encryption_type` value marking a Sender-Key (group)
  /// message. Stamped on the send side by [SecureMessenger.sendGroupMessage];
  /// the inbound route keys on it (see [decode]) so a declared group message is
  /// never misrouted to the 1:1 decoder on a corrupted frame byte.
  static const String senderKeyEncryptionType = 'sk';

  @override
  Future<String> encode(Map<String, dynamic> payload, {required String recipientId, required EventType type}) {
    // PRD-154 — a Sender-Key send is encoded ONCE by sendGroupMessage and
    // stashed under [groupBlobPayloadKey]; the per-recipient encode is then a
    // pure pass-through (same blob to every member), independent of event type.
    final Object? blob = payload[groupBlobPayloadKey];
    if (blob is String) {
      return Future<String>.value(blob);
    }
    return _codec.encode(payload, recipientId: recipientId, eventTypeWireValue: type.wireValue);
  }

  @override
  Future<Map<String, dynamic>> decode(
    String encodedPayload, {
    required String senderId,
    required EventType type,
    String? encryptionType,
  }) async {
    try {
      // AM-1310 — route group vs pairwise on the AUTHORITATIVE `encryption_type`
      // the sender stamped, falling back to the self-describing 0xE2 frame only
      // when it is absent (old sender / control event / a pre-migration row):
      //   • 'sk'             ⇒ GROUP, even if the frame byte is missing/corrupt —
      //     so a declared Sender-Key message is decoded as one or fails VISIBLY
      //     as a group hole (the IT-3 path below), never silently misrouted to
      //     the 1:1 decoder (the `invalid tag (zero)` loss shape);
      //   • any other value  ⇒ pairwise (falls through to the 1:1 decoder);
      //   • null (unstamped) ⇒ the legacy 0xE2-frame probe.
      // PRD-154 — the groupId still travels in the cleartext frame decodeGroup
      // reads; `encryption_type` only decides the route. `await` inside the try
      // so a group DecryptionFailure is classified too (PRD-235 IT-2a).
      final bool routeAsGroup =
          encryptionType == senderKeyEncryptionType || (encryptionType == null && _codec.isSenderKeyMessage(encodedPayload));
      if (routeAsGroup) {
        // PRD-241 §4.0 IT-3 — anything routed here IS a group message, so ANY
        // failure decoding it is a group failure — a frame too truncated to read
        // the groupId, OR a declared-`sk` blob whose frame is missing entirely.
        // Force group classification → quarantine (never the retry-forever path a
        // null groupId would fall into via classifyDecryptFailure), so no group
        // message can be silently retried to death or misrouted to 1:1.
        try {
          return await _codec.decodeGroup(encodedPayload, senderId: senderId);
        } on signal_crypto.DecryptionFailure catch (failure) {
          throw CodecDecryptFailure(retryClass: groupFailureRetryClass(failure.kind), reason: failure.reason, groupId: failure.groupId);
        }
      }
      return await _codec.decode(encodedPayload, senderId: senderId, eventTypeWireValue: type.wireValue);
    } on signal_crypto.EventDecodeRejected catch (rejection) {
      throw DecodeRejectedException(reason: _mapRejectionReason(rejection.reason), eventType: rejection.eventType);
    } on signal_crypto.DecryptionFailure catch (failure) {
      // PRD-235 IT-2a — translate the crypto-layer failure into a transport-
      // agnostic retry classification so the (codec-agnostic) inbound pipe can
      // retry or quarantine the ciphertext instead of hard-deleting it.
      throw CodecDecryptFailure(retryClass: classifyDecryptFailure(failure), reason: failure.reason, groupId: failure.groupId);
    }
  }

  /// PRD-241 §4.0 IT-0 — retry classification that is group-aware. A GROUP
  /// (Sender-Key) decode failure never self-heals by retrying the SAME bytes: the
  /// sender key is missing or the chain has desynced, so every retry re-runs
  /// against the identical local key state and fails identically (the fleet toggle
  /// proved this — sender-keys-off delivered). Route such a failure straight to
  /// [InboundRetryClass.quarantine] so it becomes a visible group placeholder AND
  /// lets the app fire a `group_key_nack` to re-exchange the key, instead of
  /// burning the retry budget then quarantining silently. A genuine
  /// [InboundRetryClass.duplicate] stays a duplicate (already committed — no hole,
  /// no nack). Pairwise (non-group, [signal_crypto.DecryptionFailure.groupId] ==
  /// null) failures fall through to [mapDecryptFailureKind] unchanged. Exposed for
  /// unit testing.
  static InboundRetryClass classifyDecryptFailure(signal_crypto.DecryptionFailure failure) {
    final InboundRetryClass base = mapDecryptFailureKind(failure.kind);
    if (failure.groupId != null && base != InboundRetryClass.duplicate) {
      return InboundRetryClass.quarantine;
    }
    return base;
  }

  /// PRD-241 §4.0 IT-3 — retry class for a failure that is KNOWN to be a group
  /// (Sender-Key) message because the `0xE2` frame was present, INDEPENDENT of
  /// whether the groupId was recoverable. [classifyDecryptFailure] can only infer
  /// "group" from a non-null groupId; a frame too truncated to read the id would
  /// slip through to `retryable`. This variant closes that gap: everything →
  /// [InboundRetryClass.quarantine] except a genuine [InboundRetryClass.duplicate]
  /// (a benign replay — no hole). Exposed for unit testing.
  static InboundRetryClass groupFailureRetryClass(signal_crypto.DecryptFailureKind kind) {
    final InboundRetryClass base = mapDecryptFailureKind(kind);
    return base == InboundRetryClass.duplicate ? base : InboundRetryClass.quarantine;
  }

  /// PRD-235 IT-2a — maps a crypto [signal_crypto.DecryptFailureKind] to the
  /// pipe's transport-agnostic [InboundRetryClass]. Only a wrong-address /
  /// unclassified failure is locally retry-recoverable; the rest are kept
  /// quarantined for content re-request (IT-8). Exposed for unit testing.
  static InboundRetryClass mapDecryptFailureKind(signal_crypto.DecryptFailureKind kind) {
    switch (kind) {
      case signal_crypto.DecryptFailureKind.malformed:
      case signal_crypto.DecryptFailureKind.other:
        return InboundRetryClass.retryable;
      case signal_crypto.DecryptFailureKind.missingPreKey:
      case signal_crypto.DecryptFailureKind.noSession:
      case signal_crypto.DecryptFailureKind.ratchetDesync:
      // AM-1730 — quarantine, alongside its `ratchetDesync` sibling: the
      // ciphertext is genuine content encrypted to pre-key material this device
      // does not hold, so it will never decode on retry. It needs a session
      // rebuild plus a Layer-B re-request, not a local retry.
      case signal_crypto.DecryptFailureKind.bundleDesync:
      // AM-968 — the peer keeps encrypting to a session we no longer hold, so
      // these bytes never decode on retry: quarantine at once for the heal's
      // Layer-B re-request instead of burning the retry budget first.
      case signal_crypto.DecryptFailureKind.lostSession:
      case signal_crypto.DecryptFailureKind.untrustedIdentity:
        return InboundRetryClass.quarantine;
      case signal_crypto.DecryptFailureKind.duplicate:
        return InboundRetryClass.duplicate;
    }
  }

  static DecodeRejectionReason _mapRejectionReason(signal_crypto.DecodeRejectionReason reason) {
    switch (reason) {
      case signal_crypto.DecodeRejectionReason.emptyPayload:
        return DecodeRejectionReason.emptyPayload;
      case signal_crypto.DecodeRejectionReason.plaintextOnEncryptedType:
        return DecodeRejectionReason.plaintextOnEncryptedType;
      case signal_crypto.DecodeRejectionReason.malformedPlaintext:
        return DecodeRejectionReason.malformedPlaintext;
    }
  }
}
