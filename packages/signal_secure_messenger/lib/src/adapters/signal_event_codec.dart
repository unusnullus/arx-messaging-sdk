import 'package:comm_pipe/comm_pipe_core.dart';
// One import of the messaging barrel, prefixed: signal_crypto and comm_pipe
// both declare `DecodeRejectionReason`.
import 'package:signal_crypto/signal_crypto_messaging.dart' as signal_crypto;

/// Implements [StoringEventCodec] by delegating entirely to [signal_crypto.SignalCodec].
///
/// This adapter has ZERO crypto knowledge — it bridges CommPipe's
/// [EventCodec] interface to the signal_crypto package's SignalCodec.
class SignalEventCodec implements StoringEventCodec {
  final signal_crypto.SignalCodec _codec;

  SignalEventCodec({required signal_crypto.SignalCodec codec}) : _codec = codec;

  /// AM-1310 — the wire `encryption_type` value that marked a Sender-Key
  /// (group) message. Sender Keys are retired (AM-1809): nothing stamps it on
  /// send any more, but an inbound frame declared with it is still recognised so
  /// it is quarantined as an undecryptable group frame, never misrouted to the
  /// 1:1 decoder.
  static const String senderKeyEncryptionType = 'sk';

  @override
  Future<String> encode(Map<String, dynamic> payload, {required String recipientId, required EventType type}) {
    return _codec.encode(payload, recipientId: recipientId, eventTypeWireValue: type.wireValue);
  }

  @override
  Future<Map<String, dynamic>> decode(String encodedPayload, {required String senderId, required EventType type, String? encryptionType}) =>
      _decode(
        encodedPayload,
        senderId: senderId,
        encryptionType: encryptionType,
        decode: () => _codec.decode(encodedPayload, senderId: senderId, eventTypeWireValue: type.wireValue),
      );

  @override
  Future<Map<String, dynamic>> decodeStoring(
    String encodedPayload, {
    required String senderId,
    required EventType type,
    required Future<void> Function(Map<String, dynamic> payload) store,
    String? encryptionType,
  }) => _decode(
    encodedPayload,
    senderId: senderId,
    encryptionType: encryptionType,
    decode: () => _codec.decodeStoring(encodedPayload, senderId: senderId, eventTypeWireValue: type.wireValue, store: store),
  );

  Future<Map<String, dynamic>> _decode(
    String encodedPayload, {
    required String senderId,
    required String? encryptionType,
    required Future<Map<String, dynamic>> Function() decode,
  }) async {
    try {
      // AM-1310 / AM-1809 — a frame declared `encryption_type == 'sk'` (or, when
      // the field is absent, one carrying the self-describing 0xE2 group frame)
      // is a retired Sender-Key message. It can never be decrypted, so it takes
      // the quarantine path (never the retry-forever one) carrying its cleartext
      // groupId, which lets the host record a group content nack.
      final bool isSenderKey =
          encryptionType == senderKeyEncryptionType || (encryptionType == null && _codec.isSenderKeyMessage(encodedPayload));
      if (isSenderKey) {
        try {
          _codec.rejectSenderKeyMessage(encodedPayload, senderId: senderId);
        } on signal_crypto.DecryptionFailure catch (failure) {
          throw CodecDecryptFailure(retryClass: groupFailureRetryClass(failure.kind), reason: failure.reason, groupId: failure.groupId);
        }
      }
      return await decode();
    } on signal_crypto.PeerIdentityDeferredException catch (e) {
      throw CodecDecryptFailure(retryClass: InboundRetryClass.deferred, reason: e.toString());
    } on signal_crypto.PeerIdentityRefusedException catch (e) {
      throw CodecDecryptFailure(retryClass: InboundRetryClass.quarantine, reason: e.toString());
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
  /// decode failure never self-heals by retrying the SAME bytes: the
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
      case signal_crypto.DecodeRejectionReason.tooLarge:
        return DecodeRejectionReason.tooLarge;
    }
  }
}
