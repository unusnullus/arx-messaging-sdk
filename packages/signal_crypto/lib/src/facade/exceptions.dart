import 'decrypt_failure_kind.dart';

/// A message could not be decrypted.
///
/// Thrown by SignalCodec.decode() when decryption fails. The session is
/// NOT deleted or modified — the Double Ratchet is self-healing and
/// future messages will likely succeed.
class DecryptionFailure implements Exception {
  final String peerId;
  final String reason;

  /// Typed classification of the failure (PRD-235 IT-0), so the inbound
  /// durability layer can branch on the kind instead of parsing [reason].
  final DecryptFailureKind kind;

  /// PRD-241 §4.0 IT-0 — the cleartext group id when this is a GROUP (Sender-Key)
  /// decode failure, else null. `decodeGroup` reads the group id from the cleartext
  /// frame before decryption, so a failure can carry it; the inbound/app layer then
  /// places a group-scoped placeholder and sends a `group_key_nack` to that sender.
  final String? groupId;

  const DecryptionFailure({required this.peerId, required this.reason, this.kind = DecryptFailureKind.other, this.groupId});

  /// Returns a copy tagged with [groupId]. Used by `decodeGroup` to annotate a
  /// failure raised by the crypto layer (which does not know the group) with the
  /// group id it parsed from the frame.
  DecryptionFailure withGroupId(String groupId) => DecryptionFailure(peerId: peerId, reason: reason, kind: kind, groupId: groupId);

  // NB: [groupId] is intentionally NOT in toString — the export boundary pins this
  // shape as a stable contract, and the group id is consumed programmatically (and
  // logged separately by decodeGroup), not parsed out of this string.
  @override
  String toString() => 'DecryptionFailure(peer: $peerId, reason: $reason, kind: ${kind.name})';
}

/// PRD-235D IT-0 — a `SignalMessage` that failed its MAC against an EXISTING
/// session while its `PreKeySignalMessage` fallback also failed.
///
/// The session is present but its ratchet is desynced, so the ciphertext is
/// genuine content bound to a dead ratchet and will never decode on retry.
/// [SignalDecryptionService] raises this instead of letting the fallback's raw
/// protobuf error ("invalid tag (zero)") propagate, so the failure classifies
/// as [DecryptFailureKind.ratchetDesync] (→ quarantine + Layer-B re-request)
/// rather than [DecryptFailureKind.malformed] (a wrong-address, retryable
/// lookup). Carries the original [cause] for logging.
class RatchetDesyncException implements Exception {
  final Object cause;
  final String reason;

  const RatchetDesyncException({required this.cause, required this.reason});

  @override
  String toString() => 'RatchetDesyncException(reason: $reason, cause: $cause)';
}

/// AM-1730 — marker for a fresh-peer X3DH whose inner whisper failed MAC.
///
/// Raised in place of the PreKey path's raw [InvalidMessageException] when there
/// is NO stored session for the sender and the `PreKeySignalMessage` still
/// parsed and processed: the pre-key material the sender encrypted to does not
/// match what this device holds privately (a de-synced one-time pre-key pool —
/// the AM-1214 shape).
///
/// Exists so the failure classifies as [DecryptFailureKind.bundleDesync] and
/// becomes heal-eligible, rather than collapsing into
/// [DecryptFailureKind.noSession], which is deliberately NOT heal-eligible
/// because a bare lookup miss carries no evidence the ciphertext was addressed
/// to this device (S1 / AM-1322). Carries the original [cause] for logging.
class BundleDesyncException implements Exception {
  final Object cause;
  final String reason;

  const BundleDesyncException({required this.cause, required this.reason});

  @override
  String toString() => 'BundleDesyncException(reason: $reason, cause: $cause)';
}

/// AM-968 — marker for an ordinary whisper `SignalMessage` from a sender this
/// device holds no session record for.
///
/// Raised in place of the PreKey fallback's raw protobuf error ("invalid tag
/// (zero)") when the SignalMessage path found no session and the bytes are not a
/// `PreKeySignalMessage` either: the peer still encrypts to a session whose local
/// half is gone. Exists so the failure classifies as
/// [DecryptFailureKind.lostSession] (quarantine + heal + Layer-B re-request)
/// instead of [DecryptFailureKind.malformed], which retries the same bytes
/// against the same empty store until the budget runs out and is never healed.
/// Carries the original [cause] for logging.
class LostSessionException implements Exception {
  final Object cause;
  final String reason;

  const LostSessionException({required this.cause, required this.reason});

  @override
  String toString() => 'LostSessionException(reason: $reason, cause: $cause)';
}

/// AM-1809 — the bytes are neither a `SignalMessage` nor a
/// `PreKeySignalMessage`: they do not parse as either. Classifies as
/// [DecryptFailureKind.malformed].
class MalformedCiphertextException implements Exception {
  final String reason;

  const MalformedCiphertextException(this.reason);

  @override
  String toString() => 'MalformedCiphertextException(reason: $reason)';
}

/// A session could not be established with the peer.
///
/// Thrown when PreKeyProvider fails or session building fails.
class SessionNotEstablished implements Exception {
  final String peerId;
  final String reason;

  const SessionNotEstablished({required this.peerId, this.reason = ''});

  @override
  String toString() => 'SessionNotEstablished(peer: $peerId, reason: $reason)';
}
