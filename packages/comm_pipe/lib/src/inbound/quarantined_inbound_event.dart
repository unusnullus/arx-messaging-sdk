/// PRD-235 IT-8 — emitted when an inbound event is quarantined because its
/// ciphertext could not be decoded/decrypted (e.g. `missingPreKey` / `noSession`).
///
/// The payload is undecryptable, so only the plaintext envelope fields are
/// available — notably [senderAddr] and the wire [eventName]. The app layer uses
/// this to surface a visible "couldn't decrypt" placeholder instead of leaving a
/// silent gap; comm_pipe itself stays codec-agnostic and only reports the fact.
class QuarantinedInboundEvent {
  /// The transport event id (envelope id) — unique, plaintext. Doubles as the
  /// placeholder's idempotency key so a re-notified quarantine never duplicates.
  final String eventId;

  /// The plaintext sender address (`{registrationId}::{installationToken}` or a
  /// bare registration id). The only routing information available for an
  /// undecryptable event.
  final String senderAddr;

  /// The wire event name (e.g. `direct_message`). Lets the app placeholder only
  /// content messages and ignore quarantined control events (reactions, acks…).
  final String eventName;

  /// A short human-readable reason (the decrypt-failure classification).
  final String reason;

  /// The envelope timestamp (ms since epoch), so a placeholder can be ordered
  /// where the message belongs rather than at "now".
  final int timestamp;

  /// PRD-241 §4.0 IT-0 — the cleartext group id when the undecryptable event is a
  /// GROUP (Sender-Key) message, else null. The group id travels in the cleartext
  /// group frame, so the codec can report it even though the content is opaque.
  /// The app uses it to place the placeholder in the right GROUP (not a 1:1 chat)
  /// and to send a `group_key_nack` to the sender so the sender key is re-exchanged.
  final String? groupId;

  /// PRD-261 IT-3 — the cleartext destination chat id (the wire `into` field),
  /// present even for a PAIRWISE-encrypted group message whose payload (and hence
  /// its in-frame [groupId]) could not be decrypted. Unlike [groupId] — which is
  /// read from the decrypted group frame and is attribution-safe — this is a
  /// routing HINT only: the app must confirm it names a real local GROUP before
  /// placing the placeholder there / firing a group nack, and never treats it as
  /// authority. Null when no `into` was stamped (e.g. a genuine 1:1 hole with no
  /// group context). Lets the pairwise-group fallback nack in the group (D1)
  /// instead of losing the hole in a phantom 1:1.
  final String? cleartextChatId;

  /// AM-5664: the event was read and refused, and would be refused again. The host
  /// shows it as lost and doesn't ask its sender for it.
  final bool isFinal;

  const QuarantinedInboundEvent({
    required this.eventId,
    required this.senderAddr,
    required this.eventName,
    required this.reason,
    required this.timestamp,
    this.groupId,
    this.cleartextChatId,
    this.isFinal = false,
  });
}
