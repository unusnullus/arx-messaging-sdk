import '../codec/event_codec.dart';

/// Priority levels for outbound event scheduling.
enum Priority {
  /// Fire-and-forget, batched with longer cooldown (typing, presence).
  low,

  /// Default for messages, file metadata, reactions.
  normal,

  /// Immediate batch pickup, no cooldown (call signaling).
  high,
}

/// Per-send configuration passed to [CommPipe.send].
class SendOptions {
  /// Override the default/registered codec for this event.
  /// Pass `null` to use the registry default; pass [PassthroughCodec]
  /// explicitly to skip encoding.
  final EventCodec? codec;

  /// Scheduling priority.
  final Priority priority;

  /// Idempotency key for the outbound queue. When set, enqueuing supersedes
  /// any still-queued entry with the same key and recipient — the newest
  /// value wins. An entry whose request is on its way cannot be called back;
  /// when that request does not succeed, the entry is not sent again (AM-5438).
  /// Opt-in: null means "always append".
  final String? replaceKey;

  const SendOptions({this.codec, this.priority = Priority.normal, this.replaceKey});

  static const SendOptions defaults = SendOptions();
}
