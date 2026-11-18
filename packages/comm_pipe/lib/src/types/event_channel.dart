/// Logical grouping of related [EventType]s for subscription filtering.
enum EventChannel {
  /// Text, location, contact, file, reaction, chat settings, chat events.
  message,

  /// Call offer, accept, reject, hangup, candidate, renegotiate.
  call,

  /// User online/offline, chat typing.
  presence,

  /// Message ACK, seen, delete, chat deleted, user deleted, restore ACK,
  /// low prekeys count.
  system,

  /// Channel post create/edit/delete, reaction, settings, membership
  /// (server-origin news-channel events, PRD-224-C).
  channel,

  /// Events that are not used by the app.
  unused,

  other,
}
