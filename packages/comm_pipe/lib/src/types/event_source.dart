/// Logical grouping of related [EventType]s for subscription filtering.
enum EventSource {
  /// Sender, other app
  sender,

  /// Originated by the server does not need an ack
  server,
}
