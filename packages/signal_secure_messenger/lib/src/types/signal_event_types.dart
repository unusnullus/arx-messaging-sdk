import 'package:comm_pipe/comm_pipe_core.dart';

/// Crypto-internal event types owned by `signal_secure_messenger`.
///
/// These events are produced by the Signal protocol layer (server-side
/// pre-key inventory monitoring, key rotation triggers) and consumed
/// inside the secure messenger facade. They are NOT app-defined and
/// must not appear in the host app's `EventTypeRegistry` directly —
/// the secure messenger DI layer adds them to the merged registry it
/// passes through to comm_pipe.
///
/// Both events:
/// - travel as plaintext on the wire (`encrypt: false`)
/// - do not need outer base64 wrapping (`b64encode: false`)
/// - are sent by the server with no ack expected (`EventSource.server`,
///   `EventAck.noAck`).
abstract final class SignalEventTypes {
  /// Server notification that the user's one-time pre-keys are running
  /// low and a fresh batch should be uploaded. Consumed by
  /// `SecureMessengerImpl` to trigger a `regenerateAndPublishOneTimeKeys`
  /// call.
  static const EventType lowPrekeysCount = EventType(
    'low_prekeys_count',
    EventChannel.other,
    source: EventSource.server,
    ack: EventAck.noAck,
    encrypt: false,
  );

  /// Server-driven request to regenerate the full Signal key bundle
  /// (identity, signed pre-key, one-time pre-keys). Reserved for
  /// recovery flows after the server detects an inconsistent registration
  /// state for the user.
  static const EventType regenerateSignalKeys = EventType(
    'regenerate_signal_keys',
    EventChannel.other,
    source: EventSource.server,
    ack: EventAck.noAck,
    encrypt: false,
  );

  /// Catalogue used by the secure messenger DI layer to merge into the
  /// app-level `EventTypeRegistry`.
  static const List<EventType> values = <EventType>[lowPrekeysCount, regenerateSignalKeys];
}
