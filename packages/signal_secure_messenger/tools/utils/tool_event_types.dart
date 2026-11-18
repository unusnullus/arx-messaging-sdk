import 'package:comm_pipe/comm_pipe.dart';
import 'package:signal_secure_messenger/signal_secure_messenger.dart' show SignalEventTypes;

/// Minimal event-type catalogue used by the `signal_secure_messenger`
/// command-line tools and integration tests. Mirrors the small subset
/// of historical `EventType` constants the tools rely on.
abstract final class ToolEventTypes {
  static const EventType directMessage = EventType('direct_message', EventChannel.message, batchNode: 'messages.send', b64encode: true);

  static const EventType userMessage = EventType('user_message', EventChannel.message, batchNode: 'messages.user', b64encode: true);

  /// Alias for the comm-pipe acknowledgement event.
  static const EventType messageAck = EventType.commPipeAck;

  static const List<EventType> values = <EventType>[directMessage, userMessage];
}

/// Registry the tools pass into `SecureMessengerFactory.create` /
/// `SecureMessengerDI.register`.
final EventTypeRegistry kToolEventTypeRegistry = EventTypeRegistry(<EventType>[...ToolEventTypes.values, ...SignalEventTypes.values]);
