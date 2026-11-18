import 'package:comm_pipe/comm_pipe.dart';

/// Tool-level catalogue mirroring the historical `EventType.X` constants
/// the integration / stress / CLI drivers exercise.
///
/// `comm_pipe` no longer ships these definitions in production
/// (they belong to the integrating app), so the tools/ tree carries its
/// own copy. Kept narrow on purpose: only the events the drivers
/// actually send / inspect are listed here.
abstract final class ToolEventTypes {
  static const EventType directMessage = EventType(
    'direct_message',
    EventChannel.message,
    source: EventSource.sender,
    ack: EventAck.needsAck,
    batchNode: 'messages.send',
    b64encode: true,
  );

  /// All catalogue entries used by the tools tree.
  static const List<EventType> values = <EventType>[directMessage];
}

/// Shared registry passed into `CommPipe`, `CommPipeDI`,
/// `EventStoreSqlite.open`, `HttpBatchOutboundTransportConfig`, and
/// `PusherInboundTransportConfig` from `bootstrapPipe` and the raw
/// drivers.
final EventTypeRegistry kToolEventTypeRegistry = EventTypeRegistry(ToolEventTypes.values);
