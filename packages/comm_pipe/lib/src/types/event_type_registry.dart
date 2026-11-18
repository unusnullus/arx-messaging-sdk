import 'event_type.dart';

/// App-supplied catalogue of [EventType]s known to a `CommPipe`.
///
/// Replaces the previous static `EventType.fromWireValue` lookup so that
/// `comm_pipe` no longer has any compile-time knowledge of the concrete
/// event types defined by integrating layers
/// (`signal_secure_messenger` for crypto, the host app for business
/// events).
///
/// The registry is purely a name → [EventType] resolver. It does not
/// own codec selection (that lives in `CodecRegistry`) or subscription
/// routing (that lives in `Dispatcher`).
///
/// [EventType.commPipeAck] and [EventType.commPipeHeartbeat] are always
/// present, even if not passed to the constructor — `comm_pipe` requires
/// them to round-trip its own ACK and liveness-probe envelopes regardless
/// of the host app's catalogue.
class EventTypeRegistry {
  final Map<String, EventType> _byWireValue;

  EventTypeRegistry(Iterable<EventType> types) : _byWireValue = <String, EventType>{for (final EventType t in types) t.wireValue: t} {
    _byWireValue.putIfAbsent(EventType.commPipeAck.wireValue, () => EventType.commPipeAck);
    // PRD-CP-43 — the heartbeat echo must round-trip regardless of the
    // host catalogue, exactly like commPipeAck.
    _byWireValue.putIfAbsent(EventType.commPipeHeartbeat.wireValue, () => EventType.commPipeHeartbeat);
  }

  /// Resolves an [EventType] from its wire value, or returns `null` if
  /// the type is not registered.
  ///
  /// Inbound events whose `name` does not resolve are marked as failed
  /// by `InboundPipe.processQueue`.
  EventType? fromWireValue(String wireValue) => _byWireValue[wireValue];

  /// All registered event types, including [EventType.commPipeAck].
  Iterable<EventType> get values => _byWireValue.values;
}
