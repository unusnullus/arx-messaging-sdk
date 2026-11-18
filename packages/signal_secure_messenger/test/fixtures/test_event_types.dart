import 'package:comm_pipe/comm_pipe.dart';
import 'package:signal_secure_messenger/signal_secure_messenger.dart' show SignalEventTypes;

/// Test-only event-type catalogue for `signal_secure_messenger` unit tests.
///
/// Mirrors the small subset of historical app/crypto event types that the
/// secure-messenger tests need to construct envelopes and call `send()`
/// with realistic types. The package itself no longer hard-codes these
/// constants — they are app-defined — so the tests own their fixtures.
abstract final class TestEventTypes {
  static const EventType directMessage = EventType('direct_message', EventChannel.message, encrypt: true, b64encode: true);

  static const EventType userMessage = EventType('user_message', EventChannel.message, encrypt: true, b64encode: true);

  static const EventType chatTyping = EventType('chat_typing', EventChannel.message, ack: EventAck.noAck, encrypt: true, b64encode: true);

  /// Crypto-internal — re-exported so tests can refer to it as
  /// `TestEventTypes.lowPrekeysCount` without importing from the
  /// crypto layer directly.
  static const EventType lowPrekeysCount = SignalEventTypes.lowPrekeysCount;

  /// Comm-pipe internal ack type (alias for clarity in tests).
  static const EventType messageAck = EventType.commPipeAck;

  static const List<EventType> values = <EventType>[directMessage, userMessage, chatTyping];
}

/// Registry that mirrors what an app would build at startup.
final EventTypeRegistry kTestEventTypeRegistry = EventTypeRegistry(<EventType>[...TestEventTypes.values, ...SignalEventTypes.values]);
