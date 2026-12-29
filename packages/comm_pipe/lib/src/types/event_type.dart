import 'event_channel.dart';
import 'event_ack.dart';
import 'event_source.dart';

/// Identifies a specific kind of communication event.
///
/// Each type belongs to exactly one [EventChannel] and carries a unique
/// [wireValue] used for serialization on the transport layer.
///
/// `comm_pipe` ships exactly one type — [commPipeAck], the package's own
/// ACK envelope. All other event types are owned and constructed by the
/// integrating layer (`signal_secure_messenger` for crypto-internal
/// events, the app for business events) and registered via
/// `EventTypeRegistry`.
class EventType {
  final String wireValue;
  final EventChannel channel;
  final EventSource source;
  final EventAck ack;
  final String batchNode;

  /// Explicit catalogue opt-in: one logical wire UUID may have independent
  /// durable deliveries to several recipients. Ordinary IDs remain unique.
  final bool recipientScopedId;

  /// Whether an event of this type is worth nothing a few seconds later, like
  /// "is typing". Such an event stays in memory and is never stored, neither
  /// before it is sent nor after it is received:
  ///
  /// - One request carries it, behind the stored events: the next one that has
  ///   room. It is dropped when that request fails and when it has waited too
  ///   long for one: another comes soon enough (see `MomentaryOutbox` for the
  ///   limits).
  /// - A received one is acknowledged with the next request and handed over
  ///   with the next pass, in its place among the stored ones. When the
  ///   process ends before that, it is gone.
  ///
  /// Explicit opt-in for each type. It cannot be encrypted: a session that
  /// moves on must not depend on something that may be dropped.
  final bool momentary;

  /// Whether the codec pipeline should run end-to-end encryption on the
  /// body. Consumed by `EncryptionPolicy.shouldEncrypt(wireValue)` inside
  /// `signal_crypto`'s `SignalCodec`.
  ///
  /// `encrypt: false` means the body travels in cleartext (gzip+base64
  /// inside `SignalCodec.encode`, plain JSON if a `PassthroughCodec` is
  /// registered for the type).
  final bool encrypt;

  /// Whether the codec registry should wrap the resolved inner codec
  /// with `Base64WrapperCodec` at registration time. Adds an outer
  /// base64 frame on top of whatever the inner codec produced.
  ///
  /// Independent of [encrypt]:
  /// - `encrypt: true,  b64encode: true`  → user-driven encrypted
  ///   messaging (e.g. `directMessage`). Wire output is the canonical
  ///   `B64outer( B64inner( encrypt( gzip( json ) ) ) )`.
  /// - `encrypt: true,  b64encode: false` → encrypted but no extra wrap
  ///   (currently unused in production; reserved for non-batched
  ///   transports).
  /// - `encrypt: false, b64encode: false` → plaintext. The inner codec
  ///   decides the exact wire shape (the registry can register
  ///   `PassthroughCodec` explicitly when plain JSON is required, as
  ///   for [commPipeAck]).
  /// - `encrypt: false, b64encode: true`  → plaintext with outer base64
  ///   framing (transport-opaque). No current use; the field stays
  ///   orthogonal so future transports can opt in without an enum
  ///   migration.
  ///
  /// Defaults to `false` so newly declared types do not opt into
  /// `Base64WrapperCodec` by accident.
  final bool b64encode;

  const EventType(
    this.wireValue,
    this.channel, {
    this.source = EventSource.sender,
    this.ack = EventAck.needsAck,
    this.batchNode = '',
    this.encrypt = true,
    this.b64encode = false,
    this.recipientScopedId = false,
    this.momentary = false,
  }) : assert(!momentary || !encrypt && !recipientScopedId, 'a momentary type is neither encrypted nor delivered recipient by recipient');

  /// The package's intrinsic ACK envelope.
  ///
  /// Sent by `InboundPipe.sendAck` in response to inbound events whose
  /// [EventType.ack] is [EventAck.needsAck], and consumed by
  /// `InboundPipe._markDeliveredFromAckPayload` to advance outbound
  /// tickets to [EventStatus.delivered].
  ///
  /// Reserved wire value: `'message_ack'`. Apps MUST NOT define another
  /// event type with this wire value or register a different codec for
  /// it (the DI layer pre-registers `PassthroughCodec` for this type
  /// regardless of [b64encode]).
  static const EventType commPipeAck = EventType(
    'message_ack',
    EventChannel.system,
    source: EventSource.sender,
    ack: EventAck.noAck,
    batchNode: 'messages.acknowledge',
    encrypt: false,
    b64encode: false,
  );

  /// PRD-CP-43 — the package's intrinsic liveness probe.
  ///
  /// Sent by `HeartbeatController` (via `InboundPipe`) to this device's
  /// own address when the inbound realtime socket has been idle for the
  /// heartbeat interval, and consumed by `InboundPipe.processQueue`
  /// purely to record round-trip time. Never dispatched to app
  /// subscribers, never ACKed, never encrypted.
  ///
  /// Reserved wire value: `'heartbeat'`. Apps MUST NOT define another
  /// event type with this wire value. The DI layer pre-registers
  /// `PassthroughCodec` for it regardless of [b64encode], and
  /// [EventTypeRegistry] force-includes it so the echo round-trips
  /// regardless of the host catalogue. Relies on the backend echoing a
  /// self-addressed batch event back over Pusher (PRD-CP-43 §3).
  static const EventType commPipeHeartbeat = EventType(
    'heartbeat',
    EventChannel.system,
    source: EventSource.sender,
    ack: EventAck.noAck,
    batchNode: 'messages.heartbeat',
    encrypt: false,
    b64encode: false,
  );

  @override
  bool operator ==(Object other) => identical(this, other) || other is EventType && wireValue == other.wireValue;

  @override
  int get hashCode => wireValue.hashCode;

  @override
  String toString() => 'EventType($wireValue)';
}
