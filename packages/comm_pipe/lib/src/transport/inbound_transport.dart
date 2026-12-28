/// Raw event received from the realtime transport before decoding.
class RawInboundEvent {
  /// Transport-assigned unique identifier (Pusher event UUID).
  final String id;

  /// Wire-level event name (maps to [EventType.wireValue]).
  final String name;

  /// Opaque payload string (may be encrypted).
  final String data;

  /// Sender address extracted from the transport envelope.
  final String senderAddr;

  /// Event timestamp in milliseconds since epoch.
  final int timestamp;

  /// Whether the sender indicated they are busy (call-specific).
  final bool isBusy;

  /// Per-sender sequence number from the wire payload.
  /// `null` for non-encrypted events or legacy senders without seqno support.
  final int? seqno;

  /// AM-1310 — opaque wire routing hint (the app's `encryption_type` sibling
  /// field), extracted at ingest and carried through to the injected codec so it
  /// can route group vs pairwise on the authoritative field, not only the in-band
  /// frame byte. comm_pipe never interprets it. Null when the app does not
  /// configure an `encryptionTypeKey` or the sender omits it.
  final String? encryptionType;

  /// PRD-261 IT-3 — the cleartext destination chat id (the app's `into` sibling
  /// field), extracted at ingest and carried through so a decrypt FAILURE — whose
  /// payload (and hence its in-frame group id) is unavailable — can still be
  /// routed to the right chat. comm_pipe never interprets it; it is a routing
  /// hint only, never authority (the app confirms it names a real local group
  /// before using it). Null when the app does not configure an `intoKey` or the
  /// sender omits it.
  final String? cleartextChatId;

  /// Opaque receipt owned by the concrete transport.
  ///
  /// A journal-backed transport uses this to retain its own copy until
  /// [InboundTransport.confirmAccepted] proves that comm_pipe either persisted
  /// the envelope or had already durably accounted for it. The value is never
  /// sent over the wire and is never interpreted by comm_pipe.
  final String? transportReceiptId;

  /// Zero-based part index for a transport frame that expanded into multiple
  /// [RawInboundEvent]s (for example a batched Pusher frame).
  final int transportReceiptPart;

  /// Total number of accepted parts required before the transport may release
  /// [transportReceiptId].
  final int transportReceiptParts;

  const RawInboundEvent({
    required this.id,
    required this.name,
    required this.data,
    required this.senderAddr,
    required this.timestamp,
    this.isBusy = false,
    this.seqno,
    this.encryptionType,
    this.cleartextChatId,
    this.transportReceiptId,
    this.transportReceiptPart = 0,
    this.transportReceiptParts = 1,
  });
}

/// Connection-lifecycle event reported by an [InboundTransport].
///
/// Concrete transports MAY emit these on
/// [InboundTransport.connectionEvents] so consumers (e.g. `CommPipe`)
/// can drive their public connection-state machine from real transport
/// transitions instead of polling [InboundTransport.isConnected] or
/// relying on explicit `waitForConnection()` calls. Default abstract
/// implementation emits nothing.
enum InboundTransportConnectionState { connecting, connected, disconnected }

/// Realtime inbound transport interface (e.g. Pusher WebSocket).
abstract class InboundTransport {
  /// Stream of raw events from the realtime channel.
  Stream<RawInboundEvent> get events;

  /// A signal that the realtime subscription delivered a frame, including
  /// frames that never appear on [events] (filtered presence, memory-only).
  ///
  /// The heartbeat treats silence on [events] as a dead socket. A channel
  /// whose only traffic is filtered still has a live subscription, and
  /// tearing it down is what drops the next call until the HTTP drain.
  /// Protocol ping and pong are not this signal: they keep flowing on a
  /// socket whose channel was already unsubscribed.
  ///
  /// A fresh empty stream per access, so a second [listen] (a pipe that
  /// starts twice) is not a second listener on one single-subscription stream.
  // ignore: prefer_const_constructors
  Stream<void> get liveness => Stream<void>.empty();

  /// Open the connection and start receiving.
  Future<void> connect();

  /// Close the connection gracefully.
  Future<void> disconnect();

  /// Connect and block until the subscription is confirmed, or [timeout].
  Future<void> waitForConnection({Duration timeout = const Duration(seconds: 10)});

  /// Whether the transport is currently connected and subscribed.
  bool get isConnected;

  /// PRD-CP-43 — force a full reconnect cycle, **ignoring [isConnected]**.
  ///
  /// Used by the heartbeat watchdog when the socket is presumed stale even
  /// though [isConnected] still reports `true` (the iOS suspended-socket
  /// case, PRD-125 §1.4). The default implementation tears the connection
  /// down and brings it back up; production transports MAY override to
  /// integrate with their own reconnect bookkeeping.
  Future<void> reconnect() async {
    await disconnect();
    await connect();
  }

  /// PRD-253 — last-resort recovery: discard the underlying client entirely and
  /// rebuild it, **ignoring every connection flag**.
  ///
  /// Distinct from [reconnect] because a disconnect/connect cycle reuses the same
  /// client object, and a client can wedge in ways no reconnect can clear (a
  /// one-way disposed latch, a stale channel cache, a lifecycle stream that never
  /// emits again). This is the in-process equivalent of restarting the app.
  ///
  /// Driven by the heartbeat's absolute-silence floor — the last healer to run,
  /// after the reconnect ladder, the hard reset and the disconnect grace have all
  /// had their chance. The default implementation falls back to [reconnect] so
  /// transports without a replaceable client (fakes, the fetch transport) keep
  /// working unchanged.
  ///
  /// [keepBackoff] is for whoever only notices that the connection is still away, as the heartbeat does: the delays between attempts go on
  /// as they were. Without it they begin anew, for something has changed: another network, the computer woke up, the app asks for it.
  Future<void> rebuild({bool keepBackoff = false}) => reconnect();

  /// Stream of connection-lifecycle transitions observed by the
  /// underlying client.
  ///
  /// Default implementation returns an empty stream — implementers
  /// that have no connection-event source (test mocks, fake adapters)
  /// inherit this behaviour without needing to override. Production
  /// transports SHOULD override and emit:
  ///
  /// * [InboundTransportConnectionState.connecting] when a reconnect
  ///   attempt is about to be performed (so consumers can surface a
  ///   `connecting` state during recovery cycles);
  /// * [InboundTransportConnectionState.connected] when the underlying
  ///   client confirms a fully established + subscribed connection;
  /// * [InboundTransportConnectionState.disconnected] when the
  ///   underlying client transitions away from established.
  Stream<InboundTransportConnectionState> get connectionEvents => const Stream<InboundTransportConnectionState>.empty();

  /// Confirms that [event] no longer depends on a transport-owned journal copy.
  ///
  /// [InboundPipe] invokes this only after its durable store accepted the raw
  /// envelope, or when dedup proves that the same event was already accounted
  /// for. Transports without a journal inherit the no-op implementation.
  Future<void> confirmAccepted(RawInboundEvent event) async {}
}
