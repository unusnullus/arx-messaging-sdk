import 'dart:async';
import 'dart:convert';

import 'package:dart_pusher_channels/dart_pusher_channels.dart';

import 'package:pipe_log/pipe_log.dart';
import 'package:comm_pipe/src/transport/impl/pusher_additional_channels.dart';
import 'package:comm_pipe/src/transport/impl/pusher_channel_set.dart';
import 'package:comm_pipe/src/transport/impl/pusher_batch_auth.dart';
import 'package:comm_pipe/src/transport/impl/pusher_frame_policy.dart';

import '../../types/event_source.dart';
import '../../types/event_type.dart';
import '../../types/event_type_registry.dart';
import '../inbound_transport.dart';
import 'inbound_reconnect_controller.dart';
import 'pusher_client_adapter.dart';

/// Generic inbound frame received from a websocket-like channel.
class InboundFrame {
  final String? name;
  final String? data;
  final String? transportReceiptId;
  final String? channelName;
  final bool memoryOnly;

  const InboundFrame({required this.name, required this.data, this.transportReceiptId, this.channelName, this.memoryOnly = false});
}

/// Runtime hooks provided by the app layer.
///
/// The package stays transport-client agnostic by consuming this delegate
/// instead of depending directly on app services.
class PusherInboundRuntime {
  final Stream<InboundFrame> frames;
  final Future<void> Function() connect;
  final Future<void> Function() disconnect;
  final Future<void> Function(Duration timeout) waitForConnection;
  final bool Function() isConnected;

  /// Optional hook invoked for filtered events.
  final FutureOr<void> Function(String eventName, Map<String, dynamic>? decodedPayload)? onFilteredEvent;
  final FutureOr<void> Function(InboundFrame frame)? onMemoryOnlyFrame;

  /// Optional hook invoked after a successful connect/waitForConnection call.
  final FutureOr<void> Function()? onConnected;

  /// Connection-lifecycle transitions reported by the underlying
  /// websocket client. Default is an empty stream — fakes and external
  /// runtimes that do not surface lifecycle transitions inherit a
  /// no-op contract.
  ///
  /// The Pusher-backed runtime built by
  /// [PusherProtocolInboundTransport.fromPusherChannels] populates
  /// this stream from the dart_pusher_channels lifecycle stream so
  /// `CommPipe.onConnectionState()` can drive its public state machine
  /// without polling [isConnected] or relying on
  /// [waitForConnection] being called.
  final Stream<InboundTransportConnectionState> connectionEvents;

  /// Releases a runtime-owned durable frame after all raw events derived from
  /// that frame have been accepted by comm_pipe.
  final Future<void> Function(String receiptId)? onAccepted;

  const PusherInboundRuntime({
    required this.frames,
    required this.connect,
    required this.disconnect,
    required this.waitForConnection,
    required this.isConnected,
    this.onFilteredEvent,
    this.onMemoryOnlyFrame,
    this.onConnected,
    this.connectionEvents = const Stream<InboundTransportConnectionState>.empty(),
    this.onAccepted,
  });
}

/// Configuration for creating a default websocket runtime backed by
/// `dart_pusher_channels`.
class PusherChannelsRuntimeConfig {
  final PusherChannelSet? additionalChannels;
  final void Function(String channel)? onAdditionalSubscribed;
  final PusherFramePolicy framePolicy;
  final String scheme;
  final String host;
  final int port;
  final String key;
  final String channelName;
  final bool isPrivateChannel;
  final Uri authEndpoint;

  /// Supplies the `Authorization: Bearer <token>` value for the private-channel
  /// auth POST. Called on **every** authorization, including each
  /// re-subscription after a reconnect, so a rotated token takes effect without
  /// rebuilding the transport (AM-2622). It may be asynchronous (AM-2611): the
  /// auth POST waits for it, so a host can check something first (the web
  /// re-reads its proxy's identity) and throw to refuse — the authorization
  /// then fails without any request, as a failed auth POST would.
  final FutureOr<String> Function()? authBearerTokenProvider;

  /// AM-2611 — sends the private-channel authorization POST in place of
  /// `dart_pusher_channels`' own `http.post`, for a host whose authorized
  /// requests must all go through its own HTTP client: the web's binds each
  /// one to its dev proxy's identity, so an answer from another proxy fails
  /// the authorization instead of authorizing the channel. It is handed the
  /// request the library would send — [authEndpoint], the bearer from
  /// [authBearerTokenProvider] and the form content type, the url-encoded
  /// `socket_id` / `channel_name` body — with twice [subscriptionAckTimeout]
  /// (60 s when that deadline is disabled) as its timeout, and may throw to
  /// fail the authorization. The bound is that long so it never expires before
  /// the reconnect ladder has torn a hung attempt down: native's POST has no
  /// timeout, and a timeout that landed first would be a refusal, which halts
  /// the ladder instead of retrying. Its answer is read as the library reads
  /// one: HTTP 200 and a JSON object with an `auth` string, anything else is a
  /// [PusherChannelAuthRejected]. `null` (native, the default): the library
  /// posts, exactly as before.
  final PusherChannelAuthPost? authPost;

  /// Additional channels whose names it matches authorize together, one batch
  /// POST per short window ([PusherBatchAuth]), through [authPost] when set.
  /// `null`, the default: every channel authorizes alone, as before.
  final PusherBatchAuth? batchAuth;
  final Duration activityTimeout;
  final Duration pongTimeout;

  /// Replaces the server's `activity_timeout` as the quiet period before a
  /// `pusher:ping`. Null keeps the library's rule: the server's value, then
  /// [activityTimeout]. Windows sets this to Graphene's 60s cadence.
  final Duration? activityDurationOverride;
  final LogFn? onLog;

  /// Reconnect policy applied to inbound transport errors. Default is
  /// the conservative production policy (500 ms initial → 15 s cap,
  /// ± 50 % jitter, hard reset after 3 consecutive same-type errors,
  /// PRD-229 A3: 60 s idle poll after four minutes).
  final PusherInboundReconnectPolicy reconnectPolicy;

  /// PRD-229 A3 — optional connectivity predicate injected by the app
  /// (comm_pipe stays app-agnostic; same closure-injection pattern as
  /// [authBearerTokenProvider]). While it returns `false` the reconnect
  /// controller slow-polls at the policy's `idleDelay` instead of
  /// burning the fast backoff ladder. `null` means always-available.
  final bool Function()? isNetworkAvailable;

  /// PRD-253 WS-1 — upper bound on a single `client.connect()`.
  ///
  /// Nothing below this bounds it. `PusherChannelsClient.connect()` resolves an
  /// internal completer that is completed only by a received frame or a socket
  /// error; `HttpClient.connectionTimeout` is null by default and
  /// `WebSocket.connect` never sets one, so the TLS handshake and the 101
  /// upgrade response are unbounded. Measured: a blackholed SYN errors at 75 s
  /// (Darwin `TCP_CONN_KEEPINIT`) and recovers, but a peer that completes TCP
  /// and then goes silent — captive portal, stalling proxy, VPN filter — never
  /// resolves at all. Without this timeout the `_connecting` latch is held
  /// forever and every recovery path in the app is disabled.
  final Duration connectTimeout;

  /// PRD-253 WS-1 — upper bound on a single `client.disconnect()`.
  ///
  /// Belt, not the bug: the WS close handshake was measured at 2 ms even against
  /// a silent peer (dart:io self-bounds it with a 5 s close timer, and the
  /// adapter discards the close future). But `disconnect()` is on the watchdog's
  /// recovery path, so it must not be able to strand it.
  final Duration disconnectTimeout;

  /// PRD-253 WS-3 — how long to wait for `pusher_internal:subscription_succeeded`
  /// after sending `subscribe()` before treating the subscription as failed and
  /// handing the reconnect ladder an error.
  ///
  /// `PrivateChannel.subscribe()` is `void … async` — it awaits an auth POST
  /// internally and, on any failure, silently returns without sending the
  /// subscribe frame. Nothing outside can await or time that out, so an
  /// explicit ack deadline is the only way to notice.
  ///
  /// **Must comfortably exceed the channel-auth round trip**, which this deadline
  /// wholly contains: the clock starts when `subscribe()` is called, and the auth
  /// POST happens *inside* it with no timeout of its own (a host's [authPost] is
  /// bounded at twice this deadline, so its timeout lands only after the ladder
  /// has torn the attempt down). At 10 s this fired spuriously on any cold-radio
  /// auth slower than ~9 s — normal on cellular — and each false expiry cost a
  /// full socket teardown plus another auth POST.
  /// 30 s matches the app's own HTTP baseline.
  final Duration subscriptionAckTimeout;

  /// PRD-253 WS-0 — cadence of the periodic `inbound health:` line.
  /// `Duration.zero` disables it (used by tools and unit tests).
  final Duration healthLogInterval;

  const PusherChannelsRuntimeConfig({
    this.additionalChannels,
    this.onAdditionalSubscribed,
    this.framePolicy = const PusherFramePolicy(),
    this.scheme = 'wss',
    required this.host,
    this.port = 443,
    required this.key,
    required this.channelName,
    this.isPrivateChannel = true,
    required this.authEndpoint,
    this.authBearerTokenProvider,
    this.authPost,
    this.batchAuth,
    this.activityTimeout = const Duration(milliseconds: 10000),
    this.pongTimeout = const Duration(milliseconds: 5000),
    this.activityDurationOverride,
    this.onLog,
    this.reconnectPolicy = const PusherInboundReconnectPolicy(),
    this.isNetworkAvailable,
    this.connectTimeout = const Duration(seconds: 20),
    this.disconnectTimeout = const Duration(seconds: 5),
    this.subscriptionAckTimeout = const Duration(seconds: 30),
    this.healthLogInterval = const Duration(seconds: 60),
  });
}

/// PRD-229 A3 — fallback network predicate when the app injects none.
bool _networkAlwaysAvailable() => true;

/// Wire-level parser configuration for [PusherProtocolInboundTransport].
class PusherInboundTransportConfig {
  final PusherFramePolicy framePolicy;
  final Set<String> filteredEventNames;
  final String uuidKey;
  final String timestampKey;
  final String senderAddrKey;
  final String isBusyKey;
  final String eventNameKey;
  final String senderFallback;
  final Duration defaultWaitTimeout;
  final String Function() idGenerator;
  final int Function() nowMs;

  /// App-supplied catalogue used when extracting the payload body from
  /// inbound frames. Sender-origin events have a nested `payload` field
  /// that must be unwrapped — server-origin events are passed through
  /// as-is. Unknown wire values default to the server-origin path.
  final EventTypeRegistry registry;

  /// Optional app hook to derive the final sender [Addr] from the extracted
  /// base sender and the raw inbound frame — e.g. to append a device token
  /// carried in a sibling wire field. Keeps comm_pipe agnostic to the app's
  /// address convention. When null (default) the base sender is used verbatim.
  final String Function(String baseSender, Map<String, dynamic> frame)? senderAddrResolver;

  /// AM-1310 — optional wire field name whose value (e.g. `encryption_type` →
  /// `sk` / `pair_wise`) is extracted at ingest and carried on
  /// [RawInboundEvent.encryptionType] for the injected codec to route on. The
  /// value is treated as an opaque string (comm_pipe never interprets it). Null
  /// (default) → not extracted; behaviour unchanged for tools/tests.
  final String? encryptionTypeKey;

  /// PRD-261 IT-3 — optional wire field name whose value is the cleartext
  /// destination chat id (e.g. `into`). Extracted at ingest and carried on
  /// [RawInboundEvent.cleartextChatId] so a decrypt FAILURE (opaque payload) can
  /// still be routed to the right chat. Opaque to comm_pipe. Null (default) → not
  /// extracted; behaviour unchanged for tools/tests.
  final String? intoKey;

  const PusherInboundTransportConfig({
    this.framePolicy = const PusherFramePolicy(),
    required this.registry,
    this.filteredEventNames = _defaultFilteredEvents,
    this.uuidKey = 'uuid',
    this.timestampKey = 'timestamp',
    this.senderAddrKey = 'registration_id',
    this.isBusyKey = 'is_busy',
    this.eventNameKey = 'name',
    this.senderFallback = '0',
    this.defaultWaitTimeout = const Duration(seconds: 10),
    this.idGenerator = _defaultIdGenerator,
    this.nowMs = _defaultNowMs,
    this.senderAddrResolver,
    this.encryptionTypeKey,
    this.intoKey,
  });
}

/// [InboundTransport] implementation for the existing Pusher wire protocol.
///
/// It emits [RawInboundEvent]s for [InboundPipe] using incoming event names
/// as-is from the transport.
class PusherProtocolInboundTransport implements InboundTransport {
  final PusherInboundRuntime _runtime;
  final PusherInboundTransportConfig _config;
  final Future<void> Function()? _disposeRuntime;

  /// PRD-253 — runtime hook that discards and rebuilds the underlying client.
  /// `null` for externally-supplied runtimes; [rebuild] then falls back to
  /// [reconnect].
  final Future<void> Function({bool keepBackoff})? _rebuildRuntime;

  final StreamController<RawInboundEvent> _controller = StreamController<RawInboundEvent>.broadcast();
  final StreamController<void> _liveness = StreamController<void>.broadcast();
  StreamSubscription<void>? _framesSub;
  int _disconnects = 0;
  final Map<String, _TransportReceiptBarrier> _receiptBarriers = <String, _TransportReceiptBarrier>{};
  bool _disposed = false;

  PusherProtocolInboundTransport({required PusherInboundRuntime runtime, required PusherInboundTransportConfig config})
    : _disposeRuntime = null,
      _rebuildRuntime = null,
      _runtime = runtime,
      _config = config;

  PusherProtocolInboundTransport._internal({
    required PusherInboundRuntime runtime,
    required PusherInboundTransportConfig config,
    required Future<void> Function()? disposeRuntime,
    Future<void> Function({bool keepBackoff})? rebuildRuntime,
  }) : _runtime = runtime,
       _config = config,
       _disposeRuntime = disposeRuntime,
       _rebuildRuntime = rebuildRuntime;

  /// Convenience constructor that hides websocket runtime wiring details.
  ///
  /// [onFilteredEvent] is called for every event whose name appears in
  /// [config.filteredEventNames] (default: `feature_flag_updated`,
  /// `update_status`, `wont_process`). Use it to wire app-layer side-effects
  /// without touching comm_pipe internals.
  /// [clientAdapter] is a **test seam** (PRD-253): pass a fake to drive
  /// lifecycle transitions, channel events, and hanging connect/disconnect legs
  /// without a real WebSocket. Production callers omit it and get
  /// [DartPusherChannelsClientAdapter].
  factory PusherProtocolInboundTransport.fromPusherChannels({
    required PusherChannelsRuntimeConfig runtimeConfig,
    required PusherInboundTransportConfig config,
    FutureOr<void> Function(String eventName, Map<String, dynamic>? payload)? onFilteredEvent,
    FutureOr<void> Function(InboundFrame frame)? onMemoryOnlyFrame,
    PusherClientAdapter? clientAdapter,
  }) {
    final runner = _PusherChannelsRuntimeRunner(
      config: runtimeConfig,
      onFilteredEvent: onFilteredEvent,
      onMemoryOnlyFrame: onMemoryOnlyFrame,
      clientAdapter: clientAdapter,
    );
    return PusherProtocolInboundTransport._internal(
      runtime: runner.runtime,
      config: config,
      disposeRuntime: runner.dispose,
      rebuildRuntime: runner.rebuildClient,
    );
  }

  @override
  Stream<RawInboundEvent> get events => _controller.stream;

  @override
  Stream<void> get liveness => _liveness.stream;

  @override
  bool get isConnected => _runtime.isConnected();

  @override
  Stream<InboundTransportConnectionState> get connectionEvents => _runtime.connectionEvents;

  @override
  Future<void> confirmAccepted(RawInboundEvent event) async {
    final String? receiptId = event.transportReceiptId;
    if (receiptId == null) return;
    final _TransportReceiptBarrier? barrier = _receiptBarriers[receiptId];
    if (barrier == null || !barrier.accept(event.transportReceiptPart)) return;
    _receiptBarriers.remove(receiptId);
    await _runtime.onAccepted?.call(receiptId);
  }

  @override
  Future<void> connect() async {
    _ensureListening();
    await _runtime.connect();
    await _runtime.onConnected?.call();
  }

  @override
  Future<void> disconnect() async {
    _disconnects++;
    // The runtime first: it must know about the stop before this first awaits.
    final Future<void> stopped = _runtime.disconnect();
    final StreamSubscription<void>? frames = _framesSub;
    _framesSub = null;
    await Future.wait(<Future<void>>[stopped, if (frames != null) frames.cancel()]);
  }

  @override
  Future<void> waitForConnection({Duration timeout = const Duration(seconds: 10)}) async {
    _ensureListening();
    await _runtime.waitForConnection(timeout);
    await _runtime.onConnected?.call();
  }

  /// PRD-CP-43 — heartbeat-watchdog hard reset. Routes through the
  /// runtime's [disconnect] + [connect] (which reset the PRD-125
  /// reconnect controller and re-subscribe the channel), regardless of
  /// the possibly-stale [isConnected] flag.
  @override
  Future<void> reconnect() async {
    if (_disposed) return;
    final Future<void> stopped = disconnect();
    final int own = _disconnects;
    await stopped;
    // A stop while this waited for the old socket wins over the reconnect.
    if (own != _disconnects) return;
    await connect();
  }

  /// PRD-253 — see [InboundTransport.rebuild]. Delegates to the runtime runner,
  /// which discards the `dart_pusher_channels` client and re-subscribes its
  /// lifecycle stream. Falls back to [reconnect] for an externally-supplied
  /// runtime that has no rebuild hook.
  @override
  Future<void> rebuild({bool keepBackoff = false}) async {
    if (_disposed) return;
    final Future<void> Function({bool keepBackoff})? hook = _rebuildRuntime;
    if (hook == null) {
      await reconnect();
      return;
    }
    // Out of the field first: a stop and a start meanwhile put a new one there.
    final StreamSubscription<void>? frames = _framesSub;
    _framesSub = null;
    await frames?.cancel();
    await hook(keepBackoff: keepBackoff);
    _ensureListening();
    await _runtime.onConnected?.call();
  }

  /// Release stream resources owned by this transport.
  Future<void> dispose() async {
    _disposed = true;
    await _framesSub?.cancel();
    _framesSub = null;
    await _disposeRuntime?.call();
    await _controller.close();
    if (!_liveness.isClosed) await _liveness.close();
  }

  void _ensureListening() {
    if (_disposed || _framesSub != null) return;
    _framesSub = _runtime.frames.asyncMap(_handleFrame).listen((_) {});
  }

  Future<void> _handleFrame(InboundFrame frame) async {
    final String? eventName = frame.name;
    if (eventName == null || eventName.isEmpty) {
      await _acceptUnprocessableFrame(frame.transportReceiptId);
      return;
    }

    // Before the filter. A presence frame never reaches [events], and the
    // heartbeat would otherwise call the subscription idle and unsubscribe it.
    if (!_liveness.isClosed) _liveness.add(null);

    if (_config.framePolicy.isDiscarded(eventName)) {
      await _acceptUnprocessableFrame(frame.transportReceiptId);
      return;
    }
    if (frame.memoryOnly || _config.framePolicy.isMemoryOnly(eventName)) {
      await _runtime.onMemoryOnlyFrame?.call(frame);
      await _acceptUnprocessableFrame(frame.transportReceiptId);
      return;
    }

    final Object? decoded = _tryDecodeData(frame.data);

    if (frame.data != null && frame.data!.isNotEmpty && decoded == null) {
      await _acceptUnprocessableFrame(frame.transportReceiptId);
      return;
    }

    if (decoded is List) {
      await _handleBatchFrame(eventName, decoded, frame.transportReceiptId, frame.channelName);
    } else {
      final Map<String, dynamic>? payload = decoded is Map<String, dynamic>
          ? decoded
          : (decoded is Map ? decoded.cast<String, dynamic>() : null);
      await _handleSingleFrame(eventName, payload, frame.data ?? '', frame.transportReceiptId);
    }
  }

  Future<void> _acceptUnprocessableFrame(String? receiptId) async {
    if (receiptId != null) await _runtime.onAccepted?.call(receiptId);
  }

  Future<void> _handleSingleFrame(String eventName, Map<String, dynamic>? payload, String rawData, String? transportReceiptId) async {
    if (_config.filteredEventNames.contains(eventName)) {
      final hook = _runtime.onFilteredEvent;
      if (hook != null) {
        await Future<void>.sync(() => hook(eventName, payload));
      }
      if (transportReceiptId != null) await _runtime.onAccepted?.call(transportReceiptId);
      return;
    }

    if (transportReceiptId != null) {
      _receiptBarriers[transportReceiptId] = _TransportReceiptBarrier(1);
    }

    _controller.add(
      RawInboundEvent(
        id: _extractId(payload),
        name: eventName,
        data: _extractPayloadData(eventName: eventName, payload: payload, fallbackRawData: rawData),
        senderAddr: _extractSender(payload),
        timestamp: _extractTimestamp(payload),
        isBusy: _extractIsBusy(payload),
        seqno: _extractSeqno(payload),
        encryptionType: _extractEncryptionType(payload),
        cleartextChatId: _extractInto(payload),
        transportReceiptId: transportReceiptId,
      ),
    );
  }

  Future<void> _handleBatchFrame(String frameEventName, List<dynamic> items, String? transportReceiptId, String? channelName) async {
    final List<({String eventName, Map<String, dynamic> payload})> accepted = <({String eventName, Map<String, dynamic> payload})>[];
    for (final dynamic item in items) {
      if (item is! Map) continue;

      final Map<String, dynamic> payload = item is Map<String, dynamic> ? item : item.cast<String, dynamic>();

      final String elementName = (payload[_config.eventNameKey] as String?) ?? frameEventName;

      if (_config.framePolicy.isDiscarded(elementName)) continue;
      if (_config.framePolicy.isMemoryOnly(elementName)) {
        await _runtime.onMemoryOnlyFrame?.call(InboundFrame(name: elementName, data: jsonEncode(payload), channelName: channelName));
        continue;
      }

      if (_config.filteredEventNames.contains(elementName)) {
        final hook = _runtime.onFilteredEvent;
        if (hook != null) {
          await Future<void>.sync(() => hook(elementName, payload));
        }
        continue;
      }

      accepted.add((eventName: elementName, payload: payload));
    }

    if (accepted.isEmpty) {
      if (transportReceiptId != null) await _runtime.onAccepted?.call(transportReceiptId);
      return;
    }

    if (transportReceiptId != null) {
      _receiptBarriers[transportReceiptId] = _TransportReceiptBarrier(accepted.length);
    }

    for (int index = 0; index < accepted.length; index++) {
      final ({String eventName, Map<String, dynamic> payload}) item = accepted[index];
      final String elementName = item.eventName;
      final Map<String, dynamic> payload = item.payload;

      final String elementRawData = jsonEncode(payload);

      _controller.add(
        RawInboundEvent(
          id: _extractId(payload),
          name: elementName,
          data: _extractPayloadData(eventName: elementName, payload: payload, fallbackRawData: elementRawData),
          senderAddr: _extractSender(payload),
          timestamp: _extractTimestamp(payload),
          isBusy: _extractIsBusy(payload),
          seqno: _extractSeqno(payload),
          encryptionType: _extractEncryptionType(payload),
          cleartextChatId: _extractInto(payload),
          transportReceiptId: transportReceiptId,
          transportReceiptPart: index,
          transportReceiptParts: accepted.length,
        ),
      );
    }
  }

  Object? _tryDecodeData(String? rawData) {
    if (rawData == null || rawData.isEmpty) return null;
    try {
      return jsonDecode(rawData);
    } catch (_) {
      return null;
    }
  }

  /// For sender-origin events we decode nested `payload`.
  /// For server-origin (or unknown) events we decode the top-level payload map.
  String _extractPayloadData({required String eventName, required Map<String, dynamic>? payload, required String fallbackRawData}) {
    if (payload == null) return fallbackRawData;

    final EventType? eventType = _config.registry.fromWireValue(eventName);
    if (eventType?.source == EventSource.sender) {
      final dynamic nestedPayload = payload['payload'];
      // Ciphertext is carried as a non-empty string. When the server sends
      // `payload: ""`, we must not `jsonEncode("")` — that yields the two-byte
      // string `\"\"`, which is not valid base64 and breaks SignalCodec with
      // FormatException at character 1. A duplicate/placeholder row can then
      // fail inbound processing even though an earlier accepted_call already
      // delivered the real session. Treat as empty JSON object for decode.
      if (nestedPayload is String) {
        return nestedPayload.isNotEmpty ? nestedPayload : '{}';
      }
      if (nestedPayload != null) {
        return jsonEncode(nestedPayload);
      }
      return fallbackRawData;
    }

    return jsonEncode(payload);
  }

  /// AM-1310 — pulls the opaque encryption-type hint from [payload] under the
  /// configured [PusherInboundTransportConfig.encryptionTypeKey]. Null when no
  /// key is configured or the field is absent/empty; comm_pipe never interprets
  /// the value.
  String? _extractEncryptionType(Map<String, dynamic>? payload) {
    final String? key = _config.encryptionTypeKey;
    if (key == null || payload == null) {
      return null;
    }
    final Object? value = payload[key];
    return value is String && value.isNotEmpty ? value : null;
  }

  /// PRD-261 IT-3 — pulls the cleartext destination chat id from [payload] under
  /// the configured [PusherInboundTransportConfig.intoKey]. Null when no key is
  /// configured or the field is absent/empty; comm_pipe never interprets it.
  String? _extractInto(Map<String, dynamic>? payload) {
    final String? key = _config.intoKey;
    if (key == null || payload == null) {
      return null;
    }
    final Object? value = payload[key];
    return value is String && value.isNotEmpty ? value : null;
  }

  String _extractId(Map<String, dynamic>? payload) {
    final dynamic value = payload?[_config.uuidKey];
    if (value is String && value.isNotEmpty) return value;
    if (value != null) return value.toString();
    return _config.idGenerator();
  }

  int _extractTimestamp(Map<String, dynamic>? payload) {
    final dynamic value = payload?[_config.timestampKey];
    if (value is int) return value;
    if (value is num) return value.round();
    if (value is String) {
      final int? parsed = int.tryParse(value);
      if (parsed != null) return parsed;
    }
    return _config.nowMs();
  }

  String _extractSender(Map<String, dynamic>? payload) {
    final dynamic value = payload?[_config.senderAddrKey];
    final String base = (value is String && value.isNotEmpty) ? value : (value != null ? value.toString() : _config.senderFallback);
    final String Function(String, Map<String, dynamic>)? resolver = _config.senderAddrResolver;
    if (resolver != null && payload != null) {
      return resolver(base, payload);
    }
    return base;
  }

  bool _extractIsBusy(Map<String, dynamic>? payload) {
    final dynamic value = payload?[_config.isBusyKey];
    if (value is bool) return value;
    if (value is num) return value != 0;
    if (value is String) return value.toLowerCase() == 'true';
    return false;
  }

  int? _extractSeqno(Map<String, dynamic>? payload) {
    final dynamic value = payload?['seqno'];
    if (value is int) return value;
    if (value is num) return value.round();
    if (value is String) return int.tryParse(value);
    return null;
  }
}

final class _TransportReceiptBarrier {
  _TransportReceiptBarrier(this.expectedParts);

  final int expectedParts;
  final Set<int> _acceptedParts = <int>{};

  bool accept(int part) {
    if (part < 0 || part >= expectedParts) return false;
    _acceptedParts.add(part);
    return _acceptedParts.length == expectedParts;
  }
}

const Set<String> _defaultFilteredEvents = <String>{'feature_flag_updated', 'update_status', 'wont_process'};

String _defaultIdGenerator() => DateTime.now().microsecondsSinceEpoch.toString();

int _defaultNowMs() => DateTime.now().millisecondsSinceEpoch;

class _PusherChannelsRuntimeRunner {
  final PusherChannelsRuntimeConfig config;
  final FutureOr<void> Function(String eventName, Map<String, dynamic>? payload)? _onFilteredEvent;
  final FutureOr<void> Function(InboundFrame frame)? _onMemoryOnlyFrame;
  PusherAdditionalChannels? _additional;
  bool _additionalRebuildPending = false;
  final StreamController<InboundFrame> _framesController = StreamController<InboundFrame>.broadcast();
  final StreamController<InboundTransportConnectionState> _connectionEventsController =
      StreamController<InboundTransportConnectionState>.broadcast();
  final List<StreamSubscription<dynamic>> _channelSubscriptions = <StreamSubscription<dynamic>>[];

  late final PusherClientAdapter _client;
  late StreamSubscription<PusherChannelsClientLifeCycleState> _lifecycleSubscription;
  late final PusherInboundReconnectController _reconnect;

  PusherChannelBinding? _binding;

  /// AM-2324 — every caller currently parked in [_waitForConnection], waiting
  /// for `subscription_succeeded`.
  ///
  /// Ring and answer handlers can wait on the same connection. A single
  /// slot would let the second waiter replace the first, leaving the first
  /// to time out even after the subscription succeeds.
  final List<Completer<void>> _subscriptionWaiters = <Completer<void>>[];
  bool _connected = false;

  /// **Confirmed** subscription state — set only by
  /// `pusher_internal:subscription_succeeded` (PRD-253 WS-3/D3).
  ///
  /// Before PRD-253 this was set optimistically *before* `subscribe()` was even
  /// called, so it meant "attempted", and any subscribe that failed afterwards
  /// (auth non-200, hung auth POST, `subscription_error`) left it latched `true`
  /// with no subscription on the wire and no way to notice.
  bool _subscribed = false;

  /// PRD-253 WS-3 — whether the channel object exists and its three streams are
  /// bound. Separate from [_subscribed] on purpose: `bindToAll()` returns a NEW
  /// stream per call, so re-listening stacks subscriptions and multiplies every
  /// inbound frame. Binding happens once per channel object; **subscribing
  /// happens on every `establishedConnection`**, because the private-channel
  /// auth signature is bound to `socket_id` and the library never re-subscribes
  /// for us.
  bool _channelBound = false;

  bool _connecting = false;
  bool _disposed = false;

  /// From [_disconnect] until the owner connects again.
  ///
  /// `dart_pusher_channels` does not cancel a reconnect it already started when
  /// it is told to disconnect: its `disconnectSafely()` leaves the lifecycle
  /// count alone, so a `_reconnect()` waiting out its delay goes on to open a
  /// socket. Unguarded, the stopped pipe then read `connecting` (a failed
  /// attempt) and nothing restarted it, or `connected` (a successful one) with
  /// its inbound side off, and `SecureMessenger.start()` returned early.
  bool _stopped = false;

  /// PRD-253 WS-0 — wall-clock of the last realtime frame, for the health line.
  int? _lastFrameAtMs;

  Timer? _healthTimer;
  Timer? _subscriptionAckTimer;

  // PRD-125 — diagnostic context attached to connection-error logs so
  // a single capture distinguishes Bad-FD from auth from peer-reset.
  int _errorsSinceStartup = 0;
  PusherChannelsClientLifeCycleState? _lastLifecycle;
  DateTime? _connectedSince;

  // The `refresh` callback handed to us by the dart_pusher_channels
  // `connectionErrorHandler` is only valid inside that handler. We
  // capture the most recent reference so the reconnect controller can
  // invoke it from a deferred timer without re-entering the library's
  // error path.
  void Function()? _latestRefresh;

  /// Counts what makes or ends a connection. A connect whose time runs out reports it only while it is the latest: one that was replaced
  /// would otherwise tear down the connection that replaced it.
  int _connectionTry = 0;

  /// Gives up a connection that brings neither itself nor an error. Whoever starts one, the library too, which reconnects by itself after a
  /// connection ended.
  Timer? _connectDeadline;

  void _armConnectDeadline() {
    _connectDeadline?.cancel();
    final int own = _connectionTry;
    _connectDeadline = Timer(config.connectTimeout, () {
      if (own != _connectionTry || _disposed || _stopped) return;
      config.onLog?.call(LogLevel.error, 'reconnect: no connection and no error in ${config.connectTimeout.inSeconds}s');
      // Its handle belongs to an error before, and would first close the connection that hangs, which may not end. A hard reset has a limit.
      _latestRefresh = null;
      _reconnect.onError(TimeoutException('connect', config.connectTimeout));
    });
  }

  /// The limit of the connection before and an attempt planned for it would cut the new one.
  int _newConnectionTry() {
    _connectDeadline?.cancel();
    _reconnect.dropPlannedAttempt();
    _isOnSocket = false;
    return ++_connectionTry;
  }

  /// Whether what is said about a subscription belongs to the socket there is. Without one it is about the socket before.
  bool _isOnSocket = false;

  bool _isGivenUp(int connectionTry) => connectionTry != _connectionTry || _connected || _disposed || _stopped;

  _PusherChannelsRuntimeRunner({
    required this.config,
    FutureOr<void> Function(String eventName, Map<String, dynamic>? payload)? onFilteredEvent,
    FutureOr<void> Function(InboundFrame frame)? onMemoryOnlyFrame,
    PusherClientAdapter? clientAdapter,
  }) : _onFilteredEvent = onFilteredEvent,
       _onMemoryOnlyFrame = onMemoryOnlyFrame {
    _client = clientAdapter ?? DartPusherChannelsClientAdapter(config: config);
    final PusherChannelSet? additional = config.additionalChannels;
    if (additional != null) {
      _additional = PusherAdditionalChannels(
        channelSet: additional,
        client: _client,
        onFrame: _framesController.add,
        ackTimeout: config.subscriptionAckTimeout,
        onFailure: _handleAdditionalFailure,
        onSubscribed: config.onAdditionalSubscribed,
      );
    }
    _client.registerConnectionErrorHandler(_handleConnectionError);

    _reconnect = PusherInboundReconnectController(
      policy: config.reconnectPolicy,
      onRefresh: () {
        final void Function()? refresh = _latestRefresh;
        if (refresh == null) {
          // PRD-253 — FALL BACK TO A HARD RESET, never return empty-handed.
          //
          // `_latestRefresh` is only ever captured inside the library's
          // connection-error handler, so it is null for every failure the
          // library does not report as a *socket* error: a connect timeout
          // (WS-1), a clean peer close, a pong timeout, or a subscription
          // rejection. Returning here made attempt 1 a silent no-op AND
          // produced no new error, so `onError` was never called again —
          // measured end state: `pending=false halted=false stopped=false
          // attempts=1` with nothing scheduled. That is a silent stall in
          // exactly the failure class WS-1 exists to detect.
          config.onLog?.call(LogLevel.warn, 'reconnect: no refresh handle captured — escalating to a hard reset');
          unawaited(_hardReset());
          return;
        }
        _newConnectionTry();
        try {
          refresh();
          // Again when the connection really begins: before that the library closes the old one and waits a second.
          _armConnectDeadline();
        } catch (error) {
          config.onLog?.call(LogLevel.error, 'reconnect refresh() threw: ${error.runtimeType}');
          unawaited(_hardReset());
        }
      },
      onHardReset: _hardReset,
      onLog: config.onLog,
      onAttemptScheduled: () {
        if (!_connectionEventsController.isClosed) {
          _connectionEventsController.add(InboundTransportConnectionState.connecting);
        }
      },
      isNetworkAvailable: config.isNetworkAvailable ?? _networkAlwaysAvailable,
    );

    _lifecycleSubscription = _client.lifecycleStream.listen((state) {
      unawaited(_handleLifecycle(state));
    });

    // PRD-253 WS-0 — periodic health line. Every defect in the PRD-253 audit is
    // distinguishable from this one line, and several of the states involved
    // emit nothing at all today.
  }

  /// PRD-253 WS-0 — arm the periodic health line, idempotently.
  ///
  /// Armed on connect and cancelled on disconnect rather than in the
  /// constructor: `PusherProtocolInboundTransport.dispose()` — the only place
  /// that reached `runner.dispose()` — has **no production caller** (the
  /// abstract `InboundTransport` does not declare `dispose()`, so `InboundPipe`
  /// structurally cannot call it, and the app's teardown ends at `disconnect()`).
  /// A constructor-armed periodic timer therefore outlived every session
  /// rebuild, and each leaked runner kept logging `inbound health:` at `info`
  /// forever — poisoning the very diagnostic WS-0 exists to provide.
  void _armHealthTimer() {
    if (_disposed || _healthTimer != null) return;
    final Duration healthInterval = config.healthLogInterval;
    if (healthInterval <= Duration.zero) return;
    _healthTimer = Timer.periodic(healthInterval, (_) => _logHealth());
  }

  void _cancelHealthTimer() {
    _healthTimer?.cancel();
    _healthTimer = null;
  }

  static int _nowMs() => DateTime.now().millisecondsSinceEpoch;

  void _handleAdditionalFailure(Object? error) {
    config.onLog?.call(LogLevel.warn, 'additional subscription failed (${error.runtimeType})');
    if (error is! PusherAdditionalChannelCacheFull || _disposed || _additionalRebuildPending) return;
    _additionalRebuildPending = true;
    unawaited(
      rebuildClient()
          .catchError((Object failure) {
            config.onLog?.call(LogLevel.warn, 'additional channel cache rebuild failed (${failure.runtimeType})');
          })
          .whenComplete(() => _additionalRebuildPending = false),
    );
  }

  /// Named so [rebuildClient] can re-register it against a fresh client.
  void _handleConnectionError(Object? error, void Function() refresh) {
    if (_disposed) return;
    _errorsSinceStartup++;
    _connectDeadline?.cancel();
    _latestRefresh = refresh;
    config.onLog?.call(
      LogLevel.error,
      formatInboundConnectionError(error: error, lastLifecycle: _lastLifecycle?.name, errorsSinceStartup: _errorsSinceStartup),
    );
    _reconnect.onError(error);
  }

  /// PRD-253 WS-0 — one-line snapshot of every flag that decides whether the
  /// inbound path can recover. Deliberately `info`: at the production
  /// `commPipeInbound` level the wedge states were previously invisible.
  void _logHealth() {
    if (_disposed) return;
    final int? lastFrame = _lastFrameAtMs;
    config.onLog?.call(
      LogLevel.info,
      'inbound health: lifecycle=${_lastLifecycle?.name ?? 'none'} '
      'connected=$_connected subscribed=$_subscribed channelBound=$_channelBound connecting=$_connecting '
      'msSinceLastFrame=${lastFrame == null ? 'never' : _nowMs() - lastFrame} '
      'attempts=${_reconnect.attempts} halted=${_reconnect.isHalted} stopped=${_reconnect.isStopped} '
      'errorsSinceStartup=$_errorsSinceStartup '
      'waiters=${_subscriptionWaiters.length} '
      'connectedSince=${_connectedSince?.toIso8601String() ?? 'none'}',
    );
  }

  late final PusherInboundRuntime runtime = PusherInboundRuntime(
    frames: _framesController.stream,
    connect: _connect,
    disconnect: _disconnect,
    waitForConnection: _waitForConnection,
    isConnected: () => _connected,
    onFilteredEvent: _onFilteredEvent,
    onMemoryOnlyFrame: _onMemoryOnlyFrame,
    connectionEvents: _connectionEventsController.stream,
  );

  Future<void> _connect({bool keepAttempts = false}) async {
    // PRD-253 — `resume()` BEFORE the guard. `_disconnect()` calls
    // `_reconnect.stop()`, and `resume()` used to sit after this early return.
    // If a queued `establishedConnection` set `_connected = true` while
    // `_disconnect()` was awaiting, the following `_connect()` bailed here and
    // the ladder stayed `stopped` for the life of the process — `onError`
    // returns immediately while stopped, so even the subscription-ack deadline
    // became a no-op and only the heartbeat watchdog remained.
    _reconnect.resume(keepAttempts: keepAttempts);
    _stopped = false;
    if (_connected || _connecting) return;
    _connecting = true;
    final int own = _newConnectionTry();
    _armHealthTimer();
    try {
      // PRD-253 WS-1 — bounded. See [PusherChannelsRuntimeConfig.connectTimeout]
      // for why nothing underneath bounds this. The timeout is what makes the
      // `finally` below reachable, which is what stops `_connecting` from
      // latching `true` for the life of the process.
      await _client.connect().timeout(config.connectTimeout);
    } on TimeoutException catch (error) {
      if (!_isGivenUp(own)) _connectDeadline?.cancel();
      config.onLog?.call(
        LogLevel.error,
        'connect timed out after ${config.connectTimeout.inSeconds}s '
        '(lastLifecycle=${_lastLifecycle?.name ?? 'none'}) — treating as a connection error',
      );
      // Hand it to the ladder rather than swallowing it: a timeout is exactly
      // the "connection failed" signal the ladder exists to back off on, and
      // repeated timeouts escalate to a hard reset like any other error type.
      if (!_isGivenUp(own)) {
        _latestRefresh = null;
        _reconnect.onError(error);
      }
    } finally {
      _connecting = false;
    }
  }

  /// Resolves once the socket is established AND the channel subscription is
  /// confirmed, or throws [TimeoutException] after [timeout].
  ///
  /// AM-2324 — preserve these three guarantees for concurrent waiters:
  ///
  /// 1. **Any number of concurrent callers** are released by one
  ///    `subscription_succeeded` (see [_subscriptionWaiters]).
  /// 2. **The waiter is parked only AFTER the connect leg returns**, and the
  ///    `connected && subscribed` fast path is re-checked at that point. The
  ///    confirmation can land while `_client.connect()` is still awaited; a
  ///    waiter registered before that leg would miss it. Parking late also
  ///    closes the window where a `disconnected` lifecycle event could
  ///    `completeError` a completer nobody was awaiting yet (PRD-253's
  ///    unhandled-async-error shape).
  /// 3. **[timeout] bounds the whole call**, not just the completer leg. Before,
  ///    the connect leg was bounded only by [PusherChannelsRuntimeConfig.connectTimeout]
  ///    (20 s), so a caller asking for 5 s could block for 25 s.
  Future<void> _waitForConnection(Duration timeout) async {
    if (_connected && _subscribed) return;
    final Stopwatch elapsed = Stopwatch()..start();

    // The established lifecycle already started authorization. A readiness
    // waiter must not replace that socket or send another authorization while
    // its acknowledgement deadline is active; both can lose the first batch.
    if (!_connected || _subscriptionAckTimer == null) {
      if (_connected) {
        _ensureChannelBound();
        _resubscribe(reason: 'waitForConnection');
      }
      _stopped = false;
      final Duration connectBudget = timeout < config.connectTimeout ? timeout : config.connectTimeout;
      // It replaces a connection being made, and that one's limit with it. [timeout] is only the caller's patience.
      _newConnectionTry();
      _armConnectDeadline();
      await _client.connect().timeout(connectBudget);
    }

    if (_connected && _subscribed) {
      config.onLog?.call(
        LogLevel.info,
        'waitForConnection: satisfied during the connect leg after ${elapsed.elapsedMilliseconds}ms — no waiter parked',
      );
      return;
    }

    final Duration remaining = timeout - elapsed.elapsed;
    if (remaining <= Duration.zero) {
      throw TimeoutException('waitForConnection: connect leg consumed the whole budget', timeout);
    }

    final Completer<void> completer = Completer<void>();
    _subscriptionWaiters.add(completer);
    config.onLog?.call(
      LogLevel.info,
      'waitForConnection: waiter parked (waiters=${_subscriptionWaiters.length} connected=$_connected '
      'subscribed=$_subscribed remainingMs=${remaining.inMilliseconds})',
    );
    try {
      await completer.future.timeout(remaining);
    } on TimeoutException {
      config.onLog?.call(
        LogLevel.warn,
        'waitForConnection: timed out after ${elapsed.elapsedMilliseconds}ms '
        '(connected=$_connected subscribed=$_subscribed waiters=${_subscriptionWaiters.length} '
        'lastLifecycle=${_lastLifecycle?.name ?? 'none'})',
      );
      rethrow;
    } finally {
      _subscriptionWaiters.remove(completer);
      // Drain the completer so a later completeError cannot go unhandled.
      if (!completer.isCompleted) {
        completer.complete();
      }
    }
  }

  /// Releases every parked [_waitForConnection] caller. Called from the
  /// `subscription_succeeded` listener — the only place `_subscribed` becomes
  /// true. Returns the number of waiters released, for the log line.
  int _releaseSubscriptionWaiters() {
    if (_subscriptionWaiters.isEmpty) return 0;
    final List<Completer<void>> waiters = List<Completer<void>>.of(_subscriptionWaiters);
    _subscriptionWaiters.clear();
    for (final Completer<void> waiter in waiters) {
      if (!waiter.isCompleted) waiter.complete();
    }
    return waiters.length;
  }

  /// Fails every parked [_waitForConnection] caller with [error]. Each waiter
  /// is awaited by exactly one `_waitForConnection` frame (it is parked only
  /// after that frame's connect leg returned), so the error is always observed.
  int _failSubscriptionWaiters(Object error) {
    if (_subscriptionWaiters.isEmpty) return 0;
    final List<Completer<void>> waiters = List<Completer<void>>.of(_subscriptionWaiters);
    _subscriptionWaiters.clear();
    for (final Completer<void> waiter in waiters) {
      if (!waiter.isCompleted) waiter.completeError(error);
    }
    return waiters.length;
  }

  Future<void> _disconnect() async {
    final int own = _newConnectionTry();
    _stopped = true;
    _connected = false;
    _connecting = false;
    _subscribed = false;
    _cancelSubscriptionAckTimer();
    _cancelHealthTimer(); // PRD-253 — see _armHealthTimer for why not the ctor.
    _reconnect.stop();
    await _cancelChannelSubscriptions();
    // A start or a rebuild meanwhile has the client now, and closes the old socket itself.
    if (own != _connectionTry) return;
    // PRD-253 WS-1 — bounded; `disconnect()` sits on the watchdog's recovery
    // path (`reconnect()` = disconnect + connect), so it must never be able to
    // strand it. A TimeoutException here is not actionable: the flags above are
    // already cleared, so the caller can proceed to connect regardless.
    try {
      await _client.disconnect().timeout(config.disconnectTimeout);
    } on TimeoutException {
      config.onLog?.call(
        LogLevel.warn,
        'disconnect timed out after ${config.disconnectTimeout.inSeconds}s — continuing (state already reset)',
      );
    }
    if (own != _connectionTry) return;
    _failSubscriptionWaiters(StateError('Disconnected before subscription succeeded'));
    _replaceClient();
  }

  /// In one turn, so that whoever connects next has the new one. Told to disconnect, the old one would still finish a reconnect it began.
  void _replaceClient() {
    unawaited(_lifecycleSubscription.cancel());
    unawaited(_client.recycle());
    if (_disposed) return;
    _client.registerConnectionErrorHandler(_handleConnectionError);
    // A fresh client means a fresh lifecycle stream — re-subscribe or we would
    // never hear `establishedConnection` again.
    _lifecycleSubscription = _client.lifecycleStream.listen((PusherChannelsClientLifeCycleState state) {
      unawaited(_handleLifecycle(state));
    });
  }

  Future<void> _closeLeftoverSocket() async {
    try {
      await _client.disconnect().timeout(config.disconnectTimeout);
    } on TimeoutException {
      config.onLog?.call(LogLevel.warn, 'closing a leftover socket timed out');
    } catch (error) {
      config.onLog?.call(LogLevel.warn, 'closing a leftover socket failed (${error.runtimeType})');
    }
  }

  /// Hard-reset path used when the reconnect controller decides
  /// `refresh()` is no longer enough. Tears the websocket down fully
  /// and reconnects from scratch.
  Future<void> _hardReset() async {
    if (_disposed) return;
    config.onLog?.call(LogLevel.warn, 'reconnect: performing hard reset (disconnect + connect)');
    final int own = _newConnectionTry();
    // It refreshes the connection that ends here. Without a new one the next attempt is a hard reset again, whose connect has a deadline.
    _latestRefresh = null;
    // PRD-253 §8.5 — clear runner state EXPLICITLY. This path bypasses
    // `_disconnect()` and used to rely on `client.disconnect()` emitting a
    // `disconnected` lifecycle event to clear the flags for it. But
    // `_changeLifeCycleState` de-dupes by value, so when the controller is
    // already `disconnected` nothing is emitted and the flags survive the
    // "hard" reset — the exact opposite of the intent.
    _connected = false;
    _subscribed = false;
    _cancelSubscriptionAckTimer();
    try {
      await _client.disconnect().timeout(config.disconnectTimeout);
    } on TimeoutException {
      config.onLog?.call(LogLevel.warn, 'hard reset: disconnect timed out after ${config.disconnectTimeout.inSeconds}s — continuing');
    } catch (error) {
      config.onLog?.call(LogLevel.error, 'hard reset: disconnect threw: ${error.runtimeType}');
    }
    if (_disposed || _stopped || own != _connectionTry) return;
    try {
      await _client.connect().timeout(config.connectTimeout);
    } on TimeoutException catch (error) {
      if (!_isGivenUp(own)) _connectDeadline?.cancel();
      config.onLog?.call(LogLevel.error, 'hard reset: connect timed out after ${config.connectTimeout.inSeconds}s');
      if (!_isGivenUp(own)) _reconnect.onError(error);
    } catch (error) {
      config.onLog?.call(LogLevel.error, 'hard reset: connect threw: ${error.runtimeType}');
      if (!_isGivenUp(own)) _reconnect.onError(error);
    }
  }

  /// PRD-253 — nuclear recovery: throw the client away and build a new one.
  ///
  /// Driven by the heartbeat's absolute-silence floor, and deliberately the last
  /// resort: the cheap ladder, the hard reset and the disconnect grace all get
  /// their chance first. It exists because `disconnect()`/`connect()` cannot
  /// recover a wedge *inside* `dart_pusher_channels` — its lifecycle controller
  /// has a one-way `_isDisposed` latch and its channel cache is only cleared by
  /// `dispose()`. This is the in-process equivalent of the app restart that the
  /// bug report says is the only thing that works.
  ///
  /// [keepBackoff]: see [InboundTransport.rebuild].
  Future<void> rebuildClient({bool keepBackoff = false}) {
    // Two at once, after a wake-up on another network: the second shares the one that is running. Each would discard the client of the other.
    _rebuildKeepsBackoff = keepBackoff && (_rebuilding == null || _rebuildKeepsBackoff);
    return _rebuilding ??= _rebuildClient();
  }

  /// Until the new client is there. Its connect may take its time: whoever asks then gets another one.
  Future<void>? _rebuilding;
  bool _rebuildKeepsBackoff = false;

  /// Everything that belongs to the client there is now. The first part is done before the first await, so no in-flight lifecycle event can
  /// act on half-old state.
  Future<void> _forgetClient() async {
    _newConnectionTry();
    final Future<void> cancelled = _lifecycleSubscription.cancel();
    _connected = false;
    _connecting = false;
    _lastLifecycle = null;
    _connectedSince = null;
    _latestRefresh = null; // Belongs to the old client; a fresh one re-supplies it.
    _reconnect.stop();
    await cancelled;
    await _cancelChannelSubscriptions();
  }

  Future<void> _rebuildClient() async {
    if (_disposed) return;
    config.onLog?.call(LogLevel.warn, 'transport rebuild: discarding the Pusher client and reconnecting from scratch');
    try {
      await _forgetClient();

      try {
        await _client.disconnect().timeout(config.disconnectTimeout);
      } on TimeoutException {
        config.onLog?.call(LogLevel.warn, 'transport rebuild: disconnect timed out — discarding the client anyway');
      } catch (_) {
        // The client may already be unusable; that is why we are here.
      }

      // Once more: a stop and a start may have connected the old client while this waited for it.
      await _forgetClient();
      _replaceClient();
      if (_disposed) return;
    } finally {
      _rebuilding = null;
    }

    if (_stopped) return;
    await _connect(keepAttempts: _rebuildKeepsBackoff);
  }

  Future<void> _handleLifecycle(PusherChannelsClientLifeCycleState state) async {
    // PRD-253 — `dispose()` cancels `_lifecycleSubscription` only after awaiting
    // `_disconnect()`, whose bounded `client.disconnect()` leg is an open window.
    // Without this guard an `establishedConnection` landing in that window
    // re-bound three listeners and re-subscribed for a dead session, then the
    // next frame hit the already-closed `_framesController` and threw
    // "Cannot add new events after calling close" into the zone.
    if (_disposed) return;
    _lastLifecycle = state;
    // A reconnect that outlived the stop: it changes nothing, and a socket it
    // managed to open is closed. `disconnected` still releases parked waiters.
    if (_stopped && state != PusherChannelsClientLifeCycleState.disconnected) {
      config.onLog?.call(LogLevel.info, 'lifecycle=${state.name} ignored: the transport is stopped');
      if (state == PusherChannelsClientLifeCycleState.establishedConnection) unawaited(_closeLeftoverSocket());
      return;
    }
    // An error the server reports leaves the socket up, and is no greeting.
    if (state != PusherChannelsClientLifeCycleState.gotPusherError) {
      _isOnSocket = state == PusherChannelsClientLifeCycleState.establishedConnection;
    }
    if (state == PusherChannelsClientLifeCycleState.establishedConnection) {
      _connected = true;
      _connectedSince = DateTime.now();
      _connectDeadline?.cancel();
      _reconnect.dropPlannedAttempt();
      // PRD-253 WS-0 — `info`, not `debug`: at the production `commPipeInbound`
      // level `establishedConnection` was invisible, which made "the socket came
      // back but the channel never did" impossible to see in a capture.
      config.onLog?.call(LogLevel.info, 'lifecycle=${state.name} connectedSince=${_connectedSince!.toIso8601String()}');
      // PRD-253 WS-3 — bind once, RE-SUBSCRIBE EVERY TIME. `dart_pusher_channels`
      // never re-subscribes channels itself (its README documents this as the
      // application's job) and the private-channel auth signature is bound to
      // the connection's `socket_id`, which is fresh on every establishment.
      // Before this, a reconnect the library drove itself — pong timeout, peer
      // close, or the ladder's own `refresh()` — produced a healthy socket with
      // no subscription and therefore zero inbound frames.
      _ensureChannelBound();
      _resubscribe(reason: 'lifecycle=${state.name}');
      _additional?.connected();
      _emitConnectionEvent(InboundTransportConnectionState.connected);
      return;
    }

    config.onLog?.call(LogLevel.info, 'lifecycle=${state.name}');

    // PRD-253 WS-3 — surface the library's intermediate recovery states.
    //
    // These were previously dropped entirely. The load-bearing part is clearing
    // `_subscribed`: the channel subscription does not survive the socket, so
    // continuing to claim it does is what kept the ack watchdog disarmed.
    //
    // The `connecting` emission is best-effort only, and deliberately so:
    // `CommPipe._onInboundConnectionEvent` IGNORES `connecting` while its state
    // is already `connected`, which is precisely the stale case — so this does
    // NOT break `SecureMessenger.start()`'s `connectionState == connected`
    // early-return. Making it break that is tempting and wrong: PRD-235 IT-3
    // added that early-return specifically because tearing down an already-live
    // transport on resume "manufactures the duplicate storm". Recovery from a
    // stale-connected socket is owned by the heartbeat watchdog, not by lying
    // less loudly here.
    //
    // `_connected` is deliberately NOT cleared: doing so would suspend the
    // heartbeat watchdog for the whole reconnect, and that suspension is half of
    // the unrecoverable state PRD-253 exists to remove.
    if (state == PusherChannelsClientLifeCycleState.connectionError ||
        state == PusherChannelsClientLifeCycleState.reconnecting ||
        state == PusherChannelsClientLifeCycleState.pendingConnection) {
      // The channel subscription does not survive the socket, so stop claiming
      // it does; the next `establishedConnection` re-subscribes.
      _subscribed = false;
      _cancelSubscriptionAckTimer();
      if (state != PusherChannelsClientLifeCycleState.connectionError) _reconnect.onConnecting();
      if (state == PusherChannelsClientLifeCycleState.reconnecting) {
        // The library makes another one by itself.
        _newConnectionTry();
      }
      if (state != PusherChannelsClientLifeCycleState.connectionError) _armConnectDeadline();
      _emitConnectionEvent(InboundTransportConnectionState.connecting);
      return;
    }

    if (state == PusherChannelsClientLifeCycleState.disconnected) {
      final bool wasConnected = _connected;
      _connected = false;
      _subscribed = false;
      _connectedSince = null;
      await _cancelChannelSubscriptions();
      final int failed = _failSubscriptionWaiters(StateError('Disconnected before subscription succeeded'));
      if (failed > 0) {
        config.onLog?.call(LogLevel.warn, 'waitForConnection: failed $failed waiter(s) — disconnected before subscription succeeded');
      }
      if (wasConnected) {
        _emitConnectionEvent(InboundTransportConnectionState.disconnected);
      }
    }
  }

  void _emitConnectionEvent(InboundTransportConnectionState state) {
    if (_connectionEventsController.isClosed) return;
    _connectionEventsController.add(state);
  }

  /// PRD-253 WS-3 — create the channel and attach its three stream listeners
  /// **exactly once per channel object**.
  ///
  /// This half MUST stay latched. `Channel.bindToAll()` returns a *new* stream
  /// on every call, so listening again stacks an independent subscription over
  /// the shared broadcast controller and every inbound frame would be delivered
  /// — and processed — N times. The latch is cleared only by
  /// [_cancelChannelSubscriptions], which is the only place the listeners are
  /// torn down.
  void _ensureChannelBound() {
    if (_disposed || _channelBound) return;

    // PRD-253 — the latch is set at the END, after the binding exists and all
    // three listeners are attached. Setting it first reintroduced exactly the
    // D3 shape this PRD removed: a throw from `bindChannel` (or from any
    // `listen`) left `_channelBound == true` with `_binding == null`, so
    // `_resubscribe` returned early forever, never armed the ack timer, and the
    // ladder was never handed an error — permanently silent, and only a real
    // `disconnected` event could repair it.
    final PusherChannelBinding binding = _client.bindChannel(
      onAuthFailed: (Object? error) {
        config.onLog?.call(LogLevel.error, 'auth failed: ${error.runtimeType}');
        if (!_isOnSocket) return;
        // PRD-253 WS-3/D3 — the subscription did NOT happen; stop reporting
        // that it did, so the next `establishedConnection` re-subscribes and
        // the ack watchdog is not left armed against a dead attempt.
        _subscribed = false;
        // AM-5290 — only a refusal is final. Another failure reaches the ladder through [PusherChannelBinding.subscriptionErrors] below; from an
        // adapter that reports it here alone, the ack deadline notices it.
        if (!isChannelAuthRefusal(error)) return;
        _cancelSubscriptionAckTimer();
        // PRD-125 §6.4 — a refused token is non-recoverable. Halt the
        // reconnect controller so we do not loop on the same expired
        // token; an external token refresh + re-connect is required.
        // AM-2622 — that re-connect recovers only because the channel reads
        // `authBearerTokenProvider` at each authorization. The library keeps
        // this client's channel (and its delegate) cached, so a token captured
        // at bind time was re-sent on every re-subscription until `recycle()`.
        _reconnect.markAuthFailure();
      },
    );
    _binding = binding;

    _channelSubscriptions.add(
      binding.frames.listen((InboundFrame frame) {
        // Honor suppressed frames and never expose the body, even at debug level.
        if (config.framePolicy.mayLogBody(frame.name ?? '')) {
          config.onLog?.call(LogLevel.debug, 'wire event name=${frame.name}');
        }
        _lastFrameAtMs = _nowMs(); // PRD-253 WS-0
        _framesController.add(frame);
      }),
    );

    _channelSubscriptions.add(
      binding.subscriptionSucceeded.listen((String channelName) {
        // PRD-253 WS-3/D3 — this is the ONLY place `_subscribed` becomes true.
        // It now means "confirmed by the server", not "we called subscribe()".
        _subscribed = true;
        _cancelSubscriptionAckTimer();
        _reconnect.onLifecycleEstablished();
        final int released = _releaseSubscriptionWaiters();
        config.onLog?.call(LogLevel.info, 'subscription succeeded (released $released waiter(s))');
      }),
    );

    _channelSubscriptions.add(
      binding.subscriptionErrors.listen((String data) {
        config.onLog?.call(LogLevel.error, 'subscription error: rejected');
        if (!_isOnSocket) return;
        // PRD-253 WS-3/D3 — as above: a failed subscribe must not leave the
        // runner believing it is subscribed forever.
        _subscribed = false;
        _cancelSubscriptionAckTimer();
        _failSubscriptionWaiters(StateError('Subscription error: $data'));
        // PRD-253 — HAND IT TO THE LADDER. A server-side rejection (e.g. Pusher
        // code 2006 "Unauthorized channel") never reaches the auth delegate, so
        // `onAuthFailed` does not fire. Clearing the flag and cancelling the ack
        // timer without telling anyone left the socket healthy, the channel
        // unsubscribed, `isConnected == true` — so `SecureMessenger.start()`
        // early-returned — and nothing scheduled: zero inbound frames until the
        // 45 s heartbeat idle watchdog happened to fire. That is the same
        // connected-but-silent wedge this PRD exists to delete.
        _reconnect.onError(StateError('subscription rejected: $data'));
      }),
    );

    // Only now is the binding usable — see the comment at the top.
    _channelBound = true;
  }

  /// PRD-253 WS-3 — send `pusher:subscribe` for the current socket.
  ///
  /// Called on **every** `establishedConnection`, unconditionally — the auth
  /// signature is per-`socket_id`, so a subscription never survives a reconnect.
  ///
  /// Uses plain [Channel.subscribe], **not** `subscribeIfNotUnsubscribed()`:
  /// [_cancelChannelSubscriptions] calls `unsubscribe()`, which leaves the
  /// (cached, per-name) channel object in `ChannelStatus.unsubscribed` — exactly
  /// the state in which `subscribeIfNotUnsubscribed()` returns early. Using it
  /// here would be a permanent no-op after the first disconnect.
  void _resubscribe({required String reason}) {
    final PusherChannelBinding? binding = _binding;
    if (binding == null) return;
    config.onLog?.call(LogLevel.debug, 'subscribing (reason=$reason)');
    binding.subscribe();
    _armSubscriptionAckTimer();
  }

  /// PRD-253 WS-3 — subscription-ack deadline.
  ///
  /// `PrivateChannel.subscribe()` is `void … async`: it awaits an auth POST
  /// internally and on any failure returns silently *without* sending the
  /// subscribe frame. Nothing outside can await it, so absence of
  /// `subscription_succeeded` is the only observable signal. On expiry we hand
  /// the ladder an error, which backs off and escalates to a hard reset on
  /// repetition — rather than resetting directly, which would bypass the
  /// backoff and could hammer the auth endpoint.
  void _armSubscriptionAckTimer() {
    _cancelSubscriptionAckTimer();
    final Duration ackTimeout = config.subscriptionAckTimeout;
    if (ackTimeout <= Duration.zero) return;
    _subscriptionAckTimer = Timer(ackTimeout, () {
      _subscriptionAckTimer = null;
      if (_disposed || _subscribed) return;
      final TimeoutException error = TimeoutException('subscription not acknowledged', ackTimeout);
      config.onLog?.call(
        LogLevel.error,
        'subscription not acknowledged within ${ackTimeout.inSeconds}s '
        '(lifecycle=${_lastLifecycle?.name ?? 'none'}) — treating as a connection error',
      );
      _reconnect.onError(error);
    });
  }

  void _cancelSubscriptionAckTimer() {
    _subscriptionAckTimer?.cancel();
    _subscriptionAckTimer = null;
  }

  Future<void> _cancelChannelSubscriptions() async {
    final Future<void>? additionalTeardown = _additional?.disconnected();
    // PRD-253 §8.6 — snapshot and clear BEFORE the first await. The loop awaits
    // per element, and two teardown paths can overlap (`_disconnect()` and the
    // `disconnected` lifecycle branch), so iterating the live list risks a
    // ConcurrentModificationError mid-cancel and leaves the list in an
    // indeterminate state.
    final List<StreamSubscription<dynamic>> subs = List<StreamSubscription<dynamic>>.of(_channelSubscriptions);
    _channelSubscriptions.clear();
    // The listeners are gone after this, so the channel must be re-bound before
    // the next subscribe (PRD-253 WS-3).
    _channelBound = false;
    _subscribed = false;
    _cancelSubscriptionAckTimer();
    // PRD-253 — capture and clear `_binding` in the SAME synchronous block.
    // Reading the live field after the awaits below let an `establishedConnection`
    // slip in (lifecycle events are dispatched unawaited, so they are not
    // serialised), re-bind, overwrite `_binding`, and then have this stale
    // continuation `unsubscribe()` the BRAND-NEW binding — after which the
    // library drops every event, including the `subscription_succeeded` that
    // would clear the state. Snapshotting the list alone was not enough.
    final PusherChannelBinding? binding = _binding;
    _binding = null;
    for (final StreamSubscription<dynamic> sub in subs) {
      await sub.cancel();
    }
    binding?.unsubscribe();
    await additionalTeardown;
  }

  Future<void> dispose() async {
    _disposed = true;
    _cancelHealthTimer();
    _cancelSubscriptionAckTimer();
    _reconnect.stop();
    // PRD-253 — cancel the lifecycle listener FIRST, before any await, so no
    // transition can be handled while teardown is in flight. The `_disposed`
    // guard in `_handleLifecycle` is the belt; this is the braces.
    await _lifecycleSubscription.cancel();
    await _disconnect();
    await _framesController.close();
    if (!_connectionEventsController.isClosed) {
      await _connectionEventsController.close();
    }
  }
}
