import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart' hide CommPipeConfig;

import '../pipe_factory.dart';
import '../utils/tool_event_types.dart';
import 'driver_bootstrap.dart';
import 'driver_lifecycle_state.dart';

typedef CommTxLogFn = void Function(String message);

class CommTxSendRequest {
  final EventType type;
  final Map<String, dynamic> payload;
  final List<String> recipients;

  const CommTxSendRequest({required this.type, required this.payload, required this.recipients});
}

class CommTxMessageResult {
  final String eventId;
  final EventStatus terminalStatus;
  final bool success;
  final String? failureReason;

  const CommTxMessageResult({required this.eventId, required this.terminalStatus, required this.success, this.failureReason});
}

class CommTxRunResult {
  final List<CommTxMessageResult> messages;

  bool get isSuccess => messages.every((m) => m.success);

  const CommTxRunResult({required this.messages});
}

class CommTxDriver {
  final CommPipeConfig _config;
  final CommTxLogFn? _onLog;
  final PipeBootstrapFactory _bootstrapFactory;
  final MutableAuthToken? _authToken;

  final StreamController<DriverLifecycleState> _lifecycleStates = StreamController<DriverLifecycleState>.broadcast();
  final StreamController<CommPipeConnectionState> _connectionStates = StreamController<CommPipeConnectionState>.broadcast();

  DriverLifecycleState _lifecycle = DriverLifecycleState.idle;
  PipeBootstrap? _bootstrap;
  CommPipe? _pipe;
  StreamSubscription<CommPipeConnectionState>? _connectionStateSub;
  bool _disposed = false;

  CommTxDriver({
    required CommPipeConfig config,
    CommTxLogFn? onLog,
    PipeBootstrapFactory bootstrapFactory = bootstrapPipe,
    MutableAuthToken? authToken,
  }) : _config = config,
       _onLog = onLog,
       _bootstrapFactory = bootstrapFactory,
       _authToken = authToken;

  Stream<DriverLifecycleState> get lifecycleStates => _lifecycleStates.stream;
  Stream<CommPipeConnectionState> get connectionStates => _connectionStates.stream;

  DriverLifecycleState get lifecycle => _lifecycle;

  /// The underlying [CommPipe] instance, available after [start] completes.
  /// Useful for tests that need to call [CommPipe.send] / [CommPipe.flush]
  /// independently of [sendAndWait] (e.g. offline-receiver scenarios).
  CommPipe? get pipe => _pipe;

  static Future<List<CommTxSendRequest>> loadRequestsFromJsonFile(String path) async {
    final content = await File(path).readAsString();
    final decoded = jsonDecode(content);
    return parseRequestsFromDecodedJson(decoded);
  }

  static List<CommTxSendRequest> parseRequestsFromDecodedJson(Object? decoded) {
    if (decoded is! List) {
      throw const FormatException('top-level JSON must be an array');
    }
    if (decoded.isEmpty) {
      throw const FormatException('messages array must not be empty');
    }

    final List<CommTxSendRequest> requests = <CommTxSendRequest>[];
    for (var i = 0; i < decoded.length; i++) {
      final raw = decoded[i];
      if (raw is! Map) {
        throw FormatException('message[$i] must be an object');
      }

      final entry = raw is Map<String, dynamic> ? raw : raw.cast<String, dynamic>();
      final typeValue = entry['type'];
      if (typeValue is! String || typeValue.isEmpty) {
        throw FormatException('message[$i].type must be a non-empty string');
      }
      final type = kToolEventTypeRegistry.fromWireValue(typeValue);
      if (type == null) {
        throw FormatException('message[$i].type is unknown: $typeValue');
      }

      final payloadValue = entry['payload'];
      if (payloadValue is! Map) {
        throw FormatException('message[$i].payload must be an object');
      }
      final payload = payloadValue is Map<String, dynamic> ? payloadValue : payloadValue.cast<String, dynamic>();

      requests.add(CommTxSendRequest(type: type, payload: payload, recipients: const <String>[]));
    }

    return requests;
  }

  Future<void> start() async {
    _assertNotDisposed();
    if (_lifecycle == DriverLifecycleState.running) return;
    if (_lifecycle == DriverLifecycleState.starting || _lifecycle == DriverLifecycleState.stopping) {
      throw StateError('CommTxDriver is busy with transition: $_lifecycle');
    }

    _setLifecycle(DriverLifecycleState.starting);
    try {
      _bootstrap ??= await _bootstrapFactory(_config, authToken: _authToken);
      _pipe ??= _bootstrap!.pipe;

      await _connectionStateSub?.cancel();
      _connectionStateSub = _pipe!.onConnectionState().listen(_connectionStates.add);

      await _pipe!.start();
      _onLog?.call('[CommTxDriver] started');
      _setLifecycle(DriverLifecycleState.running);
    } catch (_) {
      _setLifecycle(DriverLifecycleState.failed);
      rethrow;
    }
  }

  Future<void> waitForConnection({Duration? timeout}) async {
    _assertNotDisposed();
    if (_lifecycle != DriverLifecycleState.running) {
      throw StateError('CommTxDriver must be running before waitForConnection');
    }
    final budget = timeout ?? Duration(seconds: _config.pusherConfig.waitTimeoutSeconds);
    final waitForSubscription = _bootstrap!.waitForSubscription;
    if (waitForSubscription != null) {
      await waitForSubscription(budget);
    } else {
      await _pipe!.waitForConnection(timeout: budget);
    }
  }

  Future<CommTxRunResult> sendAndWait({required List<CommTxSendRequest> requests, required Duration ackTimeout}) async {
    _assertNotDisposed();
    if (_lifecycle != DriverLifecycleState.running) {
      throw StateError('CommTxDriver must be running before sendAndWait');
    }
    if (requests.isEmpty) {
      return const CommTxRunResult(messages: <CommTxMessageResult>[]);
    }

    final pipe = _pipe!;
    await waitForConnection();

    final List<SendTicket> tickets = <SendTicket>[];
    for (final request in requests) {
      final ticketsByRecipient = await pipe.send(type: request.type, payload: request.payload, recipients: request.recipients);
      tickets.addAll(ticketsByRecipient.values);
      for (final entry in ticketsByRecipient.entries) {
        _onLog?.call('[CommTxDriver] queued eventId=${entry.value.eventId} recipient=${entry.key} type=${request.type.wireValue}');
      }
    }

    // Keep flush internal so callers only use sendAndWait().
    await pipe.flush();
    _onLog?.call('[CommTxDriver] flush requested');

    final results = await Future.wait(tickets.map((ticket) => _waitForDelivery(ticket, ackTimeout)));
    return CommTxRunResult(messages: results);
  }

  Future<void> shutdown() async {
    if (_disposed) return;
    if (_lifecycle == DriverLifecycleState.stopping ||
        _lifecycle == DriverLifecycleState.stopped ||
        _lifecycle == DriverLifecycleState.idle) {
      _setLifecycle(DriverLifecycleState.stopped);
      return;
    }

    _setLifecycle(DriverLifecycleState.stopping);
    try {
      await _logStoreState(phase: 'before_shutdown');
      await _connectionStateSub?.cancel();
      _connectionStateSub = null;
      await _pipe?.shutdown();
      _onLog?.call('[CommTxDriver] shutdown complete');
      _setLifecycle(DriverLifecycleState.stopped);
    } catch (_) {
      _setLifecycle(DriverLifecycleState.failed);
      rethrow;
    }
  }

  void dispose() {
    if (_disposed) return;
    _disposed = true;

    unawaited(_connectionStateSub?.cancel());
    _connectionStateSub = null;
    _pipe?.dispose();
    _pipe = null;
    final onDispose = _bootstrap?.onDispose;
    if (onDispose != null) unawaited(onDispose());
    _bootstrap = null;
    if (!_lifecycleStates.isClosed) {
      _lifecycleStates.close();
    }
    if (!_connectionStates.isClosed) {
      _connectionStates.close();
    }
  }

  Future<CommTxMessageResult> _waitForDelivery(SendTicket ticket, Duration timeout) async {
    try {
      // PRD-235 — the success bar is `sent` (the server ACCEPTED the message),
      // not `delivered` (the recipient's ack round-tripped back). Inbound here is
      // best-effort Pusher realtime: it drops some acks, the server marks events
      // delivered on push (so `GET /events` can't re-fetch a dropped ack), and
      // the product does NOT resend-on-no-ack — a `sent` message is delivered to
      // the server (and thence to the recipient), not loss. Requiring `delivered`
      // made these live tests demand 100 % ack round-trip and flake on any drop.
      // Actual receive-side loss is asserted separately by each test's
      // received-count / index-set checks. `waitFor` is ordinal-safe, so this
      // also resolves for messages that already advanced past `sent`.
      await ticket.waitFor(EventStatus.sent, timeout: timeout);
    } on TimeoutException {
      return CommTxMessageResult(
        eventId: ticket.eventId,
        terminalStatus: ticket.currentStatus,
        success: false,
        failureReason: 'timeout_after_${timeout.inSeconds}s',
      );
    } catch (error) {
      return CommTxMessageResult(
        eventId: ticket.eventId,
        terminalStatus: ticket.currentStatus,
        success: false,
        failureReason: 'wait_error:$error',
      );
    }

    final status = ticket.currentStatus;
    // Accepted by the server = `sent`, or anything further along the lifecycle
    // (`delivered` once the ack returns, `deliveredNoAck` for no-ack types).
    final isAccepted = status == EventStatus.sent || status == EventStatus.delivered || status == EventStatus.deliveredNoAck;
    if (!isAccepted) {
      return CommTxMessageResult(
        eventId: ticket.eventId,
        terminalStatus: status,
        success: false,
        failureReason: 'terminal_status_${status.name}',
      );
    }

    return CommTxMessageResult(eventId: ticket.eventId, terminalStatus: status, success: true);
  }

  void _setLifecycle(DriverLifecycleState lifecycle) {
    if (_lifecycle == lifecycle) return;
    _lifecycle = lifecycle;
    if (!_lifecycleStates.isClosed) {
      _lifecycleStates.add(lifecycle);
    }
  }

  void _assertNotDisposed() {
    if (_disposed) {
      throw StateError('CommTxDriver is already disposed');
    }
  }

  Future<void> _logStoreState({required String phase}) async {
    final store = _bootstrap?.store;
    if (store == null) return;
    try {
      final EventStoreSqliteInfo info = await store.logStoreInfo();
      _onLog?.call(
        '[CommTxDriver][db_state][$phase] '
        'total=${info.totalRecords} '
        'outbound=${info.outboundRecords} '
        'inbound=${info.inboundRecords} '
        'processed=${info.processedRecords}',
      );
    } catch (error) {
      _onLog?.call('[CommTxDriver][db_state][$phase] failed to collect: $error');
    }
  }
}
