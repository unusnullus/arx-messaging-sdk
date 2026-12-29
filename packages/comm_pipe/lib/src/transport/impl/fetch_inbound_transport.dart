import 'dart:async';
import 'dart:convert';
import 'dart:math';

import 'package:pipe_log/pipe_log.dart';

import '../fetch_drain_result.dart';
import '../fetch_inbound_transport.dart';
import '../single_event_fetcher.dart';
import '../inbound_transport.dart';
import 'http/default_http.dart';
import 'http/header_names_for_log.dart';

typedef HttpFetchHeadersProvider = FutureOr<Map<String, String>> Function();

typedef HttpFetchGet =
    Future<HttpFetchGetResponse> Function({required Uri uri, required Map<String, String> headers, required Duration timeout});

class HttpFetchGetResponse {
  final int statusCode;
  final String body;

  const HttpFetchGetResponse({required this.statusCode, required this.body});
}

/// AM-3269 — `_parse` could not tell "the body was unreadable" from "the body
/// had no events": both answered an empty list. [malformedKind] is non-null
/// only for a body the transport genuinely could not read; [emptyKind] names
/// an answer shape that carries no events but is NOT treated as a failure
/// (see [FetchDrainOutcome.empty]), so the metric can count it without
/// alerting on it.
typedef _ParsedBody = ({List<RawInboundEvent> events, int skipped, String? malformedKind, String? emptyKind, String? next});

/// One answer. [body] is null when it failed, and [failed] says how.
typedef _Page = ({_ParsedBody? body, FetchDrainResult? failed, Duration took});

class HttpFetchInboundTransportConfig {
  final Uri endpoint;
  final Duration timeout;
  final HttpFetchHeadersProvider? headersProvider;
  final HttpFetchGet? get;
  final int Function() nowMs;
  final LogFn? onLog;

  /// Optional app hook to derive the final sender [Addr] from the extracted
  /// base sender and the raw inbound entry — e.g. to append a device token
  /// carried in a sibling wire field. Keeps comm_pipe agnostic to the app's
  /// address convention. When null (default) the base sender is used verbatim.
  final String Function(String baseSender, Map<String, dynamic> entry)? senderAddrResolver;

  /// AM-2988 — how many events a drain emits before it gives the event loop a
  /// turn ([kFetchEmitChunk] by default). The pipe stores each event as it is
  /// delivered, in microtasks after it is emitted, so an answer emitted at
  /// once is stored in one task: on the web, whose event store is SQLite on
  /// the page's main thread, a 500-event catch-up held it for 340-740 ms and
  /// the page drew no frame (PRD-279J's benchmark gate #1). A chunk at a
  /// time, each chunk is stored in a task of its own.
  final int emitChunk;

  /// AM-5356 — how many events the first page of a drain asks for ([kFetchPageEvents] by default). A long queue comes in pages: the
  /// first texts are there before the rest. [timeout] is for one page, the drain's own limit for all of them. A server that doesn't know
  /// pages answers with everything.
  final int pageEvents;

  const HttpFetchInboundTransportConfig({
    required this.endpoint,
    this.timeout = const Duration(seconds: 10),
    this.headersProvider,
    this.get,
    this.nowMs = _defaultNowMs,
    this.onLog,
    this.senderAddrResolver,
    this.emitChunk = kFetchEmitChunk,
    this.pageEvents = kFetchPageEvents,
  }) : assert(emitChunk > 0, 'a drain emits at least one event per turn'),
       assert(pageEvents > 0, 'a page asks for at least one event');
}

/// AM-2988 — the events a drain emits per turn of the event loop
/// ([HttpFetchInboundTransportConfig.emitChunk]): small enough that storing
/// them stays inside a frame (0.7 to 1.5 ms an event on the web's main-thread
/// store, as PRD-279J's benchmark measured), large enough that a 500-event
/// catch-up takes some thirty turns.
const int kFetchEmitChunk = 16;

/// The first page: about 64 KB, two seconds on a line with 256 kbit/s.
const int kFetchPageEvents = 50;

/// The server's largest page.
const int _kMaxPageEvents = 400;

/// A page that is there within this time makes the next one twice as large, so a good line needs few of them.
const Duration _kQuickPage = Duration(seconds: 1);

/// [FetchInboundTransport] implementation for HTTP recovery fetches.
///
/// Mirrors [HttpBatchOutboundTransport] (PRD-CP-38): the package owns
/// the wire-protocol shape (the `data.events` envelope returned by
/// `GET /api/v3/events`) and the JSON → [RawInboundEvent] mapping.
/// The integrating layer only supplies the HTTP function, the
/// endpoint URI, and any additional headers (auth, presence skip,
/// etc.) — it never sees a JSON key or a [RawInboundEvent] field.
///
/// Concurrent [drainPending] calls coalesce onto the in-flight
/// future. Errors (timeout, non-2xx, malformed body) are swallowed
/// and reported in the [FetchDrainResult] rather than thrown — the
/// realtime transport remains the safety net.
class HttpFetchInboundTransport implements FetchInboundTransport, SingleEventFetcher {
  final HttpFetchInboundTransportConfig _config;
  final StreamController<RawInboundEvent> _controller = StreamController<RawInboundEvent>.broadcast();

  Future<FetchDrainResult>? _inFlight;
  bool _disposed = false;

  HttpFetchInboundTransport({required HttpFetchInboundTransportConfig config}) : _config = config;

  @override
  Stream<RawInboundEvent> get events => _controller.stream;

  @override
  Future<FetchDrainResult> drainPending({Duration timeout = const Duration(seconds: 10)}) {
    if (_disposed) {
      return Future<FetchDrainResult>.value(const FetchDrainResult(outcome: FetchDrainOutcome.notAttempted));
    }
    final Future<FetchDrainResult>? pending = _inFlight;
    if (pending != null) {
      _config.onLog?.call(LogLevel.debug, 'fetch drain coalesced onto in-flight call');
      return pending;
    }
    final Future<FetchDrainResult> started = _drain(timeout);
    _inFlight = started;
    started.whenComplete(() {
      if (identical(_inFlight, started)) _inFlight = null;
    });
    return started;
  }

  Future<FetchDrainResult> _drain(Duration timeout) async {
    final Stopwatch elapsed = Stopwatch()..start();
    // [timeout] is for the whole drain: a page gets its own limit, or what is left of it.
    Duration left() => timeout - elapsed.elapsed;
    Duration pageTimeout() => left() < _config.timeout ? left() : _config.timeout;
    int emitted = 0;
    int available = 0;
    int skipped = 0;
    FetchDrainResult result(FetchDrainOutcome outcome, {int? statusCode, String? errorKind}) => FetchDrainResult(
      outcome: outcome,
      emitted: emitted,
      available: available,
      skipped: skipped,
      statusCode: statusCode,
      errorKind: errorKind,
      elapsedMs: elapsed.elapsedMilliseconds,
    );

    int limit = _config.pageEvents;
    String? after;
    final Set<String> places = <String>{};
    Future<_Page>? asked = _getPage(limit: limit, after: after, timeout: pageTimeout());
    String? emptyKind;
    while (asked != null) {
      final _Page page = await asked;
      final _ParsedBody? body = page.body;
      if (body == null) {
        // The pages before this one are handed on; the next drain starts at the front and brings the rest.
        final FetchDrainResult? failed = page.failed;
        return result(failed?.outcome ?? FetchDrainOutcome.transportError, statusCode: failed?.statusCode, errorKind: failed?.errorKind);
      }
      // The page behind this one is asked for before this one is handed on, so the line doesn't wait for the store.
      final String? next = body.next;
      // A place this drain was at already leads round in a circle.
      final bool isRepeated = next != null && !places.add(next);
      final bool isOver = next != null && left() <= Duration.zero;
      if (next == null || isRepeated || isOver || _disposed) {
        asked = null;
      } else {
        after = next;
        if (page.took < _kQuickPage) limit = min(limit * 2, _kMaxPageEvents);
        asked = _getPage(limit: limit, after: after, timeout: pageTimeout());
      }

      final List<RawInboundEvent> events = body.events;
      emptyKind = body.emptyKind;
      skipped += body.skipped;
      available += events.length;
      for (final RawInboundEvent event in events) {
        // AM-2988 — a turn of the event loop after each chunk: the chunk just
        // emitted is delivered and stored in this task's microtasks, and the
        // next one in a task of its own. The drain still returns only once
        // every event is emitted, so a caller that waits for the drain and
        // then for the ingest (the pipe's start-time catch-up) sees them all.
        if (emitted > 0 && emitted % _config.emitChunk == 0) {
          await Future<void>.delayed(Duration.zero);
        }
        // AM-3269 — this break used to fall through to the "fetch drained N"
        // line below, reporting a COMPLETE drain. The events past `emitted`
        // stay on the server until they are acknowledged, and come with a
        // later fetch; saying `done` here is what made the gap invisible.
        if (_disposed || _controller.isClosed) {
          _config.onLog?.call(LogLevel.warn, 'fetch drain TRUNCATED: emitted $emitted of $available event(s) before the transport closed');
          return result(FetchDrainOutcome.truncated);
        }
        _controller.add(event);
        emitted++;
      }
      // What came is handed on, but more is behind it.
      if (isRepeated) return result(FetchDrainOutcome.transportError, errorKind: 'repeatedPlace');
      if (isOver) return result(FetchDrainOutcome.timedOut, errorKind: 'overallLimit');
    }

    _config.onLog?.call(LogLevel.info, 'fetch drained $emitted event(s)');
    return result(
      available == 0 && skipped == 0 ? FetchDrainOutcome.empty : FetchDrainOutcome.drained,
      // Non-null only on the two `empty`-by-shape answers.
      errorKind: emptyKind,
    );
  }

  /// Asks for one page behind [after]; never throws.
  Future<_Page> _getPage({required int limit, required String? after, required Duration timeout}) async {
    final Stopwatch took = Stopwatch()..start();
    _Page failed(FetchDrainOutcome outcome, {int? statusCode, String? errorKind}) =>
        (body: null, failed: FetchDrainResult(outcome: outcome, statusCode: statusCode, errorKind: errorKind), took: took.elapsed);
    try {
      final Map<String, String> headers = await _resolveHeaders();
      final HttpFetchGet get = _config.get ?? defaultFetchGet;

      _config.onLog?.call(LogLevel.debug, 'fetch GET limit=$limit timeout=${timeout.inMilliseconds}ms');
      _config.onLog?.call(LogLevel.debug, 'request headers=${headerNamesForLog(headers)}');

      final HttpFetchGetResponse response = await get(
        uri: _config.endpoint.replace(
          queryParameters: <String, String>{..._config.endpoint.queryParameters, 'limit': '$limit', 'after': ?after},
        ),
        headers: headers,
        timeout: timeout,
      ).timeout(timeout);

      _config.onLog?.call(LogLevel.debug, 'fetch response status=${response.statusCode}');

      if (response.statusCode < 200 || response.statusCode >= 300) {
        _config.onLog?.call(LogLevel.warn, 'fetch failed: non-2xx status ${response.statusCode}');
        return failed(FetchDrainOutcome.httpError, statusCode: response.statusCode);
      }

      if (response.body.trim().isEmpty) {
        _config.onLog?.call(LogLevel.debug, 'fetch returned empty body — 0 events');
        const _ParsedBody nothing = (events: <RawInboundEvent>[], skipped: 0, malformedKind: null, emptyKind: null, next: null);
        return (body: nothing, failed: null, took: took.elapsed);
      }

      final _ParsedBody parsed = _parse(response.body);
      if (parsed.malformedKind != null) return failed(FetchDrainOutcome.transportError, errorKind: parsed.malformedKind);
      return (body: parsed, failed: null, took: took.elapsed);
    } on TimeoutException {
      _config.onLog?.call(LogLevel.warn, 'fetch failed: request timed out');
      return failed(FetchDrainOutcome.timedOut, errorKind: timeout < _config.timeout ? 'overallLimit' : null);
    } catch (e) {
      _config.onLog?.call(LogLevel.error, 'fetch failed: ${e.runtimeType}');
      // An exception may include a URL with a bearer token. Keep only its type.
      return failed(FetchDrainOutcome.transportError, errorKind: e.runtimeType.toString());
    }
  }

  Future<Map<String, String>> _resolveHeaders() async {
    final Map<String, String> resolved = <String, String>{'accept': 'application/json', 'X-Skip-Touch': 'true'};
    final Map<String, String>? extra = await _config.headersProvider?.call();
    if (extra != null && extra.isNotEmpty) {
      resolved.addAll(extra);
    }
    return resolved;
  }

  @override
  Future<RawInboundEvent?> fetchSingle(String uuid, {Duration timeout = const Duration(seconds: 5)}) async {
    if (_disposed || uuid.isEmpty) return null;
    final Duration effectiveTimeout = timeout < _config.timeout ? timeout : _config.timeout;
    try {
      final Map<String, String> headers = await _resolveHeaders();
      final HttpFetchGet get = _config.get ?? defaultFetchGet;
      final Uri singleUri = _config.endpoint.replace(pathSegments: <String>[..._config.endpoint.pathSegments, uuid]);

      _config.onLog?.call(LogLevel.debug, 'fetchSingle GET timeout=${effectiveTimeout.inMilliseconds}ms');

      final HttpFetchGetResponse response = await get(
        uri: singleUri,
        headers: headers,
        timeout: effectiveTimeout,
      ).timeout(effectiveTimeout);

      if (response.statusCode < 200 || response.statusCode >= 300) {
        _config.onLog?.call(LogLevel.warn, 'fetchSingle: non-2xx ${response.statusCode} for uuid=$uuid');
        return null;
      }
      if (response.body.trim().isEmpty) return null;
      return _parseSingle(response.body);
    } on TimeoutException {
      _config.onLog?.call(LogLevel.warn, 'fetchSingle: timeout for uuid=$uuid');
      return null;
    } catch (error) {
      _config.onLog?.call(LogLevel.error, 'fetchSingle: failed for uuid=$uuid: ${error.runtimeType}');
      return null;
    }
  }

  RawInboundEvent? _parseSingle(String body) {
    final dynamic decoded;
    try {
      decoded = jsonDecode(body);
    } catch (_) {
      return null;
    }
    if (decoded is! Map<String, dynamic>) return null;
    final Map<String, dynamic>? entry = _extractSingleEntry(decoded);
    if (entry == null) return null;
    return _mapEntry(entry);
  }

  Map<String, dynamic>? _extractSingleEntry(Map<String, dynamic> decoded) {
    final dynamic data = decoded['data'];
    if (data is Map<String, dynamic>) {
      final dynamic singularEvent = data['event'];
      if (singularEvent is Map<String, dynamic>) return singularEvent;
      final dynamic events = data['events'];
      if (events is List<dynamic> && events.isNotEmpty && events.first is Map<String, dynamic>) {
        return events.first as Map<String, dynamic>;
      }
    }
    if (decoded.containsKey('uuid') || decoded.containsKey('type')) {
      return decoded;
    }
    return null;
  }

  /// Parse the structured `GET /api/v3/events` response into raw
  /// transport events. Tolerant of missing optional fields:
  /// [RawInboundEvent.timestamp] defaults to the configured clock,
  /// [RawInboundEvent.isBusy] to false, and [RawInboundEvent.seqno]
  /// to null. Unparseable entries are skipped (never propagated as
  /// half-built events).
  _ParsedBody _parse(String body) {
    final dynamic decoded;
    try {
      decoded = jsonDecode(body);
    } catch (e) {
      _config.onLog?.call(LogLevel.warn, 'fetch failed: response is not JSON: ${e.runtimeType}');
      return (events: const <RawInboundEvent>[], skipped: 0, malformedKind: 'notJson', emptyKind: null, next: null);
    }
    if (decoded is! Map<String, dynamic>) {
      _config.onLog?.call(LogLevel.warn, 'fetch failed: top-level is not a JSON object');
      return (events: const <RawInboundEvent>[], skipped: 0, malformedKind: 'notObject', emptyKind: null, next: null);
    }
    // AM-3269 — NOT failures. The backend wraps every answer in a `data`
    // envelope, and an empty PHP associative array encodes as `[]`, not `{}`,
    // so `{"data": []}` is a plausible healthy "nothing waiting". Promoting
    // these to a failure would alert on the commonest healthy shape; they are
    // tagged instead, so the metric can show how often they really occur.
    final dynamic data = decoded['data'];
    if (data is! Map<String, dynamic>) {
      return (events: const <RawInboundEvent>[], skipped: 0, malformedKind: null, emptyKind: 'noDataMap', next: null);
    }
    final dynamic events = data['events'];
    if (events is! List<dynamic>) {
      return (events: const <RawInboundEvent>[], skipped: 0, malformedKind: null, emptyKind: 'noEventsList', next: null);
    }

    final List<RawInboundEvent> out = <RawInboundEvent>[];
    int skipped = 0;
    for (final dynamic raw in events) {
      if (raw is! Map<String, dynamic>) {
        _config.onLog?.call(LogLevel.warn, 'fetch entry skipped — not a JSON object');
        skipped++;
        continue;
      }
      final RawInboundEvent? mapped = _mapEntry(raw);
      if (mapped != null) {
        out.add(mapped);
      } else {
        skipped++;
      }
    }
    return (events: out, skipped: skipped, malformedKind: null, emptyKind: null, next: _asString(data['next']));
  }

  RawInboundEvent? _mapEntry(Map<String, dynamic> entry) {
    final String? id = _asString(entry['uuid']);
    final String? name = _asString(entry['type']);
    final String? sender = _asString(entry['sender']);
    final String? data = _asString(entry['payload']);
    if (id == null || id.isEmpty || name == null || name.isEmpty || sender == null || data == null) {
      _config.onLog?.call(LogLevel.warn, 'fetch entry skipped — missing required field');
      return null;
    }
    final String Function(String, Map<String, dynamic>)? resolver = _config.senderAddrResolver;
    final String senderAddr = resolver != null ? resolver(sender, entry) : sender;
    return RawInboundEvent(
      id: id,
      name: name,
      data: data,
      senderAddr: senderAddr,
      timestamp: _asInt(entry['timestamp']) ?? _config.nowMs(),
      isBusy: _asBool(entry['is_busy']) ?? false,
      seqno: _asInt(entry['seqno']),
    );
  }

  static String? _asString(dynamic value) {
    if (value == null) return null;
    if (value is String) return value;
    return value.toString();
  }

  static int? _asInt(dynamic value) {
    if (value is int) return value;
    if (value is num) return value.round();
    if (value is String) return int.tryParse(value);
    return null;
  }

  static bool? _asBool(dynamic value) {
    if (value is bool) return value;
    if (value is num) return value != 0;
    if (value is String) {
      if (value.toLowerCase() == 'true') return true;
      if (value.toLowerCase() == 'false') return false;
    }
    return null;
  }

  @override
  Future<void> dispose() async {
    if (_disposed) return;
    _disposed = true;
    if (!_controller.isClosed) await _controller.close();
  }
}

int _defaultNowMs() => DateTime.now().millisecondsSinceEpoch;
