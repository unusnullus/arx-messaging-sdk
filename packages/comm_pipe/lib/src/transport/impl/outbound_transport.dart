import 'dart:async';
import 'dart:convert';
import 'dart:math' as math;

import 'package:comm_pipe/src/types/event_channel.dart';
import 'package:pipe_log/pipe_log.dart';

import '../../outbound/batcher.dart';
import '../../types/event_type.dart';
import '../../types/event_type_registry.dart';
import '../outbound_transport.dart';
import 'http/default_http.dart';
import 'http/header_names_for_log.dart';

typedef HttpBatchHeadersProvider = FutureOr<Map<String, String>> Function();

typedef HttpBatchPost =
    Future<HttpBatchPostResponse> Function({
      required Uri uri,
      required Map<String, String> headers,
      required String body,
      required Duration timeout,
    });

class HttpBatchPostResponse {
  final int statusCode;
  final String body;

  const HttpBatchPostResponse({required this.statusCode, required this.body});
}

/// Called when the batch endpoint responds with HTTP 401 Unauthorized.
/// Receives the raw [responseBody] so the caller can inspect the error
/// code (e.g. `2001`) embedded in the JSON payload.
typedef BatchUnauthorizedCallback = void Function(String responseBody);

class HttpBatchOutboundTransportConfig {
  final Uri endpoint;
  final Duration timeout;
  final HttpBatchHeadersProvider? headersProvider;
  final HttpBatchPost? post;
  final int Function() nowMs;
  final LogFn? onLog;

  /// App-supplied catalogue used to resolve `event.type` (wire value) to
  /// the [EventType.batchNode] used to place the envelope in the
  /// outgoing JSON tree. The transport must reject any envelope whose
  /// wire value is not in the registry — otherwise the batch shape would
  /// silently drop the event.
  final EventTypeRegistry registry;

  /// PRD-CP-42 — maximum number of events the transport will POST in
  /// a single `/api/v3/batch` request. Defaults to [kBatchApiMaxEvents].
  /// `sendBatch` refuses (no HTTP call, `success=false`) when the input
  /// exceeds this value — a defensive guard that protects against
  /// callers that bypass [BatchConfig.checked].
  final int maxEventsPerBatch;

  /// PRD-CP-42 — maximum character length of an individual event's
  /// `payload` field. Defaults to [kBatchApiMaxInnerPayloadChars].
  /// Events whose `encodedPayload.length` exceeds this value are
  /// rejected locally (synthetic [EventResult] with
  /// [EventDisposition.rejected]) and never travel on the wire.
  final int maxInnerPayloadChars;

  /// PRD-151E §6.7.3 — the cap of an event whose type's batch node is listed
  /// here, in place of [maxInnerPayloadChars]. Defaults to
  /// [kBatchApiMaxInnerPayloadCharsByNode]. An event of a type the registry
  /// does not know is held to [maxInnerPayloadChars].
  final Map<String, int> maxInnerPayloadCharsByNode;

  /// AM-3697 — maximum UTF-8 byte size of the serialized request body.
  /// Defaults to [kBatchApiMaxBodyBytes]. When the batch would exceed it,
  /// the transport sends the longest prefix that fits and returns the rest
  /// as [EventDisposition.deferred] (not an attempt; they go out in the next
  /// batch). An event that does not fit even on its own is rejected locally.
  /// A 413 from the server halves the limit for the rest of this transport's
  /// lifetime, so a server limit below this value converges instead of
  /// failing the same batch until its attempts run out.
  final int maxBodyBytes;

  /// Optional callback invoked when the server responds with HTTP 401.
  /// The raw response body is passed so the caller can parse an embedded
  /// error code (e.g. `{"error": {"code": 2001}}`). The transport itself
  /// has no knowledge of app-level session management.
  final BatchUnauthorizedCallback? onUnauthorized;

  const HttpBatchOutboundTransportConfig({
    required this.endpoint,
    required this.registry,
    this.timeout = const Duration(seconds: 10),
    this.headersProvider,
    this.post,
    this.nowMs = _defaultNowMs,
    this.onLog,
    this.maxEventsPerBatch = kBatchApiMaxEvents,
    this.maxInnerPayloadChars = kBatchApiMaxInnerPayloadChars,
    this.maxInnerPayloadCharsByNode = kBatchApiMaxInnerPayloadCharsByNode,
    this.maxBodyBytes = kBatchApiMaxBodyBytes,
    this.onUnauthorized,
  }) : assert(maxEventsPerBatch >= 1, 'maxEventsPerBatch must be >= 1'),
       assert(maxInnerPayloadChars >= 1, 'maxInnerPayloadChars must be >= 1'),
       assert(maxBodyBytes >= 1, 'maxBodyBytes must be >= 1');
}

/// [OutboundTransport] implementation for HTTP batch sending.
///
/// This transport sends one HTTP POST request with grouped outbound envelopes
/// to the configured batch endpoint.
class HttpBatchOutboundTransport implements OutboundTransport {
  final HttpBatchOutboundTransportConfig _config;

  /// AM-3697 — body limit in force: starts at
  /// [HttpBatchOutboundTransportConfig.maxBodyBytes] and is halved on every
  /// 413 from the server.
  int _maxBodyBytes;

  HttpBatchOutboundTransport({required HttpBatchOutboundTransportConfig config}) : _config = config, _maxBodyBytes = config.maxBodyBytes;

  /// AM-3697 — the body limit currently applied (visible for tests).
  int get effectiveMaxBodyBytes => _maxBodyBytes;

  @override
  Future<BatchResult> sendBatch(List<OutboundEnvelope> events) async {
    if (events.isEmpty) {
      _config.onLog?.call(LogLevel.debug, 'skip send: empty batch');
      return const BatchResult(serverTimestamp: 0, recipientResults: <RecipientResult>[], success: true);
    }

    // PRD-CP-42 §4.4 — partition into valid / oversize. Oversize events
    // are rejected locally with a synthetic EventResult so OutboundPipe
    // terminally fails them on the next flush iteration without ever
    // hitting the wire.
    final List<OutboundEnvelope> validEvents = <OutboundEnvelope>[];
    final List<EventResult> localRejects = <EventResult>[];
    for (final OutboundEnvelope event in events) {
      // Invalid private controls are terminal before any HTTP request.
      if ((event.type == 'business_optout' && !_validBusinessOptOut(event)) || !_validGuestEffect(event)) {
        localRejects.add(EventResult(eventId: event.eventId, disposition: EventDisposition.rejected));
        continue;
      }
      final int maxPayloadChars = _maxInnerPayloadCharsOf(event);
      if (event.encodedPayload.length > maxPayloadChars) {
        _config.onLog?.call(
          LogLevel.error,
          'event rejected locally: payload length ${event.encodedPayload.length} > '
          '$maxPayloadChars eventId=${event.eventId} '
          'type=${event.type} recipient=${event.recipientAddr}',
        );
        localRejects.add(EventResult(eventId: event.eventId, disposition: EventDisposition.rejected));
      } else {
        validEvents.add(event);
      }
    }

    // PRD-CP-42 §4.4 — defensive count guard. Reachable only via
    // integrations that bypass BatchConfig.checked. The default config
    // (maxBatchSize=100) makes this unreachable in normal operation.
    if (validEvents.length > _config.maxEventsPerBatch) {
      _config.onLog?.call(LogLevel.warn, 'batch refused: count=${validEvents.length} > ${_config.maxEventsPerBatch} (no HTTP call)');
      return BatchResult(
        serverTimestamp: 0,
        recipientResults: const <RecipientResult>[],
        eventResults: localRejects,
        success: false,
        error: 'Batch exceeds maxEventsPerBatch (${validEvents.length} > ${_config.maxEventsPerBatch})',
      );
    }

    // No valid events left → short-circuit, no HTTP call. The synthetic
    // rejects flow back through the existing _flush() rejected path.
    if (validEvents.isEmpty) {
      return BatchResult(
        serverTimestamp: _config.nowMs(),
        recipientResults: const <RecipientResult>[],
        eventResults: localRejects,
        success: true,
      );
    }

    // AM-3697 — carried into every result from here on so the pipe neither
    // burns an attempt on a deferred event nor reports it as sent.
    List<EventResult> carried = localRejects;

    try {
      final _BodyPack pack = _packToBodyLimit(validEvents);
      final List<OutboundEnvelope> sendEvents = pack.send;
      carried = <EventResult>[
        ...localRejects,
        for (final OutboundEnvelope event in pack.rejected) EventResult(eventId: event.eventId, disposition: EventDisposition.rejected),
        for (final OutboundEnvelope event in pack.deferred) EventResult(eventId: event.eventId, disposition: EventDisposition.deferred),
      ];
      if (sendEvents.isEmpty) {
        return BatchResult(
          serverTimestamp: _config.nowMs(),
          recipientResults: const <RecipientResult>[],
          eventResults: carried,
          success: true,
        );
      }

      for (final OutboundEnvelope event in sendEvents) {
        _config.onLog?.call(LogLevel.debug, 'outgoing envelope=${jsonEncode(_toPayload(event))}');
      }

      final Map<String, String> headers = await _resolveHeaders();
      final String requestBodyJson = pack.bodyJson;
      final HttpBatchPost post = _config.post ?? defaultBatchPost;

      _config.onLog?.call(
        LogLevel.debug,
        'sending batch to ${_config.endpoint} with ${sendEvents.length} event(s), ${pack.bodyBytes} byte(s)',
      );
      _config.onLog?.call(LogLevel.debug, 'request headers=${headerNamesForLog(headers)}');
      _config.onLog?.call(LogLevel.debug, 'request body=$requestBodyJson');
      final HttpBatchPostResponse response = await post(
        uri: _config.endpoint,
        headers: headers,
        body: requestBodyJson,
        timeout: _config.timeout,
      );
      _config.onLog?.call(LogLevel.debug, 'batch response status=${response.statusCode}');

      if (response.statusCode == 413) {
        return _payloadTooLarge(sendEvents, pack.bodyBytes, carried);
      }

      if (response.statusCode < 200 || response.statusCode >= 300) {
        _config.onLog?.call(LogLevel.warn, 'batch failed: non-2xx status ${response.statusCode}');
        if (response.statusCode == 401) {
          _config.onLog?.call(LogLevel.warn, 'batch 401: invoking onUnauthorized callback');
          _config.onUnauthorized?.call(response.body);
        }
        return BatchResult(
          serverTimestamp: 0,
          recipientResults: const <RecipientResult>[],
          eventResults: carried,
          success: false,
          error: 'Batch request failed: HTTP ${response.statusCode}',
        );
      }

      if (response.body.trim().isEmpty) {
        _config.onLog?.call(LogLevel.warn, 'batch failed: empty response body');
        return BatchResult(
          serverTimestamp: 0,
          recipientResults: const <RecipientResult>[],
          eventResults: carried,
          success: false,
          error: 'Batch request returned empty response',
        );
      }

      final dynamic decoded = jsonDecode(response.body);
      if (decoded is! Map<String, dynamic>) {
        _config.onLog?.call(LogLevel.warn, 'batch failed: response is not JSON object');
        return BatchResult(
          serverTimestamp: 0,
          recipientResults: const <RecipientResult>[],
          eventResults: carried,
          success: false,
          error: 'Batch response is not a JSON object',
        );
      }

      final bool success = _extractSuccess(decoded);
      final int serverTimestamp = _extractTimestamp(decoded);
      final List<RecipientResult> recipients = _extractRecipientResults(sendEvents);
      final List<EventResult> serverEventResults = _extractEventResults(decoded);
      final List<EventResult> mergedEventResults = <EventResult>[...carried, ...serverEventResults];
      final Map<String, dynamic>? responseData = decoded['data'] is Map<String, dynamic> ? decoded['data'] as Map<String, dynamic> : null;

      final int acceptedCount = mergedEventResults.where((EventResult r) => r.disposition == EventDisposition.accepted).length;
      final int rejectedCount = mergedEventResults.where((EventResult r) => r.disposition == EventDisposition.rejected).length;
      final int offlineCount = recipients.where((RecipientResult r) => !r.isOnline).length;

      _config.onLog?.call(
        success ? LogLevel.debug : LogLevel.warn,
        'batch parsed: success=$success timestamp=$serverTimestamp '
        'recipients=${recipients.length} accepted=$acceptedCount rejected=$rejectedCount '
        '(server=${serverEventResults.length}, local=${localRejects.length + pack.rejected.length}) '
        'deferred=${pack.deferred.length} offline=$offlineCount',
      );

      // AM-1936 — one batch-level explanation, resolved once for every
      // rejected/unrecognised event in this response rather than per
      // iteration.
      final String? serverMessage = _extractResponseMessage(decoded);

      for (final EventResult er in serverEventResults) {
        // AM-1936 — two shapes of trouble earn a line here.
        //
        // `rejected` is the server refusing the event outright.
        //
        // `unknown` is the server answering with a disposition this client
        // does not implement (anything that is not `accepted`/`rejected`).
        // That case used to be entirely silent: the raw value was discarded,
        // `OutboundPipe` treats any non-`rejected` disposition as a success
        // and advances the event to sent/deliveredNoAck, and the only line
        // that mentioned it was the `batch parsed:` summary — emitted at
        // `debug`, which the `commPipeOutbound` slot's `info` default filters
        // out of a store build. So the message read as sent, the server never
        // accepted it, and the export said nothing at all. That is the exact
        // failure class this ticket exists to kill, so it is logged even
        // though the client does not fail the event.
        final bool isRejected = er.disposition == EventDisposition.rejected;
        final bool isUnrecognised = er.disposition == EventDisposition.unknown;
        if (!isRejected && !isUnrecognised) continue;

        // PRD-251C (AM-1596) — this used to log `jsonEncode(_toPayload(envelope))`,
        // the whole outbound envelope. The `payload` field itself is ciphertext
        // and was ends-masked, but `to` (peer registration id), `into` (chatId),
        // `message_id` and `type` are metadata — and for PRD-251's stated threat
        // model, a metadata observer, "who talks to whom" IS the payload.
        //
        // This line is `warn` and the slot defaults to `info`, so unlike the
        // debug envelope dumps above it was never filtered in a store build.
        // The size is what diagnostics actually used it for.
        final OutboundEnvelope? envelope = sendEvents.where((OutboundEnvelope e) => e.eventId == er.eventId).firstOrNull;
        // `String.length` counts UTF-16 code units, not bytes — it under- or
        // over-reports for any non-ASCII metadata. This file already encodes
        // its HTTP bodies with `utf8.encode`, so measure the same way.
        final String payloadSize = envelope != null ? '${utf8.encode(jsonEncode(_toPayload(envelope))).length}B' : 'n/a';

        // AM-1936 — `payloadSize` alone could never explain a rejection (the
        // production case that opened the ticket was 260 B), so the line named
        // a failure nobody could trace. `eventName` says WHICH KIND of send
        // died; `eventId` says which one, and is now joinable — see below.
        //
        // The peer addr is deliberately NOT logged here, and that is a
        // reversal of this ticket's own first draft. The addr was stripped
        // from this line on purpose: it is `warn`, the slot defaults to
        // `info`, so unlike the debug envelope dumps it is never filtered out
        // of a store build, and for a metadata observer who talks to whom IS
        // the payload. Re-adding it bought nothing anyway — `outbound:` in
        // `outbound_pipe.dart` already records the recipient for every
        // non-steady-state send at `info`. What was actually broken is that
        // the two lines could not be joined: `outbound:` labelled itself with
        // a `Uuid().v4()` minted inside the log call and stored nowhere, so
        // the real `eventId` this line quotes matched nothing in the export
        // (the production case appeared exactly once in 3047 lines). That id
        // is now the entry's own `eventId`, so a rejection is traced back to
        // the send — and to the recipient the send already names — without
        // widening what this line discloses.
        //
        // On WHY: today's batch API answers with a bare status string per
        // event and puts no reason on the wire, so `serverReason` /
        // `serverMessage` parse correctly but are empty in production. Rather
        // than let the line look like it captured a cause it never had, the
        // absence is stated: `serverReason=<not-sent-by-server>` tells a
        // triager the gap is upstream and stops them hunting for a
        // client-side drop. A backend that starts attaching a reason is
        // picked up with no client change.
        final String reasonSuffix;
        if (er.reason != null) {
          reasonSuffix = ' serverReason=${er.reason}';
        } else if (serverMessage == null) {
          reasonSuffix = ' serverReason=<not-sent-by-server>';
        } else {
          reasonSuffix = '';
        }
        final String messageSuffix = serverMessage != null ? ' serverMessage=$serverMessage' : '';
        // `serverStatus` is only worth printing on the unrecognised branch,
        // where it is the whole point. On the rejected branch it is a
        // tautology — `disposition == rejected` holds only when `rawStatus`
        // was exactly `'rejected'` — and a constant dressed up as a
        // server-reported fact misleads a triager worse than an absent field.
        // `httpStatus` is likewise always 2xx here (the non-2xx path returned
        // above and logs its own status), so it is not repeated either.
        final String statusSuffix = isUnrecognised ? ' serverStatus=${er.rawStatus ?? 'n/a'}' : '';
        final String prefix = isRejected
            ? 'event rejected by server'
            : 'event disposition not recognised (not treated as a rejection, event advances as sent)';
        _config.onLog?.call(
          LogLevel.warn,
          '$prefix: eventId=${er.eventId} '
          'eventName=${envelope?.type ?? 'n/a'} '
          'payloadSize=$payloadSize'
          '$statusSuffix$reasonSuffix$messageSuffix',
        );
      }

      for (final RecipientResult rr in recipients) {
        if (!rr.isOnline) {
          _config.onLog?.call(LogLevel.debug, 'recipient offline: addr=${rr.recipientAddr}');
        }
      }

      return BatchResult(
        serverTimestamp: serverTimestamp,
        recipientResults: recipients,
        eventResults: mergedEventResults,
        success: success,
        responseData: responseData,
      );
    } on TimeoutException {
      _config.onLog?.call(LogLevel.warn, 'batch failed: request timed out');
      return BatchResult(
        serverTimestamp: 0,
        recipientResults: const <RecipientResult>[],
        eventResults: carried,
        success: false,
        error: 'Batch request timed out',
      );
    } catch (e) {
      _config.onLog?.call(LogLevel.error, 'batch failed: $e');
      return BatchResult(
        serverTimestamp: 0,
        recipientResults: const <RecipientResult>[],
        eventResults: carried,
        success: false,
        error: e.toString(),
      );
    }
  }

  /// AM-3697 — splits [events] into the longest in-order prefix whose
  /// serialized body fits [_maxBodyBytes] and the deferred remainder.
  ///
  /// Order is kept (no bin packing) so per-recipient `seqno`s never overtake
  /// each other. A first event that does not fit even alone is rejected; a
  /// later one is deferred and becomes the first event of the next batch.
  _BodyPack _packToBodyLimit(List<OutboundEnvelope> events) {
    final String fullJson = jsonEncode(_buildRequestBody(events));
    final int fullBytes = utf8.encode(fullJson).length;
    if (fullBytes <= _maxBodyBytes) {
      return _BodyPack(
        send: events,
        deferred: const <OutboundEnvelope>[],
        rejected: const <OutboundEnvelope>[],
        bodyJson: fullJson,
        bodyBytes: fullBytes,
      );
    }

    // Estimate: empty skeleton + each event's encoded map + one separator.
    // The separator is over-counted for the first item of every list, so
    // the estimate never undershoots the real body.
    final int skeletonBytes = utf8.encode(jsonEncode(_buildRequestBody(const <OutboundEnvelope>[]))).length;
    int estimate = skeletonBytes;
    int fit = 0;
    for (final OutboundEnvelope event in events) {
      final int eventBytes = utf8.encode(jsonEncode(_toPayload(event))).length + 1;
      if (estimate + eventBytes > _maxBodyBytes) break;
      estimate += eventBytes;
      fit++;
    }

    final List<OutboundEnvelope> rejected = fit == 0 ? <OutboundEnvelope>[events.first] : const <OutboundEnvelope>[];
    final List<OutboundEnvelope> send = events.sublist(0, fit);
    final List<OutboundEnvelope> deferred = events.sublist(fit == 0 ? 1 : fit);
    for (final OutboundEnvelope event in rejected) {
      _config.onLog?.call(
        LogLevel.error,
        'event rejected locally: serialized size exceeds body limit $_maxBodyBytes '
        'eventId=${event.eventId} type=${event.type} recipient=${event.recipientAddr}',
      );
    }
    final String bodyJson = jsonEncode(_buildRequestBody(send));
    final int bodyBytes = utf8.encode(bodyJson).length;
    _config.onLog?.call(
      LogLevel.info,
      'batch trimmed to body limit: full=$fullBytes bytes > $_maxBodyBytes; '
      'sending ${send.length}/${events.length} event(s) ($bodyBytes bytes), deferring ${deferred.length}',
    );
    return _BodyPack(send: send, deferred: deferred, rejected: rejected, bodyJson: bodyJson, bodyBytes: bodyBytes);
  }

  /// AM-3697 — the server refused the body as too large. Halve the limit and
  /// hand every sent event back as deferred so the next flush retries them
  /// in a smaller batch without spending an attempt. A lone event cannot be
  /// split further and is rejected; that result is `success: true` so the
  /// pipe takes its terminal per-event rejection path rather than retrying
  /// the same body until the attempts run out.
  BatchResult _payloadTooLarge(List<OutboundEnvelope> sent, int bodyBytes, List<EventResult> carried) {
    if (sent.length == 1) {
      final OutboundEnvelope event = sent.single;
      _config.onLog?.call(
        LogLevel.error,
        'batch 413: single event of $bodyBytes bytes refused as too large, rejecting '
        'eventId=${event.eventId} type=${event.type} recipient=${event.recipientAddr}',
      );
      return BatchResult(
        serverTimestamp: 0,
        recipientResults: const <RecipientResult>[],
        eventResults: <EventResult>[
          ...carried,
          EventResult(eventId: event.eventId, disposition: EventDisposition.rejected, rawStatus: 'http_413'),
        ],
        success: true,
      );
    }

    final int previous = _maxBodyBytes;
    _maxBodyBytes = math.max(1, math.min(_maxBodyBytes, bodyBytes ~/ 2));
    _config.onLog?.call(
      LogLevel.warn,
      'batch 413: $bodyBytes byte body with ${sent.length} event(s) refused as too large; '
      'body limit $previous -> $_maxBodyBytes bytes, deferring all for a smaller batch',
    );
    return BatchResult(
      serverTimestamp: 0,
      recipientResults: const <RecipientResult>[],
      eventResults: <EventResult>[
        ...carried,
        for (final OutboundEnvelope event in sent) EventResult(eventId: event.eventId, disposition: EventDisposition.deferred),
      ],
      success: false,
      error: 'Batch request failed: HTTP 413',
    );
  }

  Future<Map<String, String>> _resolveHeaders() async {
    final Map<String, String> resolved = <String, String>{'content-type': 'application/json', 'accept': 'application/json'};
    final Map<String, String>? extra = await _config.headersProvider?.call();
    if (extra != null && extra.isNotEmpty) {
      resolved.addAll(extra);
    }
    return resolved;
  }

  Map<String, dynamic> _buildRequestBody(List<OutboundEnvelope> events) {
    final Map<String, dynamic> requestBody = _buildBatchSchemaSkeleton();
    for (final OutboundEnvelope event in events) {
      final EventType? eventType = _config.registry.fromWireValue(event.type);
      if (eventType == null) {
        throw StateError('Unsupported event type: ${event.type}');
      }
      if (eventType.batchNode.isEmpty) {
        throw StateError('Event type ${event.type} has empty batchNode and cannot be batched');
      }

      // Add no empty private node or extra scan to the ordinary request.
      if (event.type == 'business_optout') {
        (requestBody['messages'] as Map<String, dynamic>).putIfAbsent('business_optout', () => <Map<String, dynamic>>[]);
      }

      final Map<String, dynamic> payload = _toPayload(event);
      if (_isGuestEffect(event)) {
        final Map<String, dynamic> messages = requestBody['messages'] as Map<String, dynamic>;
        messages.putIfAbsent(event.type, () => <Map<String, dynamic>>[]);
      }
      final List<Map<String, dynamic>> destination = _resolveBatchNodeList(requestBody, eventType.batchNode);
      destination.add(payload);
    }

    return requestBody;
  }

  /// PRD-151E §6.7.3 — the `payload` cap of [event]: its batch node's entry
  /// in [HttpBatchOutboundTransportConfig.maxInnerPayloadCharsByNode], else
  /// the global [HttpBatchOutboundTransportConfig.maxInnerPayloadChars].
  int _maxInnerPayloadCharsOf(OutboundEnvelope event) {
    final String? batchNode = _config.registry.fromWireValue(event.type)?.batchNode;
    return (batchNode == null ? null : _config.maxInnerPayloadCharsByNode[batchNode]) ?? _config.maxInnerPayloadChars;
  }

  Map<String, dynamic> _buildBatchSchemaSkeleton() {
    return <String, dynamic>{
      'messages': <String, dynamic>{
        'send': <Map<String, dynamic>>[],
        'user': <Map<String, dynamic>>[],
        'acknowledge': <Map<String, dynamic>>[],
        'seen': <Map<String, dynamic>>[],
        'delivered': <Map<String, dynamic>>[],
        'delete': <Map<String, dynamic>>[],
        'location': <Map<String, dynamic>>[],
        'react': <Map<String, dynamic>>[],
        // PRD-273 — group poll snapshot + vote. Flat siblings: do not nest
        // `vote` under `poll` — `_resolveBatchNodeList` cannot treat
        // `messages.poll` as both a list and a map.
        'poll': <Map<String, dynamic>>[],
        'poll_vote': <Map<String, dynamic>>[],
        // PRD-98 — recipient signals an ephemeral (view-once) message was
        // consumed so the sender can mirror the delete (batchNode:
        // 'messages.consumed').
        'consumed': <Map<String, dynamic>>[],
        'pin': <Map<String, dynamic>>[],
        'unpin': <Map<String, dynamic>>[],
        // PRD-270 — support-chat message (plaintext, server-stored). Declared
        // here or `_resolveBatchNodeList` refuses the node and the send never
        // leaves the device: an agent's reply failed with "not in batch schema"
        // and retried forever while the server was ready to take it.
        'support': <Map<String, dynamic>>[],
        // PRD-CP-43 — self-addressed liveness probe; server echoes it
        // back over Pusher (§3 D1/D2).
        'heartbeat': <Map<String, dynamic>>[],
        // PRD-203 — encrypted session heal-ping (PreKey re-establishment).
        'session_heal': <Map<String, dynamic>>[],
        // PRD-167A — SOS panic alerts (encrypted system-channel payloads).
        'sos_activated': <Map<String, dynamic>>[],
        'sos_cancelled': <Map<String, dynamic>>[],
      },
      'files': <String, dynamic>{
        // PRD-152: 'group' is the batch node for file_group album events.
        'metadata': <String, dynamic>{'attachment': <Map<String, dynamic>>[], 'group': <Map<String, dynamic>>[]},
        'candidate': <String, dynamic>{'add': <Map<String, dynamic>>[]},
        'offers': <Map<String, dynamic>>[],
        'accepts': <Map<String, dynamic>>[],
      },
      'calls': <String, dynamic>{
        'candidate': <String, dynamic>{'add': <Map<String, dynamic>>[]},
        'offer': <Map<String, dynamic>>[],
        'accept': <Map<String, dynamic>>[],
        'reject': <Map<String, dynamic>>[],
        'end': <Map<String, dynamic>>[],
        'renegotiate': <Map<String, dynamic>>[],
        // AM-4322: without these the send threw StateError('Batch node
        // "calls.recording.started" is not in batch schema') and failed the
        // whole batch, so the peer never saw the "is recording" notice.
        'recording': <String, dynamic>{
          'started': <Map<String, dynamic>>[],
          'stopped': <Map<String, dynamic>>[],
        },
        // AM-4538 (PRD-330A §6.5): group calls, one node per event type. Missing here, the send
        // throws StateError('Batch node "calls.group.ring" is not in batch schema') and fails the
        // whole batch. batch-ingest silently drops a node it does not know, so a node must be
        // in both places. `ring` and `signal` have a payload cap of their own in
        // [kBatchApiMaxInnerPayloadCharsByNode].
        'group': <String, dynamic>{
          'ring': <Map<String, dynamic>>[],
          'ring_cancel': <Map<String, dynamic>>[],
          'signal': <Map<String, dynamic>>[],
        },
        // AM-4950 (PRD-330I): a scheduled call series sent again to an invitee who never got it
        // (`scheduled_call_delivery`, batch node `calls.scheduled.delivery`). Missing here, the send
        // throws StateError('Batch node "calls.scheduled.delivery" is not in batch schema') and fails
        // the whole batch. batch-ingest drops a node it does not know, so the node must be in both places.
        'scheduled': <String, dynamic>{
          'delivery': <Map<String, dynamic>>[],
        },
        // AM-5007 (PRD-336 §3.1): the 1:1 call signalling that travels Signal-encrypted, one node per
        // event type (`call_e2e_*`). Missing here, the send throws StateError('Batch node
        // "calls.e2e.offer" is not in batch schema') and fails the whole batch. batch-ingest drops a
        // node it does not know, so the nodes must be in both places. offer, accept, renegotiate and
        // candidates have a payload cap of their own in [kBatchApiMaxInnerPayloadCharsByNode].
        'e2e': <String, dynamic>{
          'offer': <Map<String, dynamic>>[],
          'accept': <Map<String, dynamic>>[],
          'candidates': <Map<String, dynamic>>[],
          'renegotiate': <Map<String, dynamic>>[],
          'keepalive': <Map<String, dynamic>>[],
          'reject': <Map<String, dynamic>>[],
          'end': <Map<String, dynamic>>[],
          'recording': <String, dynamic>{'started': <Map<String, dynamic>>[], 'stopped': <Map<String, dynamic>>[]},
        },
      },
      'chats': <String, dynamic>{
        'settings': <Map<String, dynamic>>[],
        'delete': <Map<String, dynamic>>[],
        'typing': <Map<String, dynamic>>[],
        'events': <Map<String, dynamic>>[],
        // PRD-CP-44 — chat_add event batch node
        'add': <Map<String, dynamic>>[],
        // PRD-154 — Sender Key distribution (SKDM) key-exchange node.
        'sender_key': <Map<String, dynamic>>[],
      },
      'channels': <String, dynamic>{
        // Private-channel post-discussion membership announces.
        'discussion_join': <Map<String, dynamic>>[],
        'discussion_leave': <Map<String, dynamic>>[],
      },
      'contacts': <String, dynamic>{'restore_ack': <Map<String, dynamic>>[]},
      // AM-3531 (Groups v2) — signed group log events, one node each. Missing here, they never
      // left the device ("not in batch schema") and the group's members never got the upgrade.
      'groups': <String, dynamic>{
        'log_upgraded': <Map<String, dynamic>>[],
        'log_key': <Map<String, dynamic>>[],
        'log_head': <Map<String, dynamic>>[],
      },
      // PRD-151E §6.7 — passwords and two-factor accounts between the
      // account's own devices (`secure_items_sync`). Missing here, every send
      // would fail with "not in batch schema".
      'sync': <String, dynamic>{'secure_items': <Map<String, dynamic>>[]},
    };
  }

  List<Map<String, dynamic>> _resolveBatchNodeList(Map<String, dynamic> body, String batchNode) {
    final List<String> segments = batchNode.split('.');
    dynamic current = body;

    for (var i = 0; i < segments.length; i++) {
      final String segment = segments[i];
      if (current is! Map<String, dynamic> || !current.containsKey(segment)) {
        throw StateError('Batch node "$batchNode" is not in batch schema');
      }
      final dynamic next = current[segment];
      final bool isLast = i == segments.length - 1;

      if (isLast) {
        if (next is! List<Map<String, dynamic>>) {
          throw StateError('Batch node "$batchNode" does not resolve to a message list');
        }
        return next;
      }
      current = next;
    }

    throw StateError('Invalid batch node: "$batchNode"');
  }

  // Only the dedicated Guest nodes carry these public operands. Never copy a
  // caller's metadata map wholesale: encrypted originals/nonces stay private.
  bool _isGuestEffect(OutboundEnvelope event) => event.type == 'guest_summon' || event.type == 'guest_callback';

  bool _validGuestEffect(OutboundEnvelope event) {
    final EventType? registered = _config.registry.fromWireValue(event.type);
    final bool guestNode = registered?.batchNode == 'messages.guest_summon' || registered?.batchNode == 'messages.guest_callback';
    if (!_isGuestEffect(event)) return !guestNode;
    if (registered == null || registered.batchNode != 'messages.${event.type}' || !registered.encrypt) return false;
    final Object? query = event.metadata['query_id'];
    final Object? generation = event.metadata['original_generation'];
    return query is String &&
        query.isNotEmpty &&
        utf8.encode(query).length <= 128 &&
        generation is String &&
        RegExp(r'^[1-9][0-9]{0,19}$').hasMatch(generation) &&
        BigInt.parse(generation) <= BigInt.parse('18446744073709551615') &&
        event.encodedPayload.isNotEmpty &&
        utf8.encode(event.encodedPayload).length <= 16000;
  }

  Map<String, dynamic> _toPayload(OutboundEnvelope event) {
    if (event.type == 'business_optout') {
      return <String, dynamic>{
        'to': event.recipientAddr,
        'payload': event.encodedPayload,
        'uuid': event.eventId,
        if (event.seqno != null) 'seqno': event.seqno,
        'timestamp': event.timestamp.toString(),
        'type': event.type,
        'connection_id': event.metadata['connection_id'],
        'encryption_type': 'pair_wise',
        if (event.metadata['sendPush'] is bool) 'send_push': event.metadata['sendPush'],
      };
    }
    return <String, dynamic>{
      'to': event.recipientAddr,
      'payload': event.encodedPayload,
      'uuid': event.eventId,
      if (event.seqno != null) 'seqno': event.seqno,
      'timestamp': event.timestamp.toString(),
      // Kept for compatibility with existing backend parsing behavior.
      'type': event.type,
      if (_isGuestEffect(event)) ...<String, dynamic>{
        'query_id': event.metadata['query_id'],
        'original_generation': event.metadata['original_generation'],
      },
      // PRD-154 — encryption branch marker. Defaults to pairwise; the Sender-Key
      // send path sets 'sk' via metadata. Receivers route by the blob frame, but
      // the field is carried for the server / observability.
      'encryption_type': event.metadata['encryptionType'] ?? 'pair_wise',
      if (event.metadata['isVideo'] != null) 'is_video': event.metadata['isVideo'],
      if (event.metadata['chatId'] != null) 'into': event.metadata['chatId'],
      if (event.metadata['sendPush'] != null) 'send_push': event.metadata['sendPush'],
      // PRD-153K — carries the call id unencrypted as `message_id` (the field the
      // backend reads from the batch). The server echoes it back as a separate
      // `messageId` field in the VoIP/FCM push. Under multi-device call fan-out
      // each per-device envelope has its own `uuid`, so the push's own `id`
      // diverges from the call identity; `message_id`/`messageId` keeps one stable
      // id across every fanned device (source metadata key stays `callMessageId`).
      if (event.metadata['callMessageId'] != null) 'message_id': event.metadata['callMessageId'],
      // AM-5007 (PRD-336 §3.3) — an encrypted end or ring cancel says in the clear whether the call
      // timed out, as `is_video` says whether it is a video call: the server reads it to write the
      // missed-call row and the cancel push, and it can no longer read the body.
      if (event.metadata['timedOut'] != null) 'timed_out': event.metadata['timedOut'],
      // AM-2478 — opaque push collapse hint. The sender decides which of its
      // own notifications should replace one another (a live-location share
      // reuses one value for every tick, a static pin sends a value unique to
      // itself) and the push service applies it verbatim. The pipe neither
      // computes nor interprets it: omit the key and the server keeps its own
      // historical, server-derived behaviour.
      if (event.metadata['pushCollapseKey'] != null) 'push_collapse_key': event.metadata['pushCollapseKey'],
    };
  }

  bool _validBusinessOptOut(OutboundEnvelope event) {
    final EventType? type = _config.registry.fromWireValue(event.type);
    if (type == null ||
        type.batchNode != 'messages.business_optout' ||
        type.channel != EventChannel.other ||
        !type.encrypt ||
        !type.b64encode ||
        (event.metadata['encryptionType'] ?? 'pair_wise') != 'pair_wise') {
      return false;
    }
    // Structural HUMAN-device check only. The authenticated server resolves
    // the owner from this connection and admits the two approved groups.
    final List<String> device = event.recipientAddr.split('::');
    if (device.length != 2 || device.first.isEmpty || device.last.isEmpty || device.last.startsWith('botc_')) return false;
    if (!RegExp(r'^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$').hasMatch(event.eventId) ||
        event.eventId == '00000000-0000-0000-0000-000000000000' ||
        event.encodedPayload.isEmpty ||
        utf8.encode(event.encodedPayload).length > 16000) {
      return false;
    }
    final Object? connection = event.metadata['connection_id'];
    if (connection is! String || connection.isEmpty || connection.length > 128) return false;
    try {
      // The server selector is opaque UTF-8, unlike the separate encrypted
      // body codec. Preserve exact spelling, including whitespace/Unicode.
      final List<int> bytes = utf8.encode(connection);
      return bytes.length <= 128 && utf8.decode(bytes) == connection;
    } on Object {
      return false;
    }
  }

  bool _extractSuccess(Map<String, dynamic> response) {
    final dynamic value = response['success'];
    if (value is bool) return value;
    return true;
  }

  int _extractTimestamp(Map<String, dynamic> response) {
    final dynamic value = response['timestamp'];
    if (value is int) return value;
    if (value is num) return value.round();
    if (value is String) {
      final int? parsed = int.tryParse(value);
      if (parsed != null) return parsed;
    }
    return _config.nowMs();
  }

  /// The HTTP batch server always accepts and buffers events for offline
  /// recipients, so [RecipientResult.isOnline] is always `true` here.
  /// Raw online/offline status from the `data` field is available in
  /// [BatchResult.responseData] for app-layer use (e.g. contact presence).
  List<RecipientResult> _extractRecipientResults(List<OutboundEnvelope> events) {
    final Set<String> recipients = events.map((OutboundEnvelope event) => event.recipientAddr).toSet();

    return recipients.map((String addr) => RecipientResult(recipientAddr: addr, isOnline: true)).toList();
  }

  List<EventResult> _extractEventResults(Map<String, dynamic> response) {
    final dynamic events = response['events'];
    if (events is! Map<String, dynamic>) return const <EventResult>[];

    return events.entries.map((MapEntry<String, dynamic> entry) {
      final dynamic value = entry.value;

      // AM-1936 — the batch API answers with a bare status string per event
      // (`{"events": {"<uuid>": "rejected"}}`) and carries no reason. An
      // object-shaped disposition is accepted too so a backend that later
      // attaches one is picked up without a client change; until then
      // [EventResult.reason] stays null and the log says so rather than
      // inventing a cause.
      final String? rawStatus;
      final String? reason;
      if (value is Map) {
        rawStatus = (value['status'] ?? value['disposition'])?.toString();
        reason = _firstNonEmpty(<Object?>[value['reason'], value['message'], value['error'], value['code']]);
      } else {
        rawStatus = value?.toString();
        reason = null;
      }

      final EventDisposition disposition = switch (rawStatus) {
        'accepted' => EventDisposition.accepted,
        'rejected' => EventDisposition.rejected,
        _ => EventDisposition.unknown,
      };
      return EventResult(eventId: entry.key, disposition: disposition, rawStatus: rawStatus, reason: reason);
    }).toList();
  }

  /// AM-1936 — batch-level explanation, for the case where the server rejects
  /// individual events but only explains itself once for the whole response.
  /// Truncated: this is a diagnostic breadcrumb, not a place to spill a
  /// response body into the log ring.
  static String? _extractResponseMessage(Map<String, dynamic> response) {
    return _firstNonEmpty(<Object?>[response['message'], response['error'], response['errors']]);
  }

  static String? _firstNonEmpty(List<Object?> candidates) {
    for (final Object? candidate in candidates) {
      if (candidate == null) continue;
      final String text = candidate.toString().trim();
      if (text.isEmpty) continue;
      return text.length <= _kMaxLoggedServerReasonChars ? text : '${text.substring(0, _kMaxLoggedServerReasonChars)}…';
    }
    return null;
  }
}

/// AM-1936 — cap on server-supplied text copied into a log line.
const int _kMaxLoggedServerReasonChars = 200;

int _defaultNowMs() => DateTime.now().millisecondsSinceEpoch;

/// AM-3697 — result of fitting a batch to the body limit.
class _BodyPack {
  final List<OutboundEnvelope> send;
  final List<OutboundEnvelope> deferred;
  final List<OutboundEnvelope> rejected;
  final String bodyJson;
  final int bodyBytes;

  const _BodyPack({required this.send, required this.deferred, required this.rejected, required this.bodyJson, required this.bodyBytes});
}
