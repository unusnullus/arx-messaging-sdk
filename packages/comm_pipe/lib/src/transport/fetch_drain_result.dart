/// AM-3269 — the outcome of one [FetchInboundTransport.drainPending] call.
///
/// Before AM-3269 a drain answered a bare `int`, and FIVE different conditions
/// answered `0`: an empty server queue, a non-2xx status, a timeout, a thrown
/// error and a disposed transport. A catch-up that never happened was logged
/// as `fetch drain done: … emitted=0` — the same line a healthy, empty drain
/// writes. The field capture behind this ticket shows a 524 from the server
/// recorded exactly that way.
enum FetchDrainOutcome {
  /// 2xx, the body parsed, and every parsed event was emitted.
  drained,

  /// 2xx and the source had nothing: an empty body, or no `data.events`
  /// entries. A COMPLETED drain — the local view is up to date.
  ///
  /// An answer whose `data` is not a map, or whose `data.events` is not a
  /// list, lands here too and is tagged in [FetchDrainResult.errorKind]
  /// (`noDataMap` / `noEventsList`). It is deliberately NOT a failure: the
  /// backend wraps its answers in a `data` envelope, and an empty PHP
  /// associative array encodes as `[]` rather than `{}`, so that shape is a
  /// plausible, healthy "nothing waiting". Tagging it lets the metric count
  /// it from the first release without alerting on it.
  empty,

  /// The request did not answer inside the effective timeout. Nothing is known
  /// about what the server held.
  timedOut,

  /// The source answered with a status outside 200-299; see
  /// [FetchDrainResult.statusCode].
  ///
  /// NOTE: the host's `get` callback maps "no HTTP response at all" to status
  /// `0` (`lib/di/secure_messenger_module.dart`), so `statusCode == 0` is not a
  /// server status.
  httpError,

  /// The request threw, or the body was not JSON / not a JSON object.
  transportError,

  /// The source answered and parsed, but emission stopped early because the
  /// transport was disposed (or its controller closed) mid-loop. The events
  /// past [FetchDrainResult.emitted] were consumed from the source by the GET
  /// and never reached a subscriber.
  truncated,

  /// No request was issued: the transport was already disposed.
  notAttempted,
}

/// AM-3269 — what one drain actually did.
///
/// Carries no message content, no event id, no sender address and no URL: it is
/// safe to hand verbatim to a host metric sink (see [toMetricContext]).
class FetchDrainResult {
  final FetchDrainOutcome outcome;

  /// Events handed to the `events` stream by this drain.
  final int emitted;

  /// Events the answer offered, after parsing. Equals [emitted] on a completed
  /// drain; greater on [FetchDrainOutcome.truncated].
  final int available;

  /// Entries the mapper rejected (missing required field, not a JSON object).
  /// Counted, never emitted.
  final int skipped;

  /// Only set for [FetchDrainOutcome.httpError].
  final int? statusCode;

  /// The runtime TYPE of a thrown object, or a short constant naming an
  /// answer shape worth counting (`notJson`, `notObject`, and — on an
  /// otherwise healthy [FetchDrainOutcome.empty] — `noDataMap` /
  /// `noEventsList`).
  ///
  /// AM-5356: `overallLimit` when the time for the whole drain was over,
  /// `repeatedPlace` when the server named a place in the queue again.
  ///
  /// NEVER the error's message or `toString()` — a thrown
  /// HTTP error can carry a URL with a bearer token in it.
  final String? errorKind;

  final int elapsedMs;

  const FetchDrainResult({
    required this.outcome,
    this.emitted = 0,
    this.available = 0,
    this.skipped = 0,
    this.statusCode,
    this.errorKind,
    this.elapsedMs = 0,
  });

  /// True only when the drain reached the end of what the source offered.
  /// Every other outcome means the catch-up did NOT complete and whatever the
  /// server held may still be missing locally.
  bool get isComplete => outcome == FetchDrainOutcome.drained || outcome == FetchDrainOutcome.empty;

  /// AM-5699 — whether the same request can go well a little later: there was no answer, the line broke or the server is in trouble. Not when
  /// the server refused it or asks for patience (4xx), and not when it answered with something that cannot be used.
  bool get canBeRepeated => switch (outcome) {
    FetchDrainOutcome.timedOut => true,
    FetchDrainOutcome.httpError => statusCode == 0 || (statusCode ?? 0) >= 500,
    FetchDrainOutcome.transportError => !const <String>{'notJson', 'notObject', 'repeatedPlace'}.contains(errorKind),
    FetchDrainOutcome.drained || FetchDrainOutcome.empty || FetchDrainOutcome.truncated || FetchDrainOutcome.notAttempted => false,
  };

  /// Context map for a host metric. See the class doc for what is deliberately
  /// absent.
  Map<String, Object?> toMetricContext() => <String, Object?>{
    'outcome': outcome.name,
    'emitted': emitted,
    'available': available,
    'skipped': skipped,
    if (statusCode != null) 'status': statusCode,
    if (errorKind != null) 'errorKind': errorKind,
    'elapsedMs': elapsedMs,
  };

  @override
  String toString() {
    final StringBuffer out = StringBuffer('outcome=${outcome.name} emitted=$emitted available=$available skipped=$skipped');
    if (statusCode != null) out.write(' status=$statusCode');
    if (errorKind != null) out.write(' errorKind=$errorKind');
    out.write(' elapsedMs=$elapsedMs');
    return out.toString();
  }
}

/// AM-3269 — host sink for drain outcomes. [reason] is the pipe's own trigger
/// label (`first-connect`, `reconnect`, `forced`, `heartbeat-rebuild`, …); the
/// transport does not know it, so only `InboundPipe` can call this.
///
/// The sink is HOST code running inside the pipe's control flow: the pipe
/// swallows anything it throws (same rule as `InboundPipe._log`, AM-1724).
/// [reason] is a DIMENSION on whatever the host does with this: keep it a
/// low-cardinality label and never interpolate a per-occurrence id into it.
typedef FetchDrainObserver = void Function(FetchDrainResult result, String reason);
