import 'dart:async';
import 'dart:math' as math;

import 'package:pipe_log/pipe_log.dart';

/// Format a connection error log line with rich diagnostic context.
///
/// PRD-125 §5 — extracted to a public helper so the format is unit
/// testable without spinning up a real `dart_pusher_channels`
/// runtime. The runner inside `inbound_transport.dart` calls this from
/// its `connectionErrorHandler` so every observed error log includes:
///
/// * `error.runtimeType` (e.g. `SocketException`, `HttpException`);
/// * `OSError.errorCode` when the error wraps a
///   `SocketException` with a non-null `osError` — `errorCode=9` is
///   EBADF (bad file descriptor);
/// * the most-recent observed lifecycle state name (or `none` if no
///   lifecycle event has been observed yet);
/// * a monotonic `errorsSinceStartup` counter so logs from multiple
///   error waves are easy to correlate.
String formatInboundConnectionError({required Object? error, required String? lastLifecycle, required int errorsSinceStartup}) {
  final StringBuffer buffer = StringBuffer('connection error: ');
  if (error == null) buffer.write('null ');
  buffer.write('runtimeType=${error?.runtimeType}');
  // Keep the numeric code without logging messages, addresses or URLs.
  try {
    final dynamic dyn = error;
    final Object? code = dyn.osError?.errorCode;
    if (code is int) buffer.write(' osErrorCode=$code');
  } catch (_) {
    // Not all errors have an osError property.
  }
  buffer.write(' lastLifecycle=${lastLifecycle ?? 'none'}');
  buffer.write(' errorsSinceStartup=$errorsSinceStartup');
  return buffer.toString();
}

/// Tunable parameters for [PusherInboundReconnectController].
///
/// All the numbers are here. Defaults: 500 ms → [growth] (1 s → 2 s → 5 s → 10 s) → [maxDelay] (15 s) for about the first four minutes,
/// then [idleDelay] (a minute). Whoever waits for a server that was restarted should not wait much longer than it did, and not everybody
/// should come back in the same second: hence the short [maxDelay] and the large [jitterFraction]. The minute is for the battery, when
/// a server stays away. Hard reset after 3 consecutive errors of the same runtime type.
class PusherInboundReconnectPolicy {
  /// First backoff delay (attempt 1). Subsequent attempts grow by [growth]
  /// and are capped at [maxDelay].
  final Duration initialDelay;

  /// The delays of attempts 2 to 5. From then on it is [maxDelay].
  static const List<Duration> growth = <Duration>[Duration(seconds: 1), Duration(seconds: 2), Duration(seconds: 5), Duration(seconds: 10)];

  /// Hard cap on the backoff delay regardless of attempt count, jitter included.
  final Duration maxDelay;

  /// Jitter applied to every backoff delay. With [jitterFraction] = 0.5
  /// and a base of 1 s the actual delay is uniformly chosen from
  /// [500 ms, 1500 ms]; near [maxDelay] from half of the base to [maxDelay].
  /// The [idleDelay] keeps ± 20 %.
  final double jitterFraction;

  /// Number of consecutive errors with the same `runtimeType` after
  /// which the next reconnect attempt is escalated from `refresh()` to
  /// a full `disconnect() + connect()` hard reset. The default of 3
  /// means: after observing three Bad-FD errors in a row, attempt 3 is
  /// a hard reset.
  final int hardResetAfterRepeatedErrors;

  /// PRD-229 A3 — how long the backoff waits in all, attempts themselves not counted, before it leaves the
  /// [maxDelay] plateau and settles on the [idleDelay] slow poll. A
  /// prolonged outage (flaky proxy, server that accepts TCP but drops
  /// the ws upgrade) otherwise retries TLS + auth + upgrade every
  /// [maxDelay] forever — each attempt is several radio wakeups. A time and
  /// not a number of attempts: with short random delays a number is reached
  /// too early, and an outage of three minutes then ends in a minute's wait.
  final Duration idleAfter;

  /// PRD-229 A3 — slow-poll cadence once [idleAfter] is
  /// reached, and the probe cadence while the injected
  /// network-availability predicate reports offline. Must be ≥
  /// [maxDelay]; the counters still reset on `establishedConnection`,
  /// so this is a floor, never a give-up.
  final Duration idleDelay;

  const PusherInboundReconnectPolicy({
    this.initialDelay = const Duration(milliseconds: 500),
    this.maxDelay = const Duration(seconds: 15),
    this.jitterFraction = 0.5,
    this.hardResetAfterRepeatedErrors = 3,
    this.idleAfter = const Duration(minutes: 4),
    this.idleDelay = const Duration(seconds: 60),
  });
}

/// Test seam for [PusherInboundReconnectController].
///
/// Production wires this to `Timer` + `dart:math`. Unit tests inject a
/// fake that records scheduled delays and lets the test fire the
/// pending callback synchronously.
abstract class ReconnectClock {
  /// Schedule [callback] to run after [delay]. Returns a [Timer]
  /// handle. Implementations must not invoke [callback] synchronously
  /// from inside this method.
  Timer schedule(Duration delay, void Function() callback);

  /// Returns a uniformly distributed double in `[0, 1)`. Used to
  /// compute jitter.
  double nextDouble();

  /// Time gone by since any fixed moment, never backwards.
  Duration elapsed();
}

/// Default network-availability predicate — assume available. Callers
/// that want reconnect attempts gated on real device connectivity
/// inject their own (the app passes a closure over its connectivity
/// service; comm_pipe stays app-agnostic). Mirrors the
/// `HeartbeatController.isConnected` seam.
bool _networkAlwaysAvailable() => true;

/// Default [ReconnectClock] backed by `Timer` and `math.Random`.
class SystemReconnectClock implements ReconnectClock {
  SystemReconnectClock([math.Random? random]) : _random = random ?? math.Random();

  final math.Random _random;

  @override
  Timer schedule(Duration delay, void Function() callback) => Timer(delay, callback);

  final Stopwatch _elapsed = Stopwatch()..start();

  @override
  double nextDouble() => _random.nextDouble();

  @override
  Duration elapsed() => _elapsed.elapsed;
}

/// Whether the next scheduled reconnect should call the cheap
/// `refresh()` path or perform a full `disconnect() + connect()` hard
/// reset.
enum ReconnectAttemptKind { refresh, hardReset }

/// Reconnect orchestrator for the Pusher inbound transport.
///
/// Owns no transport state of its own: callers drive it via [onError]
/// (transport reported a connection error), [dropPlannedAttempt]
/// (transport reached `establishedConnection`, or makes a new connection), [onLifecycleEstablished]
/// (its subscription is confirmed), [markAuthFailure]
/// (the server refused the authorization — non-recoverable), [stop] (called
/// from `disconnect()` / `dispose()`), and [resume] (called from a
/// fresh `connect()`).
///
/// The controller is single-threaded — Dart's event loop guarantees no
/// callback re-enters another. Re-entrancy from synchronous error
/// throws inside the action callback is guarded by [_actionInFlight].
class PusherInboundReconnectController {
  PusherInboundReconnectController({
    required this.policy,
    required this.onRefresh,
    required this.onHardReset,
    this.onLog,
    this.onAttemptScheduled,
    this.isNetworkAvailable = _networkAlwaysAvailable,
    ReconnectClock? clock,
  }) : assert(
         policy.idleDelay >= policy.maxDelay,
         'PusherInboundReconnectPolicy.idleDelay must be >= maxDelay — a lower '
         'idle floor would make reconnects MORE aggressive past idleAfter. '
         '(Enforced here because Duration comparison is not const-evaluable in '
         'the policy\'s const constructor.)',
       ),
       _clock = clock ?? SystemReconnectClock();

  final PusherInboundReconnectPolicy policy;

  /// Cheap recovery path — invokes `refresh()` exposed by the
  /// underlying Pusher client.
  final void Function() onRefresh;

  /// Heavy recovery path — fully tears down the WebSocket and
  /// reconnects. Used when consecutive `refresh()` attempts keep
  /// reproducing the same error type.
  final Future<void> Function() onHardReset;

  /// Optional log sink. Errors and scheduling decisions are emitted
  /// here at warning/error level.
  final LogFn? onLog;

  /// Optional hook fired the moment a reconnect attempt is scheduled
  /// (before the timer fires). Used by the runner to surface a
  /// `connecting` lifecycle event so consumers see the recovery cycle
  /// on `CommPipe.onConnectionState()`.
  final void Function()? onAttemptScheduled;

  /// PRD-229 A3 — injected connectivity predicate. While it returns
  /// `false`, [onError] schedules a slow [PusherInboundReconnectPolicy.idleDelay]
  /// probe WITHOUT burning attempt counters — a device with no network
  /// cannot benefit from the fast ladder, and each futile attempt is a
  /// radio wakeup. Fails open: the default always returns `true`.
  final bool Function() isNetworkAvailable;

  final ReconnectClock _clock;

  Timer? _pendingTimer;
  int _attempts = 0;

  /// How long was waited for these attempts together, for [PusherInboundReconnectPolicy.idleAfter].
  Duration _waited = Duration.zero;

  /// The wait that is running, and when it began. Null for a probe without a network.
  (Duration delay, Duration began)? _wait;

  String? _lastErrorTypeName;
  int _consecutiveSameTypeErrors = 0;
  bool _stopped = false;
  bool _halted = false;
  bool _actionInFlight = false;

  /// Whether the action that is running has failed, by an error that came meanwhile. The next attempt is scheduled when it is over.
  bool _actionFailed = false;
  Duration? _lastScheduledDelay;
  ReconnectAttemptKind? _lastScheduledKind;

  /// Number of times an error has triggered a scheduled reconnect
  /// since the controller was last reset.
  int get attempts => _attempts;

  /// True once [stop] has been called (and not subsequently [resume]).
  bool get isStopped => _stopped;

  /// True once [markAuthFailure] has been called (and not subsequently
  /// [onConnecting], [onLifecycleEstablished] or
  /// [resume]).
  bool get isHalted => _halted;

  /// True while a timer is pending (scheduled but not yet fired).
  bool get hasPendingAttempt => _pendingTimer != null;

  /// Last delay returned by the internal scheduler. Exposed for tests
  /// and observability — never null after the first [onError] call.
  Duration? get lastScheduledDelay => _lastScheduledDelay;

  /// Last action kind chosen by [onError]. Exposed for tests.
  ReconnectAttemptKind? get lastScheduledKind => _lastScheduledKind;

  /// Schedules the next reconnect attempt in response to an inbound
  /// connection error.
  ///
  /// Coalesces calls: when an attempt is already pending or a previous
  /// attempt is mid-flight, additional [onError] calls update the
  /// consecutive-error tracking but do not schedule a second timer.
  /// This is essential — the underlying Pusher client can fire the
  /// error handler multiple times in quick succession for the same
  /// dead socket.
  void onError(Object? error) {
    if (_stopped || _halted) return;

    // PRD-229 A3 — no network, no fast ladder: schedule a slow probe
    // without touching ANY ladder state. Deliberately before the
    // consecutive-error tracking: errors observed while offline say
    // nothing about the error *type* the next online attempt will see,
    // and letting them inflate the same-type streak would escalate the
    // first post-recovery attempt straight to a hard reset. Recovery
    // normally arrives via the app stopping/starting the transport on a
    // connectivity edge; this poll is the safety net for
    // predicate/transport disagreement.
    if (!isNetworkAvailable()) {
      _scheduleNext();
      return;
    }

    final String typeName = error?.runtimeType.toString() ?? 'unknown';
    if (_lastErrorTypeName == typeName) {
      _consecutiveSameTypeErrors++;
    } else {
      _consecutiveSameTypeErrors = 1;
      _lastErrorTypeName = typeName;
    }

    _scheduleNext();
  }

  /// Schedules the next attempt, unless one is pending. While an action runs this only notes that it failed: a hard reset is awaited, and
  /// the error of its own connect arrives before it is over. Dropping that error left nothing scheduled at all.
  void _scheduleNext() {
    if (_stopped || _halted) return;
    if (_actionInFlight) {
      _actionFailed = true;
      return;
    }
    if (_pendingTimer != null) return;
    if (!isNetworkAvailable()) {
      _scheduleIdleProbe(reason: 'network unavailable');
      return;
    }

    final ReconnectAttemptKind kind = _consecutiveSameTypeErrors >= policy.hardResetAfterRepeatedErrors
        ? ReconnectAttemptKind.hardReset
        : ReconnectAttemptKind.refresh;

    _attempts++;
    final Duration delay = _computeDelay(_attempts);
    _lastScheduledDelay = delay;
    _lastScheduledKind = kind;

    onLog?.call(
      LogLevel.warn,
      'reconnect scheduled: attempt=$_attempts kind=${kind.name} delayMs=${delay.inMilliseconds} '
      'consecutiveSameType=$_consecutiveSameTypeErrors errorType=$_lastErrorTypeName',
    );
    onAttemptScheduled?.call();

    _wait = (delay, _clock.elapsed());
    _pendingTimer = _clock.schedule(delay, () {
      _waited += delay;
      _wait = null;
      _pendingTimer = null;
      unawaited(_runAction(kind));
    });
  }

  /// A connection is being made, by whomever. A halt ends with it: the refusal was for the connection before, and the token may be another
  /// one by now. If it is refused again, that halts again.
  void onConnecting() => _halted = false;

  /// The socket is up, its subscription not confirmed yet, or a newer connection is being made. Cancels any pending reconnect timer and
  /// keeps the backoff: while the server refuses or fails the subscription each new socket would otherwise start it anew, and the client
  /// would come back every half second.
  void dropPlannedAttempt() {
    _actionFailed = false;
    _endWait();
  }

  /// Resets attempt tracking when the connection delivers again: the socket
  /// is up and its subscription confirmed. Cancels any
  /// pending reconnect timer — the connection is healthy again. A halt ends
  /// with it: the server has accepted the token.
  void onLifecycleEstablished() {
    _actionFailed = false;
    _halted = false;
    final bool hadProgress = _attempts > 0 || _consecutiveSameTypeErrors > 0;
    _endWait();
    _waited = Duration.zero;
    _attempts = 0;
    _consecutiveSameTypeErrors = 0;
    _lastErrorTypeName = null;
    if (hadProgress) {
      onLog?.call(LogLevel.info, 'reconnect counters reset on establishedConnection');
    }
  }

  /// Halts the controller permanently (until [resume]) — auth has
  /// failed and retrying would just produce the same auth error in a
  /// tight loop. Cancels any pending timer.
  void markAuthFailure() {
    if (_halted) return;
    _actionFailed = false;
    _halted = true;
    _endWait();
    onLog?.call(LogLevel.warn, 'reconnect halted: auth failure');
  }

  /// Suspends the controller. Called from `_disconnect()` and
  /// `dispose()` so a pending reconnect cannot fire after the
  /// underlying client has been torn down.
  void stop() {
    if (_stopped) return;
    _actionFailed = false;
    _stopped = true;
    _endWait();
  }

  /// Re-arms the controller. Called from `_connect()` so a fresh
  /// connection cycle starts with clean attempt counters and the
  /// auth-halt and stop flags cleared.
  ///
  /// [keepAttempts] is for a connection that is made anew while the outage goes on: the backoff goes on too.
  void resume({bool keepAttempts = false}) {
    _actionFailed = false;
    _stopped = false;
    _halted = false;
    if (keepAttempts) return;
    _waited = Duration.zero;
    _attempts = 0;
    _consecutiveSameTypeErrors = 0;
    _lastErrorTypeName = null;
  }

  /// Adds the wait that ends here, whole or cut short. A computer that slept meanwhile has not waited longer than it meant to.
  void _endWait() {
    if (_wait case (final Duration delay, final Duration began) when _pendingTimer != null) {
      final Duration lasted = _clock.elapsed() - began;
      _waited += lasted < delay ? lasted : delay;
    }
    _wait = null;
    _pendingTimer?.cancel();
    _pendingTimer = null;
  }

  /// PRD-229 A3 — schedules a single [PusherInboundReconnectPolicy.idleDelay]
  /// probe without touching the attempt ladder. Used while the network
  /// predicate reports offline. Coalescing works exactly like a normal
  /// attempt: the pending timer suppresses further [onError] scheduling.
  void _scheduleIdleProbe({required String reason}) {
    final Duration delay = _idleDelay();
    _lastScheduledDelay = delay;
    _lastScheduledKind = ReconnectAttemptKind.refresh;
    onLog?.call(LogLevel.warn, 'reconnect idle probe scheduled ($reason): delayMs=${delay.inMilliseconds}');
    onAttemptScheduled?.call();
    _pendingTimer = _clock.schedule(delay, () {
      _pendingTimer = null;
      unawaited(_runAction(ReconnectAttemptKind.refresh));
    });
  }

  Duration _computeDelay(int attempt) {
    // PRD-229 A3 — prolonged-outage floor: past the ladder, settle on
    // the slow idle poll instead of hammering at maxDelay forever.
    if (_waited >= policy.idleAfter) return _idleDelay();

    final int step = attempt - 2;
    final Duration base = step < 0
        ? policy.initialDelay
        : step < PusherInboundReconnectPolicy.growth.length
        ? PusherInboundReconnectPolicy.growth[step]
        : policy.maxDelay;
    return _between(base * (1 - policy.jitterFraction), base * (1 + policy.jitterFraction));
  }

  /// Uniformly between [low] and [high]. The part above the policy's maxDelay is not cut off but spread below it: cut off, everybody who
  /// waits longest would come back at the same time.
  Duration _between(Duration low, Duration high) {
    final Duration top = high < policy.maxDelay ? high : policy.maxDelay;
    final Duration bottom = low < top ? low : top;
    return bottom + (top - bottom) * _clock.nextDouble();
  }

  Duration _idleDelay() => policy.idleDelay * (0.8 + 0.4 * _clock.nextDouble());

  Future<void> _runAction(ReconnectAttemptKind kind) async {
    if (_stopped || _halted) return;
    // PRD-229 A3 — offline at fire time: don't waste the attempt on a
    // guaranteed-failing TLS/auth/upgrade cycle; keep the slow poll.
    if (!isNetworkAvailable()) {
      _scheduleIdleProbe(reason: 'network still unavailable at fire time');
      return;
    }
    _actionInFlight = true;
    try {
      await Future<void>.microtask(() async {
        if (kind == ReconnectAttemptKind.hardReset) {
          await onHardReset();
        } else {
          onRefresh();
        }
      });
    } catch (error) {
      _actionFailed = true;
      onLog?.call(LogLevel.error, 'reconnect action failed: kind=${kind.name} error=${error.runtimeType}');
    } finally {
      _actionInFlight = false;
      if (_actionFailed) {
        _actionFailed = false;
        _scheduleNext();
      }
    }
  }
}
