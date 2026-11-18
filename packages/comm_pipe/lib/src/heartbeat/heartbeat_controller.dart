import 'dart:async';

import 'package:pipe_log/pipe_log.dart';

/// PRD-CP-43 — tuning for the self-heartbeat liveness probe.
///
/// The feature is **off by default**: with [enabled] `false` the
/// controller is never constructed by the pipe and there is zero residual
/// behaviour or surface area.
class HeartbeatConfig {
  /// Master switch. When `false` the controller is inert.
  final bool enabled;

  /// `T` — how long the inbound realtime socket may stay idle before a
  /// heartbeat is emitted to self.
  final Duration interval;

  /// Reconnect threshold expressed as a multiple of [interval]. At
  /// `interval × reconnectMultiplier` of continuous inbound silence the
  /// controller forces a transport reconnect. Default `1.5` → reconnect
  /// at `T × 1.5`.
  final double reconnectMultiplier;

  /// PRD-253 WS-2 — multiple of [reconnectThreshold] the controller tolerates
  /// while the transport reports **not connected** before forcing a reconnect
  /// anyway.
  ///
  /// Before PRD-253 a not-connected transport suspended the watchdog
  /// *indefinitely*, on the assumption that "the transport's own reconnect
  /// logic owns recovery while it is knowingly down". That assumption fails
  /// exactly when the transport is wedged (an unbounded connect leg holding
  /// `_connecting`, or a reconnect controller with nothing left to react to):
  /// the party being deferred to is dead, and the watchdog — the only remaining
  /// healer — had switched itself off. The grace keeps the deference (a genuine
  /// reconnect gets room to finish) but bounds it.
  final double disconnectedGraceMultiplier;

  const HeartbeatConfig({
    this.enabled = false,
    this.interval = const Duration(seconds: 10),
    this.reconnectMultiplier = 1.5,
    this.disconnectedGraceMultiplier = 2.0,
    this.absoluteSilence = const Duration(minutes: 5),
  }) : assert(reconnectMultiplier > 1.0, 'reconnectMultiplier must be > 1.0 so reconnect happens after the send threshold'),
       assert(disconnectedGraceMultiplier > 0, 'disconnectedGraceMultiplier must be > 0');

  /// `T × reconnectMultiplier`.
  Duration get reconnectThreshold => Duration(milliseconds: (interval.inMilliseconds * reconnectMultiplier).round());

  /// PRD-253 — absolute inbound-silence floor. After this long with **no
  /// realtime frame at all** — regardless of what any connection flag claims —
  /// the transport is rebuilt from scratch ([InboundTransport.rebuild]), not
  /// merely reconnected.
  ///
  /// This is the last healer to run, deliberately: the reconnect ladder, the hard
  /// reset and [disconnectedGrace] all get their chance first (45 s / 90 s at
  /// production defaults). It exists because a disconnect/connect cycle reuses
  /// the same `dart_pusher_channels` client, and that client can wedge in ways no
  /// reconnect clears — a one-way disposed latch, a stale channel cache, a
  /// lifecycle stream that never emits again. Only a new client object recovers
  /// those, which is precisely what the user achieves by restarting the app.
  ///
  /// `Duration.zero` disables the floor.
  final Duration absoluteSilence;

  /// PRD-253 WS-2 — `T × reconnectMultiplier × disconnectedGraceMultiplier`.
  /// With the production defaults (T = 30 s, ×1.5, ×2) this is 90 s, which is
  /// above the PRD-229 A3 60 s idle floor, so a device that is genuinely
  /// offline costs at most one forced attempt per 90 s — no new radio churn.
  Duration get disconnectedGrace => Duration(milliseconds: (reconnectThreshold.inMilliseconds * disconnectedGraceMultiplier).round());
}

/// Test seam: builds the periodic tick timer. Production uses
/// [Timer.periodic]; tests inject a fake that captures the callback and
/// fires it deterministically (no wall clock, no `fake_async`).
typedef PeriodicTimerFactory = Timer Function(Duration period, void Function() onTick);

/// The production [PeriodicTimerFactory]: a plain [Timer.periodic]. Public so
/// the inbound pipe's own `heartbeatTimerFactory` seam can default to it.
Timer defaultPeriodicTimerFactory(Duration period, void Function() onTick) => Timer.periodic(period, (_) => onTick());

/// Default connection predicate — assume always connected. Callers that
/// want the probe gated on real transport state inject their own (the pipe
/// passes `() => transport.isConnected`).
bool _alwaysConnected() => true;

/// PRD-253 — default connectivity predicate: assume the network is usable.
/// The app injects a real one (`DeviceConnectivityService.isOnline`) so the
/// grace-expiry force-reconnect does not wake the radio on a device that is
/// knowingly offline. Mirrors the seam the reconnect controller already has.
bool _networkAlwaysAvailable() => true;

/// PRD-CP-43 — drives the self-heartbeat liveness probe and the
/// stale-socket watchdog reconnect.
///
/// The controller is **transport-agnostic and pipe-agnostic**: it knows
/// nothing about event types, codecs, or the WebSocket. It reaches the
/// outside world only through two injected callbacks ([sendHeartbeat],
/// [forceReconnect]) and one inbound signal ([recordActivity]). This keeps
/// it trivially unit-testable and trivially removable.
///
/// ## Timing model
///
/// A single periodic timer fires every `interval ~/ 2` (the tick
/// granularity, so both the send threshold `T` and the reconnect
/// threshold `T × mult` land on tick boundaries for the default
/// `mult = 1.5`). Idle time is accumulated by tick count rather than wall
/// clock, so the controller needs no [DateTime] source and is fully
/// deterministic under test.
///
/// On each tick:
/// - if the transport is **not presumed connected** ([isConnected] returns
///   `false`) → suspend: there is nothing to probe and no echo to expect, and
///   the transport's own reconnect path owns recovery while it is knowingly
///   down. Idle is held at 0 so neither a probe nor a watchdog reconnect fires
///   until the transport reports connected again;
/// - else if any inbound realtime activity was seen since the previous tick →
///   reset idle to 0 (the socket is alive);
/// - else accumulate idle by one tick; then
///   - if idle ≥ `T × mult` → [forceReconnect] and reset idle (prevents a
///     reconnect storm);
///   - else if idle ≥ `T` (throttled to at most once per `T`) →
///     [sendHeartbeat].
///
/// The connection gate means the probe + watchdog only operate while the
/// transport is *presumed* connected — i.e. exactly the stale-`connected`
/// case the feature exists to catch.
class HeartbeatController {
  final HeartbeatConfig _config;
  final Future<void> Function() _sendHeartbeat;
  final Future<void> Function() _forceReconnect;

  /// PRD-253 — see [HeartbeatConfig.absoluteSilence].
  final Future<void> Function() _forceRebuild;
  final bool Function() _isConnected;

  /// PRD-253 — gates the grace-expiry force-reconnect. See [_networkAlwaysAvailable].
  final bool Function() _isNetworkAvailable;

  final LogFn? _onLog;
  final PeriodicTimerFactory _timerFactory;

  final int _tickMs;
  final int _intervalMs;
  final int _reconnectThresholdMs;

  /// PRD-253 WS-2 — see [HeartbeatConfig.disconnectedGrace].
  final int _disconnectedGraceMs;

  /// PRD-253 — see [HeartbeatConfig.absoluteSilence]. 0 disables.
  final int _absoluteSilenceMs;

  Timer? _timer;
  bool _activitySinceLastTick = false;
  int _idleMs = 0;
  int? _lastSentIdleMs;
  bool _stopped = true;
  bool _suspendedForDisconnect = false;

  /// PRD-253 WS-2 — accumulated time (by tick count) the transport has reported
  /// **not connected**. Reset whenever it reports connected again, and whenever
  /// a grace-expiry reconnect is forced (so the next one is a full grace away).
  int _disconnectedMs = 0;

  /// PRD-253 — time with NO realtime frame, in ticks. Reset ONLY by real inbound
  /// activity: not by a forced reconnect, not by a disconnect, not by `start()`.
  /// A wedge means no frames whatever the connection flags say, so anything else
  /// resetting this would reintroduce the starvation that made the grace useless.
  int _silenceMs = 0;

  HeartbeatController({
    required HeartbeatConfig config,
    required Future<void> Function() sendHeartbeat,
    required Future<void> Function() forceReconnect,
    Future<void> Function()? forceRebuild,
    bool Function() isConnected = _alwaysConnected,
    bool Function() isNetworkAvailable = _networkAlwaysAvailable,
    LogFn? onLog,
    PeriodicTimerFactory timerFactory = defaultPeriodicTimerFactory,
  }) : _config = config,
       _sendHeartbeat = sendHeartbeat,
       _forceReconnect = forceReconnect,
       _forceRebuild = forceRebuild ?? forceReconnect,
       _isConnected = isConnected,
       _isNetworkAvailable = isNetworkAvailable,
       _onLog = onLog,
       _timerFactory = timerFactory,
       _intervalMs = config.interval.inMilliseconds,
       _reconnectThresholdMs = config.reconnectThreshold.inMilliseconds,
       _disconnectedGraceMs = config.disconnectedGrace.inMilliseconds,
       _absoluteSilenceMs = config.absoluteSilence.inMilliseconds,
       // Tick at half the interval so the T and T×1.5 thresholds align
       // with tick boundaries. Floor at 1 ms so tiny test intervals stay
       // usable; production intervals (≥ a few seconds) are unaffected.
       _tickMs = config.interval.inMilliseconds ~/ 2 < 1 ? 1 : config.interval.inMilliseconds ~/ 2;

  /// Arms the tick timer. No-op when the feature is disabled or already
  /// running. Idle accumulates from zero, so the first probe fires no
  /// earlier than `T` after start (unless a frame arrives first and resets
  /// the clock).
  void start() {
    if (!_config.enabled) return;
    if (!_stopped) {
      // PRD-253 WS-2 — an already-running controller may be sitting in the
      // disconnect suspension below. A fresh start() (InboundPipe.start, i.e.
      // SecureMessenger.start) is an explicit signal that the transport is
      // being brought up, so clear the suspension instead of returning while
      // leaving the watchdog switched off. Before this, a suspended controller
      // could never be re-armed for the life of the process.
      // PRD-253 — clear the suspension FLAG but do NOT reset the grace counter.
      //
      // Resetting `_disconnectedMs` here defeated the whole grace: the host calls
      // `SecureMessenger.start()` on every foreground resume, so a device
      // returned to more often than the grace window never let the counter
      // mature and the forced reconnect never fired. The flag itself is
      // re-derived from `_isConnected()` on the next tick anyway, so clearing it
      // is cosmetic — the counter is the mechanism.
      if (_suspendedForDisconnect) {
        _suspendedForDisconnect = false;
        _log(LogLevel.info, 'heartbeat: disconnect suspension flag cleared by start() (grace counter preserved)');
      }
      return;
    }
    _stopped = false;
    _activitySinceLastTick = false;
    _idleMs = 0;
    _lastSentIdleMs = null;
    _suspendedForDisconnect = false;
    _disconnectedMs = 0;
    _timer = _timerFactory(Duration(milliseconds: _tickMs), _onTick);
    // Normal-flow lifecycle line — debug keeps steady-state heartbeat
    // traffic out of the default info-level stream (the watchdog
    // stale-transport warn below stays visible).
    _log(LogLevel.debug, 'heartbeat: started (T=${_intervalMs}ms reconnectAt=${_reconnectThresholdMs}ms tick=${_tickMs}ms)');
  }

  /// Records inbound realtime activity. Cheap and synchronous — called on
  /// every realtime frame. Resets the idle clock at the next tick.
  void recordActivity() {
    if (_stopped) return;
    _activitySinceLastTick = true;
  }

  /// Cancels the tick timer. Idempotent. No callbacks fire afterwards.
  void stop() {
    if (_stopped) return;
    _stopped = true;
    _timer?.cancel();
    _timer = null;
    _log(LogLevel.debug, 'heartbeat: stopped');
  }

  void _onTick() {
    if (_stopped) return;

    // PRD-253 — the absolute floor is evaluated FIRST and independently of every
    // connection flag. Silence is silence: a wedge delivers no frames whether the
    // transport claims connected, disconnected, or is stuck mid-connect, so this
    // counter is reset only by real inbound activity. Read `_activitySinceLastTick`
    // without consuming it — the paths below still need it.
    if (_activitySinceLastTick) {
      _silenceMs = 0;
    } else if (_absoluteSilenceMs > 0) {
      _silenceMs += _tickMs;
      if (_silenceMs >= _absoluteSilenceMs) {
        if (!_isNetworkAvailable()) {
          // Hold at the threshold: recovery costs one tick once the network is
          // back, rather than another full window.
          _silenceMs = _absoluteSilenceMs;
        } else {
          _log(
            LogLevel.warn,
            'heartbeat: NO realtime frame for ${_silenceMs}ms (≥ ${_absoluteSilenceMs}ms) → '
            'rebuilding the transport from scratch',
          );
          _silenceMs = 0;
          _idleMs = 0;
          _lastSentIdleMs = null;
          _disconnectedMs = 0;
          _activitySinceLastTick = false;
          _run(_forceRebuild, 'forceRebuild(absolute-silence)');
          return;
        }
      }
    }

    // PRD-CP-43 — only probe/watchdog while the transport is presumed
    // connected. When it is known-disconnected there is nothing to probe and
    // no echo to expect; its own reconnect logic owns recovery. Hold idle at
    // 0 so the first probe after reconnection is a full `T` away.
    //
    // PRD-253 WS-2 — but that deference is now BOUNDED. A wedged transport
    // (unbounded connect leg holding `_connecting`, or a reconnect controller
    // with no error left to react to) reports not-connected forever, and the
    // indefinite suspension made this watchdog — the last healer — switch
    // itself off. After [HeartbeatConfig.disconnectedGrace] we force a
    // reconnect regardless. `warn`, not `debug`: this line is the signature of
    // the wedge, and it was invisible at the production log level.
    if (!_isConnected()) {
      if (!_suspendedForDisconnect) {
        _suspendedForDisconnect = true;
        _log(
          LogLevel.warn,
          'heartbeat: transport disconnected — suspending probes '
          '(grace ${_disconnectedGraceMs}ms before forcing a reconnect anyway)',
        );
      }
      _idleMs = 0;
      _lastSentIdleMs = null;
      _activitySinceLastTick = false;
      _disconnectedMs += _tickMs;
      if (_disconnectedMs >= _disconnectedGraceMs) {
        // PRD-253 — gate on real connectivity. Ungated, this forced a full
        // WebSocket connect (DNS+TCP+TLS radio wakeup) plus an HTTP catch-up
        // every grace window on a foreground device with no network — where
        // previously there was zero network activity — and it displaced the
        // reconnect ladder's own *gated* idle probe. That is a direct regression
        // against the PRD-229 A1/A3 battery tuning, on mobile as much as desktop.
        // Hold the counter at the threshold so recovery is immediate once the
        // network returns, rather than costing another full window.
        if (!_isNetworkAvailable()) {
          _log(LogLevel.debug, 'heartbeat: grace elapsed but network unavailable — holding off the forced reconnect');
          _disconnectedMs = _disconnectedGraceMs;
          return;
        }
        _log(
          LogLevel.warn,
          'heartbeat: transport still not connected after ${_disconnectedMs}ms '
          '(≥ ${_disconnectedGraceMs}ms) → forcing reconnect anyway',
        );
        _disconnectedMs = 0;
        _run(_forceReconnect, 'forceReconnect(disconnected-grace)');
      }
      return;
    }
    if (_suspendedForDisconnect) {
      _suspendedForDisconnect = false;
      _log(LogLevel.info, 'heartbeat: transport connected — resuming liveness probes');
    }
    _disconnectedMs = 0;

    final bool hadActivity = _activitySinceLastTick;
    _activitySinceLastTick = false;

    if (hadActivity) {
      _idleMs = 0;
      _lastSentIdleMs = null;
      return;
    }

    _idleMs += _tickMs;

    if (_idleMs >= _reconnectThresholdMs) {
      _log(LogLevel.warn, 'heartbeat: no realtime activity for ${_idleMs}ms (≥ ${_reconnectThresholdMs}ms) → forcing reconnect');
      _idleMs = 0;
      _lastSentIdleMs = null;
      _run(_forceReconnect, 'forceReconnect');
      return;
    }

    final bool dueForSend = _idleMs >= _intervalMs && (_lastSentIdleMs == null || _idleMs - _lastSentIdleMs! >= _intervalMs);
    if (dueForSend) {
      _lastSentIdleMs = _idleMs;
      _log(LogLevel.debug, 'heartbeat: idle ${_idleMs}ms (≥ ${_intervalMs}ms) → sending probe');
      _run(_sendHeartbeat, 'sendHeartbeat');
    }
  }

  /// Fire-and-forget a callback, swallowing any error so a failing probe
  /// or reconnect can never break the tick loop.
  void _run(Future<void> Function() action, String label) {
    unawaited(() async {
      try {
        await action();
      } catch (error, stackTrace) {
        _log(LogLevel.error, 'heartbeat: $label threw: $error\n$stackTrace');
      }
    }());
  }

  void _log(LogLevel level, String message) => _onLog?.call(level, message);
}
